//! Resolve once at admission. Dispatch rechecks the saved principal and
//! connection without consulting a live chat or the current workspace default.
use super::{MessageProcessor, summary};
use crate::authorization::{
    AuthorizationService, ExecutionAuthorizationContext, ResourceAction,
    RevalidatedExecutionAuthorization, RoleDisclosurePolicy,
};
use anyhow::{Context, Result, bail, ensure};
use pioneer_protocol::{GatewayModelSelection, ModelSelectionTransport, ProviderFailureClass};
use pioneer_workflows::DecisionCall;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn initiator(auth: &ExecutionAuthorizationContext) -> Option<(String, String)> {
    if let Some((id, model)) = auth.continuation_cli_runtime() {
        Some((format!("cli_runtime:{id}"), model.into()))
    } else {
        auth.continuation_provider()
            .map(|(id, model)| (id.into(), model.into()))
    }
}

fn cli_fingerprint(
    instance: &pioneer_config::EffectiveGatewayCliAgentRuntimeInstanceConfig,
) -> Result<String> {
    Ok(hex::encode(Sha256::digest(serde_json::to_vec(instance)?)))
}

fn exposed(response: pioneer_provider::DecisionResponse) -> Value {
    let usage=response.usage.map(|u|{
        let total=u.reported_total_tokens.or_else(||u.input_tokens?.checked_add(u.output_tokens?));
        json!({"inputTokens":u.input_tokens,"outputTokens":u.output_tokens,"totalTokens":total,
            "cacheReadInputTokens":u.cache_read_input_tokens,"cacheWriteInputTokens":u.cache_write_input_tokens,
            "reasoningTokens":u.reasoning_tokens})
    });
    json!({"answers":response.answers,"usage":usage})
}

impl MessageProcessor {
    fn decision_access(
        &self,
        auth: &ExecutionAuthorizationContext,
        current: &RevalidatedExecutionAuthorization,
        provider: &str,
        model: Option<&str>,
    ) -> bool {
        let policy = AuthorizationService::new();
        let Ok(principal) = current.principal() else {
            return false;
        };
        let (kind, role) = (principal.kind, principal.role_key.as_ref());
        if let Some(id) = provider.strip_prefix("cli_runtime:") {
            auth.child_launch_executor_allowed(id, true)
                && policy.cli_runtime_allowed(kind, role, id)
                && model.is_none_or(|m| {
                    auth.child_launch_model_allowed(id, m, true)
                        && policy.cli_model_allowed(kind, role, id, m)
                })
        } else {
            auth.child_launch_executor_allowed(provider, false)
                && policy.provider_allowed(kind, role, provider)
                && (policy.role_disclosure_policy(kind, role)
                    != Some(RoleDisclosurePolicy::Collaborator)
                    || self.member_provider_is_configured(auth.workspace_id(), provider))
                && model.is_none_or(|m| {
                    auth.child_launch_model_allowed(provider, m, false)
                        && policy.provider_model_allowed(kind, role, provider, m)
                })
        }
    }

    async fn decision_catalog(
        &self,
        auth: &ExecutionAuthorizationContext,
        provider: &str,
        selected: Option<&str>,
        action: ResourceAction,
    ) -> Result<(Vec<Value>, Value)> {
        let current = self
            .execution_leases
            .revalidate_context(
                &self.crud_store,
                auth,
                action,
                self.current_authorization_revision().await?,
            )
            .await?;
        ensure!(
            self.decision_access(auth, &current, provider, selected),
            "access_denied"
        );
        let allowed = |model: &str| {
            selected.is_none_or(|id| id == model)
                && self.decision_access(auth, &current, provider, Some(model))
        };
        let workspace = auth.workspace_id();
        if let Some(id) = provider.strip_prefix("cli_runtime:") {
            let instance =
                summary::service_cli_instance(provider, self.load_cli_runtime_instances()?)?
                    .context("decision_unavailable")?;
            let models = self
                .cli_launch_models_catalog(workspace, id, selected)
                .await?;
            let rows=models.into_iter().filter(|m|m.active!=Some(false)&&allowed(&m.id)).map(|m|json!({
                "provider":provider,"id":m.id,"name":m.name,"native":false,"capabilities":{"decision":true,"questionTypes":["choice","score","boolean"],"probabilityDistribution":true}
            })).collect();
            Ok((rows, json!(cli_fingerprint(&instance)?)))
        } else {
            let adapter = self
                .provider_registry
                .get_available_for_workspace(workspace, provider)
                .context("decision_unavailable")?;
            let models = adapter
                .list_models_for_selection(pioneer_provider::selection::ModelPurpose::Decision)
                .await?;
            let rows = models
                .into_iter()
                .filter(|m| allowed(&m.id))
                .map(|m| {
                    json!({
                        "provider":provider,"id":m.id,"name":m.name,"capabilities":m.capabilities,"native":pioneer_provider::decision::is_native(&m),"nativeProtocol":m.capabilities.native_decision
                    })
                })
                .collect();
            Ok((rows, json!(adapter.authority_fingerprint())))
        }
    }

    pub(crate) async fn workflow_decision_models(
        &self,
        auth: &ExecutionAuthorizationContext,
        provider: &str,
    ) -> Result<Value> {
        let provider = if provider.is_empty() {
            initiator(auth).context("missing_provider")?.0
        } else {
            provider.to_owned()
        };
        Ok(Value::Array(
            self.decision_catalog(auth, &provider, None, ResourceAction::TaskRead)
                .await?
                .0,
        ))
    }

    fn decision_default(&self, workspace: &str) -> Result<GatewayModelSelection> {
        #[cfg(not(test))]
        let config = pioneer_config::AppConfig::load()?;
        #[cfg(test)]
        let config = crate::isolated_test_app_config()?;
        let file =
            crate::settings::normalize_settings_file_name(&config.gateway.settings_file_name)?;
        let path = self.artifact_runtime_home.join(&file);
        let settings = crate::settings::load_or_create_gateway_settings(
            &path,
            config.gateway.settings_version,
            &file,
        )?;
        Ok(settings
            .effective_general_settings_for_workspace(&config.gateway, Some(workspace))
            .decision_model)
    }

    pub(crate) async fn workflow_decision_profile(
        &self,
        auth: &ExecutionAuthorizationContext,
        config: &Value,
        action: ResourceAction,
    ) -> Result<Value> {
        let (provider, model, source) = if let Some(binding) = config.get("model") {
            (
                binding["provider"]
                    .as_str()
                    .context("invalid_provider")?
                    .to_owned(),
                binding["model"]
                    .as_str()
                    .context("invalid_model")?
                    .to_owned(),
                "explicit",
            )
        } else if let GatewayModelSelection::Explicit {
            transport,
            instance,
            model,
            ..
        } = self.decision_default(auth.workspace_id())?
        {
            (
                if transport == ModelSelectionTransport::Api {
                    instance
                } else {
                    format!("cli_runtime:{instance}")
                },
                model,
                "workspace",
            )
        } else {
            let (provider, model) = initiator(auth).context("initiator")?;
            (provider, model, "initiator")
        };
        let (rows, connection) = self
            .decision_catalog(auth, &provider, Some(&model), action)
            .await
            .context(source)?;
        let row = rows.first().context(source)?;
        let caps = &row["capabilities"];
        let types = caps["questionTypes"].as_array().context(source)?;
        ensure!(
            config["questions"]
                .as_object()
                .context("invalid_questions")?
                .values()
                .all(|q| types.contains(&q["type"])),
            "{source}"
        );
        Ok(
            json!({"provider":provider,"model":model,"source":source,"connection":connection,"nativeProtocol":row["nativeProtocol"],
            "runtime":if provider.starts_with("cli_runtime:"){"cli"}else{"api"}}),
        )
    }

    pub(crate) async fn workflow_decide(&self, call: DecisionCall) -> Result<Value> {
        let access = self
            .revalidate_workflow_step(&call.scope, &call.origin, &call.authority, None)
            .await
            .context("access_denied")?;
        let provider = call.profile["provider"]
            .as_str()
            .context("decision_unavailable")?;
        let workspace = &call.scope.workspace;
        let owner = &call.scope.root;
        let request = call.request;
        ensure!(
            call.profile["model"] == request.model
                && self.decision_access(
                    &access.admission,
                    &access.current,
                    provider,
                    Some(&request.model)
                ),
            "access_denied"
        );
        let run_id = call.coordinates["runId"].as_str().unwrap_or_default();
        let manifest = json!({"workflow":call.coordinates});
        let response = if provider.starts_with("cli_runtime:") {
            let instance =
                summary::service_cli_instance(provider, self.load_cli_runtime_instances()?)?
                    .context("decision_unavailable")?;
            ensure!(
                call.profile["connection"] == cli_fingerprint(&instance)?,
                "binding_changed"
            );
            let proxy = self
                .prepare_cli_runtime_proxy_url(workspace, &instance.id)
                .await?;
            ensure!(!call.cancellation.is_cancelled(), "cancelled");
            let (text, usage) = summary::run_cli_service(
                self,
                &self.crud_store,
                workspace,
                owner,
                instance,
                &request.model,
                request.prompt()?,
                crate::cli_runtime::config::proxy_env(proxy.as_deref()),
                Some((&request, manifest)),
            )
            .await
            .map_err(|e| {
                let transient = e
                    .downcast_ref::<pioneer_cli_agent_runtime::service::ServiceFailure>()
                    .is_some_and(|f| temporary(f.class));
                if transient {
                    anyhow::anyhow!("temporarily_unavailable")
                } else if e.to_string() == "invalid_decision" {
                    e
                } else {
                    anyhow::anyhow!("decision_failed")
                }
            })?;
            request.parse_text(&text, Some(usage))?
        } else {
            let adapter = self
                .provider_registry
                .get_available_for_workspace(workspace, provider)
                .context("decision_unavailable")?;
            ensure!(
                call.profile["connection"] == json!(adapter.authority_fingerprint()),
                "binding_changed"
            );
            ensure!(!call.cancellation.is_cancelled(), "cancelled");
            match crate::usage_journal::decision(
                adapter.as_ref(),
                &self.crud_store,
                workspace,
                owner,
                request,
                manifest,
            )
            .await
            {
                Ok(response) => response,
                Err(error) => {
                    let failure = adapter.classify_failure(&error);
                    let class = failure.as_ref().map(|f| f.class);
                    let http_status = failure.as_ref().and_then(|f| f.http_status);
                    let reason = if class.is_some_and(temporary) {
                        "temporarily_unavailable"
                    } else if error.to_string() == "invalid_decision" {
                        "invalid_decision"
                    } else {
                        "decision_failed"
                    };
                    // The provider error itself can contain the submitted data.
                    tracing::warn!(
                        run_id = %run_id,
                        validation = ?pioneer_provider::decision::rejection_reason(&error),
                        provider = %provider,
                        ?class,
                        ?http_status,
                        reason,
                        "workflow decision failed"
                    );
                    bail!("{reason}")
                }
            }
        };
        Ok(exposed(response))
    }
}

fn temporary(class: ProviderFailureClass) -> bool {
    matches!(
        class,
        ProviderFailureClass::NetworkTransient
            | ProviderFailureClass::RateLimit
            | ProviderFailureClass::Provider5xx
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn step_usage_contains_token_counts_without_transport_details() {
        let result = exposed(pioneer_provider::DecisionResponse {
            answers: json!({"risk":{"type":"refusal"}}),
            usage: Some(pioneer_provider::TokenUsage {
                input_tokens: Some(8),
                output_tokens: Some(5),
                reasoning_tokens: Some(2),
                raw_usage: Some(json!({"private":"upstream"})),
                request_id: Some("sensitive".into()),
                ..Default::default()
            }),
        });
        assert_eq!(result["usage"]["totalTokens"], 13);
        assert_eq!(result["usage"]["reasoningTokens"], 2);
        assert!(!result.to_string().contains("upstream"));
        assert!(!result.to_string().contains("sensitive"));
        assert_eq!(result["answers"]["risk"]["type"], "refusal");
    }
}
