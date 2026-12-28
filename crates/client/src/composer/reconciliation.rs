//! Pure reconciliation of long-lived composer intent with a server-owned
//! execution draft policy.

use crate::providers::list::runtime_id_from_cli_runtime_provider_key;
use pioneer_protocol::{
    AuthorizationExecutionDraftPolicyProjection, AuthorizationResourceSelector, TurnPermissionMode,
};

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExecutionDraftSelection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<TurnPermissionMode>,
    #[serde(default)]
    pub skill_ids: Vec<String>,
    #[serde(default)]
    pub mcp_server_ids: Vec<String>,
    #[serde(default)]
    pub has_attachments: bool,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionDraftReconciliationKind {
    PolicyGeneration,
    Provider,
    Model,
    PermissionMode,
    Skill,
    McpServer,
    Attachment,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExecutionDraftReconciliationReason {
    pub kind: ExecutionDraftReconciliationKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource_id: Option<String>,
    pub reason: String,
}

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ExecutionDraftReconciliation {
    pub draft: ExecutionDraftSelection,
    pub changed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reasons: Vec<ExecutionDraftReconciliationReason>,
}

pub(crate) fn reconcile_composer_policy(
    linked: bool,
    domain: &mut super::state_machine::ComposerDomainState,
    fingerprint: &mut Option<String>,
    policy: &AuthorizationExecutionDraftPolicyProjection,
) -> ExecutionDraftReconciliation {
    use super::{capabilities::ComposerCapabilityKind, skill_selection::ComposerSkillSelection};
    if domain.selected_mode.is_tool_free() {
        domain.capabilities.clear();
        domain.skill_selections.clear();
    }
    // Hidden picker selections obey changes to the same workspace policy.
    // A revoked choice must not be resurrected on the next mode switch.
    domain.model_selections.retain(|_, selection| {
        let draft = ExecutionDraftSelection {
            policy_fingerprint: fingerprint.clone(),
            provider: selection.selected_provider.clone(),
            model: selection.selected_model.clone(),
            permission_mode: None,
            skill_ids: vec![],
            mcp_server_ids: vec![],
            has_attachments: false,
        };
        let allowed = reconcile_execution_draft(&draft, policy).draft;
        allowed.provider == draft.provider && allowed.model == draft.model
    });
    let mut skill_ids = Vec::new();
    let mut mcp_server_ids = Vec::new();
    if !linked {
        for capability in &domain.capabilities {
            match &capability.kind {
                ComposerCapabilityKind::Plugin { .. } | ComposerCapabilityKind::App { .. } => {}
                ComposerCapabilityKind::Skill { skill_id, .. } => {
                    skill_ids.push(skill_id.as_str().to_owned());
                }
                ComposerCapabilityKind::McpServer { name, .. } => {
                    mcp_server_ids.push(name.clone());
                }
                ComposerCapabilityKind::McpTool { server_name, .. } => {
                    mcp_server_ids.push(server_name.clone());
                }
            }
        }
        for selection in &domain.skill_selections {
            match selection {
                ComposerSkillSelection::Skill { skill_id, .. } => {
                    skill_ids.push(skill_id.as_str().to_owned());
                }
                ComposerSkillSelection::SkillPack { pack_id } => {
                    skill_ids.push(pack_id.as_str().to_owned());
                }
            }
        }
    }
    skill_ids.sort();
    skill_ids.dedup();
    mcp_server_ids.sort();
    mcp_server_ids.dedup();

    let mut reconciliation = reconcile_execution_draft(
        &ExecutionDraftSelection {
            policy_fingerprint: fingerprint.clone(),
            provider: domain.selected_provider.clone(),
            model: domain.selected_model.clone(),
            permission_mode: (!domain.selected_mode.is_tool_free())
                .then_some(domain.selected_permission_mode),
            skill_ids,
            mcp_server_ids,
            has_attachments: !domain.attachments.is_empty(),
        },
        policy,
    );
    if domain.selected_mode.is_tool_free() {
        reconciliation.draft.permission_mode = None;
    }
    let allowed_skills = reconciliation
        .draft
        .skill_ids
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let allowed_mcp = reconciliation
        .draft
        .mcp_server_ids
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    if !linked {
        domain
            .capabilities
            .retain(|capability| match &capability.kind {
                ComposerCapabilityKind::Plugin { .. } | ComposerCapabilityKind::App { .. } => true,
                ComposerCapabilityKind::Skill { skill_id, .. } => {
                    allowed_skills.contains(skill_id.as_str())
                }
                ComposerCapabilityKind::McpServer { name, .. } => {
                    allowed_mcp.contains(name.as_str())
                }
                ComposerCapabilityKind::McpTool { server_name, .. } => {
                    allowed_mcp.contains(server_name.as_str())
                }
            });
        domain.skill_selections.retain(|selection| match selection {
            ComposerSkillSelection::Skill { skill_id, .. } => {
                allowed_skills.contains(skill_id.as_str())
            }
            ComposerSkillSelection::SkillPack { pack_id } => {
                allowed_skills.contains(pack_id.as_str())
            }
        });
    }
    if !reconciliation.draft.has_attachments {
        domain.attachments.clear();
    }
    domain.selected_provider = reconciliation.draft.provider.clone();
    domain.selected_model = reconciliation.draft.model.clone();
    if domain.selected_provider.is_none() || domain.selected_model.is_none() {
        domain.selected_reasoning_effort = None;
        domain.selected_context_window = None;
        domain.selected_service_mode = None;
        domain.selected_context_authority = None;
    }
    *fingerprint = reconciliation.draft.policy_fingerprint.clone();
    if let Some(mode) = reconciliation.draft.permission_mode {
        domain.selected_permission_mode = mode;
    }
    if !linked && domain.selected_provider.is_none() {
        domain.capability_target = super::capabilities::ComposerCapabilityTarget::native();
    }
    if domain.selected_provider.is_none() || domain.selected_model.is_none() {
        domain.model_manually_selected = false;
    }
    reconciliation
}

pub fn reconcile_execution_draft(
    draft: &ExecutionDraftSelection,
    policy: &AuthorizationExecutionDraftPolicyProjection,
) -> ExecutionDraftReconciliation {
    let mut next = draft.clone();
    let mut reasons = Vec::new();
    if draft.policy_fingerprint.as_deref() != Some(policy.fingerprint.as_str()) {
        reasons.push(reason(
            ExecutionDraftReconciliationKind::PolicyGeneration,
            None,
        ));
    }
    next.policy_fingerprint = Some(policy.fingerprint.clone());

    match next.provider.as_deref() {
        Some(provider) => {
            if let Some(runtime_id) = runtime_id_from_cli_runtime_provider_key(provider) {
                if !selector_allows(&policy.resources.cli_runtimes, runtime_id) {
                    reasons.push(reason(
                        ExecutionDraftReconciliationKind::Provider,
                        Some(provider.to_owned()),
                    ));
                    next.provider = None;
                    next.model = None;
                } else if let Some(model) = next.model.as_deref()
                    && !policy.resources.cli_models_all
                    && !policy
                        .resources
                        .cli_models
                        .iter()
                        .any(|grant| grant.runtime_id == runtime_id && grant.model == model)
                {
                    reasons.push(reason(
                        ExecutionDraftReconciliationKind::Model,
                        Some(model.to_owned()),
                    ));
                    next.model = None;
                }
            } else if !selector_allows(&policy.resources.providers, provider) {
                reasons.push(reason(
                    ExecutionDraftReconciliationKind::Provider,
                    Some(provider.to_owned()),
                ));
                next.provider = None;
                next.model = None;
            } else if let Some(model) = next.model.as_deref()
                && !policy.resources.provider_models_all
                && !policy
                    .resources
                    .provider_models
                    .iter()
                    .any(|grant| grant.provider == provider && grant.model == model)
            {
                reasons.push(reason(
                    ExecutionDraftReconciliationKind::Model,
                    Some(model.to_owned()),
                ));
                next.model = None;
            }
        }
        None if next.model.is_some() => {
            reasons.push(reason(
                ExecutionDraftReconciliationKind::Model,
                next.model.clone(),
            ));
            next.model = None;
        }
        None => {}
    }

    if next.permission_mode.is_none_or(|mode| {
        !policy
            .permission_options
            .iter()
            .any(|option| option.mode == mode)
    }) {
        if let Some(mode) = next.permission_mode {
            reasons.push(reason(
                ExecutionDraftReconciliationKind::PermissionMode,
                Some(mode.as_str().to_owned()),
            ));
        }
        next.permission_mode = policy.permission_options.last().map(|option| option.mode);
    }

    next.skill_ids.retain(|id| {
        let allowed = selector_allows(&policy.resources.skills, id);
        if !allowed {
            reasons.push(reason(
                ExecutionDraftReconciliationKind::Skill,
                Some(id.clone()),
            ));
        }
        allowed
    });
    next.mcp_server_ids.retain(|id| {
        let allowed = selector_allows(&policy.resources.mcp_servers, id);
        if !allowed {
            reasons.push(reason(
                ExecutionDraftReconciliationKind::McpServer,
                Some(id.clone()),
            ));
        }
        allowed
    });
    if next.has_attachments && !policy.can_attach_artifacts {
        reasons.push(reason(ExecutionDraftReconciliationKind::Attachment, None));
        next.has_attachments = false;
    }

    ExecutionDraftReconciliation {
        changed: &next != draft,
        draft: next,
        reasons,
    }
}

fn selector_allows(selector: &AuthorizationResourceSelector, id: &str) -> bool {
    selector.all || selector.ids.iter().any(|allowed| allowed == id)
}

fn reason(
    kind: ExecutionDraftReconciliationKind,
    resource_id: Option<String>,
) -> ExecutionDraftReconciliationReason {
    ExecutionDraftReconciliationReason {
        kind,
        resource_id,
        reason: "not_allowed_by_current_policy".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pioneer_protocol::{
        AuthorizationCliModelGrant, AuthorizationOperationalResourceProjection,
        AuthorizationProviderModelGrant,
    };

    fn policy(
        resources: AuthorizationOperationalResourceProjection,
    ) -> AuthorizationExecutionDraftPolicyProjection {
        AuthorizationExecutionDraftPolicyProjection {
            fingerprint: "policy-v1".to_owned(),
            resources,
            permission_options: Vec::new(),
            can_attach_artifacts: false,
            mcp_invocation_limits: Default::default(),
        }
    }

    fn draft(provider: &str, model: &str) -> ExecutionDraftSelection {
        ExecutionDraftSelection {
            provider: Some(provider.to_owned()),
            model: Some(model.to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn empty_provider_model_grants_mean_none_unless_all_is_explicit() {
        let base = AuthorizationOperationalResourceProjection {
            fingerprint: "resources-v1".to_owned(),
            providers: AuthorizationResourceSelector {
                all: false,
                ids: vec!["provider-a".to_owned()],
            },
            ..Default::default()
        };

        let denied =
            reconcile_execution_draft(&draft("provider-a", "model-a"), &policy(base.clone()));
        assert_eq!(denied.draft.provider.as_deref(), Some("provider-a"));
        assert_eq!(denied.draft.model, None);

        let allowed = reconcile_execution_draft(
            &draft("provider-a", "model-a"),
            &policy(AuthorizationOperationalResourceProjection {
                provider_models_all: true,
                ..base
            }),
        );
        assert_eq!(allowed.draft.model.as_deref(), Some("model-a"));
    }

    #[test]
    fn exact_provider_and_cli_model_grants_preserve_only_the_matching_pair() {
        let provider_policy = policy(AuthorizationOperationalResourceProjection {
            fingerprint: "resources-provider".to_owned(),
            providers: AuthorizationResourceSelector {
                all: false,
                ids: vec!["provider-a".to_owned()],
            },
            provider_models: vec![AuthorizationProviderModelGrant {
                provider: "provider-a".to_owned(),
                model: "model-a".to_owned(),
            }],
            ..Default::default()
        });
        assert_eq!(
            reconcile_execution_draft(&draft("provider-a", "model-a"), &provider_policy)
                .draft
                .model
                .as_deref(),
            Some("model-a")
        );
        assert_eq!(
            reconcile_execution_draft(&draft("provider-a", "model-b"), &provider_policy)
                .draft
                .model,
            None
        );

        let cli_policy = policy(AuthorizationOperationalResourceProjection {
            fingerprint: "resources-cli".to_owned(),
            cli_runtimes: AuthorizationResourceSelector {
                all: false,
                ids: vec!["codex".to_owned()],
            },
            cli_models: vec![AuthorizationCliModelGrant {
                runtime_id: "codex".to_owned(),
                model: "model-a".to_owned(),
            }],
            ..Default::default()
        });
        assert_eq!(
            reconcile_execution_draft(&draft("cli_runtime:codex", "model-a"), &cli_policy)
                .draft
                .model
                .as_deref(),
            Some("model-a")
        );
        assert_eq!(
            reconcile_execution_draft(&draft("cli_runtime:codex", "model-b"), &cli_policy)
                .draft
                .model,
            None
        );
    }
}
