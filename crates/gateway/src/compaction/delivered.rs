//! Current authorization for exact, already acknowledged Task output snapshots.
//! Delivery identity is a locator, never a grant to read the child's originals.
use super::*;
use crate::{
    auth::AuthenticatedSessionPrincipal,
    authorization::{
        AuthorizationDecision, AuthorizationResolver, AuthorizationService, DenyReason,
        ProofResolution, ResourceAction,
    },
    message::MessageProcessor,
};
use anyhow::Context;
use pioneer_crud::compaction::{HistoryReadFence, TaskDeliveryOutputSnapshot};
use pioneer_observability::turn_startup::{Stage, Work, record_work, scope_current_stage};
use std::collections::{BTreeMap, BTreeSet};

pub(super) enum VerifiedOutputReferences {
    Paged(Vec<pioneer_compaction::frozen::FrozenMessageRef>),
    Held(pioneer_crud::compaction::PreparedTaskOutput),
}

pub(crate) struct AuthorizedOutputBranch {
    pub(super) snapshot: TaskDeliveryOutputSnapshot,
    pub(super) verified_references: Option<VerifiedOutputReferences>,
    pub(super) acknowledgement: SourceRef,
    pub(super) acknowledgements: Vec<SourceRef>,
    pub(super) source_threads: BTreeSet<String>,
}

/// Probe only the destination, never a temporal ancestor. Move the result into
/// that capture once, without caching anything across retries.
pub(crate) enum PrefixProbe {
    NoBoundary,
    Resume {
        working: bool,
        local_graph: bool,
        links: BTreeMap<String, (String, String)>,
    },
    Candidate(Box<super::coverage::CheckpointGraphResolver>),
}

/// Kept inside this request; this is not a reusable permission token. The
/// consumer rechecks the authorization generation before publishing its result.
pub(crate) struct AuthorizedOutputSet {
    pub(super) workspace: String,
    pub(super) destination: String,
    /// Native checkpoint accepted before `fence`. A later published head must
    /// not import sources beyond this output-selection boundary.
    pub(super) checkpoint: Option<String>,
    pub(super) fence: HistoryReadFence,
    pub(super) selection: serde_json::Value,
    pub(super) authorization_revision: u64,
    pub(super) source_epochs: BTreeMap<String, u64>,
    pub(super) branches: Vec<AuthorizedOutputBranch>,
}

pub(super) async fn can_read_originals(
    resolver: &AuthorizationResolver,
    principal: &AuthenticatedSessionPrincipal,
    workspace: &str,
    thread: &str,
) -> Result<bool> {
    let action = ResourceAction::ThreadRead;
    let gate = AuthorizationService::new().authorize_action(
        principal.kind,
        principal.role_key.as_ref(),
        action,
    );
    let proof = resolver
        .authorize_thread(principal, &gate, action, thread, Some(workspace))
        .await?;
    if matches!(
        proof.denial(),
        Some(AuthorizationDecision::Deny {
            reason: DenyReason::MissingAuthoritativeResource,
            ..
        })
    ) {
        return Ok(matches!(
            resolver
                .authorize_internal_thread_via_root(
                    principal,
                    &gate,
                    action,
                    thread,
                    Some(workspace)
                )
                .await?,
            ProofResolution::Authorized(_)
        ));
    }
    Ok(matches!(proof, ProofResolution::Authorized(_)))
}

#[derive(Debug)]
pub(super) struct FullDeliveryHistory;

impl std::fmt::Display for FullDeliveryHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("delivery selection requires the full checkpoint history")
    }
}

impl std::error::Error for FullDeliveryHistory {}

impl MessageProcessor {
    /// Select only a queue-bound manifest acknowledged before the common fence,
    /// then authorize every original source scope before reading any payload.
    /// A denied branch leaves its previously delivered summary in the context.
    async fn authorize_delivered_output_branches_before(
        &self,
        store: &CrudStore,
        principal: &AuthenticatedSessionPrincipal,
        workspace: &str,
        destination: &str,
        use_checkpoint: bool,
        single_line: bool,
        before: Option<chrono::DateTime<chrono::FixedOffset>>,
        excluded_turn: Option<&str>,
    ) -> Result<(AuthorizedOutputSet, Option<PrefixProbe>)> {
        scope_current_stage(Stage::HistoryOutputs, async {
            let authorization_revision = self.current_authorization_revision().await?;
            let resolver = AuthorizationResolver::new(store.clone());
            let mut access = BTreeMap::new();
            let mut branches: Vec<AuthorizedOutputBranch> = Vec::new();
            // Retain already verified metadata only for this preparation. Larger
            // selections can always use the ordinary paged reader again.
            let mut remaining_reference_bytes = 4 * pioneer_crud::compaction::SOURCE_PAGE_BYTES;
            let mut seen = BTreeMap::<String, Option<usize>>::new();
            let mut references = Vec::new();
            let destination_read =
                can_read_originals(&resolver, principal, workspace, destination).await?;
            ensure!(
                destination_read,
                "destination history is unavailable or access is denied"
            );
            super::history::prepare_history(&store, workspace, destination).await?;
            let epoch = store
                .compaction_projection_version(workspace, destination)
                .await?;
            let checkpoint = store
                .compaction_head(&super::native::native_owner(workspace, destination))
                .await?;
            let mut fence = store.compaction_history_read_fence().await?;
            // Avoid a second authorization pass when no local checkpoint
            // boundary precedes this turn. Capture still verifies coverage
            // before it can omit any earlier turns or deliveries.
            let mut prefix = None;
            if use_checkpoint
                && let (Some(head), Some(turn)) = (checkpoint.as_deref(), excluded_turn)
            {
                if let Some(cut) = store
                    .history_resume(workspace, destination, head, turn, epoch, &fence)
                    .await?
                {
                    fence.resume_turns = Some(cut.turns);
                    prefix = Some(PrefixProbe::Resume {
                        working: cut.working,
                        local_graph: single_line,
                        links: cut.links,
                    });
                } else if single_line
                    && store
                        .compaction_history_tail_available(workspace, destination, head, turn)
                        .await?
                {
                    fence.delivery_checkpoint.clone_from(&checkpoint);
                } else if single_line {
                    prefix = Some(PrefixProbe::NoBoundary);
                }
            }
            fence.before = before;
            let metadata = async {
                if let Some(id) = fence.delivery_checkpoint.as_deref() {
                    let mut graph = Box::<super::coverage::CheckpointGraphResolver>::default();
                    // Only sealed metadata after approving the destination.
                    // Permissions and exact source identities are checked at use.
                    let _ = graph.prefetch_published(store, workspace, id).await?;
                    prefix = Some(PrefixProbe::Candidate(graph));
                }
                Ok::<_, anyhow::Error>(())
            };
            let (selection, ()) = tokio::try_join!(
                store.history_lane_selection(workspace, destination, excluded_turn, &fence, true),
                metadata
            )?;
            let mut source_epochs = BTreeMap::from([(destination.to_owned(), epoch)]);
            access.insert(destination.to_owned(), true);
            let turns = selection
                .as_object()
                .context("missing delivery selection")?
                .values()
                .filter(|row| row["bound"].as_bool() == Some(true))
                .filter_map(|row| row["turn"].as_str())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect::<Vec<_>>();
            // Old acknowledgements may still authorize an uncovered import.
            // Only turns with an actual delivered binding need event discovery.
            for turns in turns.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
                let mut after: Option<(String, i64)> = None;
                loop {
                    let mut page = store
                        .compaction_selected_delivery_page(
                            workspace,
                            destination,
                            turns,
                            after.as_ref().map(|(id, seq)| (id.as_str(), *seq)),
                            &fence,
                        )
                        .await?;
                    record_work(Work::Pages, 1);
                    if !page.unprojected_events.is_empty() {
                        let mut remaining = page.unprojected_events.as_slice();
                        while !remaining.is_empty() {
                            let (count, payloads) = store
                                .compaction_reference_payload_batch(
                                    workspace,
                                    destination,
                                    remaining,
                                )
                                .await?;
                            ensure!(
                                count > 0 && count <= remaining.len() && count == payloads.len(),
                                "invalid delivery event payload page"
                            );
                            let (ready, tail) = remaining.split_at(count);
                            for (source, payload) in ready.iter().zip(payloads) {
                                let event: pioneer_crud::CanonicalTurnEventPayload =
                                    serde_json::from_str(&payload)?;
                                ensure!(
                                    store
                                        .compaction_record_event_projection(
                                            workspace,
                                            destination,
                                            source,
                                            &event
                                        )
                                        .await?,
                                    pioneer_crud::compaction::HistoryPreparationChanged(
                                        "delivery event changed while refreshing its metadata"
                                    )
                                );
                            }
                            remaining = tail;
                        }
                        page = store
                            .compaction_recheck_delivered_output_page(
                                workspace,
                                destination,
                                &page,
                                &fence,
                            )
                            .await?;
                        record_work(Work::Pages, 1);
                    }
                    references.extend(page.entries);
                    if page.done {
                        break;
                    }
                    let next = page
                        .selected_events
                        .last()
                        .context("empty continuation for delivery sources")?;
                    let turn = next
                        .source
                        .scope
                        .strip_prefix("event:")
                        .context("invalid acknowledgement scope")?;
                    after = Some((turn.to_owned(), next.sequence));
                }
            }
            // Delivery Turn/sequence order is unrelated to capture order. Retain
            // only necessary output references, then recover the original global
            // acknowledgement ordering without loading or sorting event history.
            references.sort_by_key(|reference| reference.capture_order);
            for page in references.chunks(pioneer_crud::compaction::SOURCE_PAGE_ROWS as usize) {
                let ids = page
                    .iter()
                    .filter(|r| !seen.contains_key(&r.delivery_id))
                    .map(|r| r.delivery_id.as_str())
                    .collect::<Vec<_>>();
                let mut snapshots = store
                    .compaction_delivery_outputs(workspace, &ids)
                    .await?
                    .into_iter()
                    .map(|snapshot| (snapshot.delivery_id.clone(), snapshot))
                    .collect::<BTreeMap<_, _>>();
                // Hold immutable references only for this capture. Delivery
                // bindings and source permissions are checked below as usual.
                let mut prepared = store
                    .compaction_prepare_task_outputs(
                        workspace,
                        &snapshots.values().map(|s| &s.output).collect::<Vec<_>>(),
                        remaining_reference_bytes,
                    )
                    .await?;
                for reference in page {
                    if let Some(accepted) = seen.get(&reference.delivery_id) {
                        if let Some(index) = accepted {
                            branches[*index]
                                .acknowledgements
                                .push(reference.acknowledgement.clone());
                        }
                        continue;
                    }
                    seen.insert(reference.delivery_id.clone(), None);
                    let Some(snapshot) = snapshots.remove(&reference.delivery_id) else {
                        // A dangling manifest with an unchanged binding is a data
                        // error. Compare this acknowledgement and its own binding.
                        let key = format!("d:{}", reference.delivery_id);
                        let unchanged = store
                            .history_delivery_matches(
                                workspace,
                                destination,
                                excluded_turn,
                                &fence,
                                &reference.delivery_id,
                                selection.get(&key),
                            )
                            .await?;
                        ensure!(
                            unchanged
                                && store
                                    .compaction_references_current(
                                        workspace,
                                        destination,
                                        std::slice::from_ref(&reference.acknowledgement)
                                    )
                                    .await?,
                            pioneer_crud::compaction::HistoryPreparationChanged(
                                "acknowledged delivery changed before loading its output"
                            )
                        );
                        anyhow::bail!("acknowledged Task binding has no matching output");
                    };
                    ensure!(
                        snapshot.candidate_id == reference.candidate_id
                            && snapshot.output.task_run_turn_id == reference.task_run_turn_id
                            && snapshot.output.source_thread == reference.source_thread
                            && snapshot.output.source_turn == reference.source_turn,
                        pioneer_crud::compaction::HistoryPreparationChanged(
                            "selected delivery points to a different output"
                        )
                    );
                    let key = format!("d:{}", reference.delivery_id);
                    let selected_output = serde_json::json!([
                        snapshot.candidate_id,
                        snapshot.output.task_run_turn_id,
                        snapshot.output.source_thread,
                        snapshot.output.source_turn,
                        snapshot.output.history.manifest_id,
                        snapshot.output.history.identity_sha256,
                        snapshot.output.history.messages,
                    ]);
                    ensure!(
                        selection.get(&key).and_then(|row| row.get("output"))
                            == Some(&selected_output),
                        pioneer_crud::compaction::HistoryPreparationChanged(
                            "delivery changed after selecting its turn"
                        )
                    );
                    let output = &snapshot.output;
                    let (source_threads, verified_references, reference_bytes) = if let Some(held) =
                        prepared.remove(&output.history.manifest_id)
                        && held.bytes() <= remaining_reference_bytes
                    {
                        let mut scopes = BTreeSet::from([output.source_thread.clone()]);
                        for item in
                            held.references(workspace, &output.source_thread, &output.history)?
                        {
                            scopes.insert(item.source_thread.clone());
                            scopes.extend(item.context_thread.iter().cloned());
                        }
                        let bytes = held.bytes();
                        (scopes, Some(VerifiedOutputReferences::Held(held)), bytes)
                    } else {
                        let (scopes, items, bytes) =
                            super::frozen::accepted_history_scopes_prepared(
                                &store,
                                workspace,
                                &output.source_thread,
                                &serde_json::to_string(&output.history)?,
                                remaining_reference_bytes,
                            )
                            .await?;
                        (scopes, items.map(VerifiedOutputReferences::Paged), bytes)
                    };
                    let mut permitted = true;
                    for thread in &source_threads {
                        if !access.contains_key(thread) {
                            access.insert(
                                thread.clone(),
                                can_read_originals(&resolver, principal, workspace, thread).await?,
                            );
                        }
                        if !access[thread] {
                            permitted = false;
                            break;
                        }
                    }
                    if !permitted {
                        continue;
                    }
                    for thread in &source_threads {
                        if !source_epochs.contains_key(thread) {
                            source_epochs.insert(
                                thread.clone(),
                                store
                                    .compaction_projection_version(workspace, thread)
                                    .await?,
                            );
                        }
                    }
                    remaining_reference_bytes -= reference_bytes;
                    seen.insert(reference.delivery_id.clone(), Some(branches.len()));
                    branches.push(AuthorizedOutputBranch {
                        snapshot,
                        verified_references,
                        acknowledgements: vec![reference.acknowledgement.clone()],
                        acknowledgement: reference.acknowledgement.clone(),
                        source_threads,
                    });
                }
            }
            ensure!(
                self.current_authorization_revision().await? == authorization_revision,
                pioneer_crud::compaction::HistoryPreparationChanged(
                    "authorization changed while selecting Task originals"
                )
            );
            ensure!(
                store
                    .compaction_projection_version(workspace, destination)
                    .await?
                    == epoch,
                pioneer_crud::compaction::HistoryPreparationChanged(
                    "delivery history changed while selecting Task originals"
                )
            );
            record_work(Work::Branches, branches.len() as u64);
            Ok((
                AuthorizedOutputSet {
                    workspace: workspace.into(),
                    destination: destination.into(),
                    checkpoint,
                    fence,
                    selection,
                    authorization_revision,
                    source_epochs,
                    branches,
                },
                prefix,
            ))
        })
        .await
    }
    /// Return the descriptor only after rechecking the same authorization
    /// generation that admitted all foreign originals. Runtime callers switch
    /// to this entry point together with accepted-source CAS support.
    #[allow(clippy::too_many_arguments)]
    #[cfg(test)]
    pub(crate) async fn capture_authorized_task_basis(
        &self,
        store: &CrudStore,
        principal: &AuthenticatedSessionPrincipal,
        workspace: &str,
        destination: &str,
        basis_turn: Option<&str>,
        excluded_turn: Option<&str>,
        policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    ) -> Result<String> {
        let prepared = self
            .capture_authorized_task_basis_prepared(
                store,
                principal,
                workspace,
                destination,
                basis_turn,
                excluded_turn,
                policy,
            )
            .await?;
        Ok(serde_json::to_string(&prepared.descriptor)?)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn capture_authorized_task_basis_prepared(
        &self,
        store: &CrudStore,
        principal: &AuthenticatedSessionPrincipal,
        workspace: &str,
        destination: &str,
        basis_turn: Option<&str>,
        excluded_turn: Option<&str>,
        policy: Option<&pioneer_protocol::TaskAgentContextPolicy>,
    ) -> Result<super::frozen::PreparedHistory> {
        // Keep fresh canonical preview dependencies through admission of the
        // existing frozen read hold, including CLI and background preparation.
        let _preview_activity = self.artifact_service.html_preview_activity_signaled().await;
        scope_current_stage(Stage::HistoryAuthority, async {
            let authorization_revision = self.current_authorization_revision().await?;
            let authority =
                pioneer_crud::task_read_authority_revision(&store.database_connection(), false)
                    .await?;
            ensure!(
                u64::try_from(authority.policy_generation)? == authorization_revision,
                pioneer_crud::compaction::HistoryPreparationChanged("history read policy changed")
            );
            let resolver = AuthorizationResolver::new(store.clone());
            let mut lines = super::frozen::conversation_history_lines(
                store,
                workspace,
                destination,
                excluded_turn,
                policy,
                Some((&resolver, principal)),
            )
            .await?;
            lines.last_mut().expect("destination line").source_turn = basis_turn.map(str::to_owned);
            let mut use_checkpoint =
                excluded_turn.is_some() && policy.is_none_or(|p| p.include_parent_summary);
            loop {
                let mut outputs = Vec::with_capacity(lines.len());
                let mut prefix = None;
                for (index, line) in lines.iter().enumerate() {
                    if super::frozen::policy_omits_history(line.policy.as_ref()) {
                        outputs.push(None);
                        continue;
                    }
                    let (authorized, probe) = self
                        .authorize_delivered_output_branches_before(
                            store,
                            principal,
                            workspace,
                            &line.thread,
                            use_checkpoint && index + 1 == lines.len() && line.before.is_none(),
                            lines.len() == 1,
                            line.before,
                            line.excluded_turn.as_deref(),
                        )
                        .await?;
                    if probe.is_some() {
                        prefix = probe;
                    }
                    outputs.push(Some(authorized));
                }
                ensure!(
                    outputs
                        .iter()
                        .flatten()
                        .all(|outputs| outputs.authorization_revision == authorization_revision),
                    pioneer_crud::compaction::HistoryPreparationChanged(
                        "authorization changed between history lines"
                    )
                );
                let selections = outputs.iter().map(Option::as_ref).collect::<Vec<_>>();
                let capture = super::frozen::capture_conversation_lines_prepared(
                    store,
                    workspace,
                    &lines,
                    &selections,
                    prefix,
                )
                .await;
                let mut prepared = match capture {
                    Ok(prepared) => prepared,
                    Err(error) if use_checkpoint && error.is::<FullDeliveryHistory>() => {
                        use_checkpoint = false;
                        continue;
                    }
                    Err(error)
                        if error.is::<sea_orm::DbErr>()
                            || error
                                .is::<pioneer_crud::compaction::HistoryPreparationChanged>() =>
                    {
                        return Err(error);
                    }
                    Err(error) => {
                        // A disappearing original can fail decoding or lookup before the normal
                        // end-of-capture check. Retry only if the captured dependencies changed.
                        for (line, output) in lines.iter().zip(&outputs) {
                            let Some(output) = output else { continue };
                            let proof = pioneer_crud::compaction::HistoryPublication {
                                authority: Some(authority),
                                dispatch_epochs: output.source_epochs.clone(),
                                lanes: vec![pioneer_crud::compaction::LaneHistoryRead {
                                    thread: line.thread.clone(),
                                    excluded: line.excluded_turn.clone(),
                                    fence: output.fence.clone(),
                                    head: Some(output.checkpoint.clone()),
                                    selection: output.selection.clone(),
                                    turns: None,
                                    prefix_modes: serde_json::json!([]),
                                }],
                            };
                            store.verify_history_for_dispatch(workspace, &proof).await?;
                        }
                        return Err(error);
                    }
                };
                ensure!(
                    self.current_authorization_revision().await? == authorization_revision,
                    pioneer_crud::compaction::HistoryPreparationChanged(
                        "authorization changed while freezing conversation history"
                    )
                );
                prepared.publication.authority = Some(authority);
                #[cfg(test)]
                if prepared.publication.lanes.last().is_some_and(|lane| {
                    lane.thread == destination && lane.fence.resume_turns.is_some()
                }) {
                    self.resumed_capture_count
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                return Ok(prepared);
            }
        })
        .await
    }
}
