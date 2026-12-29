use super::timeline_cursor::{
    ResolvedTimelineAnchor, TimelineLimitPolicy, encode_thread_timeline_cursor,
    encode_turn_work_cursor, resolve_thread_timeline_anchor, resolve_turn_work_anchor,
    validate_timeline_limit,
};
use super::*;
use crate::authorization::{AuthorizationExternalError, AuthorizedThread, AuthorizedTurn};
use anyhow::{Context, Result, anyhow, bail};
use pioneer_crud::{
    BLOCK_KIND_APPROVAL, BLOCK_KIND_ASSISTANT_MESSAGE, BLOCK_KIND_DETACHED_TASK_RUN,
    BLOCK_KIND_RUNNING, BLOCK_KIND_SYSTEM, BLOCK_KIND_TURN_WORK, BLOCK_KIND_USER_MESSAGE,
    ProjectionPageAnchor, SEMANTIC_TIMELINE_PROJECTION_VERSION, ThreadTimelineApprovalScope,
    WORK_VISIBILITY_VISIBLE, approval_block_id,
};
use pioneer_entity::{thread_timeline_block, turn_work_item_projection, turn_work_projection};
use pioneer_observability::opening::{
    Timing as OpeningTiming, parallel_branch, segment as opening_segment,
};
use pioneer_protocol::{
    CLIRuntimePendingRequest, CLIRuntimePendingRequestStatus, CLIRuntimeRequestKind,
    ThreadReadParams, ThreadTimelinePageParams, ThreadTimelinePageResponse, TimelineBlock,
    TimelineBlockKind, TimelinePageInfo, TimelineReplySummary, Turn, TurnItem, TurnWorkBlock,
    TurnWorkItem, TurnWorkItemStatus, TurnWorkItemsGetParams, TurnWorkItemsGetResponse,
    TurnWorkPageParams, TurnWorkPageResponse, TurnWorkPresentation, TurnWorkState, UserInput,
    UserMessageAttachment,
};

const TURN_WORK_ITEMS_GET_MAX_IDS: usize = 200;
const TURN_WORK_SNAPSHOT_MAX_ATTEMPTS: usize = 4;
const TIMELINE_REPLY_TEXT_MAX_CHARS: usize = 280;

fn timeline_public_error(
    request_id: Option<RequestId>,
    jsonrpc_code: i64,
    diagnostic: impl std::fmt::Display,
) -> JsonRpcErrorResponse {
    let public_code = if jsonrpc_code == INVALID_PARAMS_CODE {
        pioneer_protocol::PublicErrorCode::InvalidInput
    } else {
        pioneer_protocol::PublicErrorCode::Internal
    };
    crate::public_error::agent_rpc_error(
        request_id,
        jsonrpc_code,
        public_code,
        pioneer_protocol::PublicErrorStage::Observation,
        diagnostic,
    )
}

fn timeline_delivery_error(
    request_id: Option<RequestId>,
    jsonrpc_code: i64,
    diagnostic: impl std::fmt::Display,
) -> JsonRpcErrorResponse {
    crate::public_error::agent_rpc_error(
        request_id,
        jsonrpc_code,
        pioneer_protocol::PublicErrorCode::Internal,
        pioneer_protocol::PublicErrorStage::Delivery,
        diagnostic,
    )
}

struct ThreadTimelineRowsPage {
    rows: Vec<thread_timeline_block::Model>,
    has_more_before: bool,
    has_more_after: bool,
}

struct TurnWorkRowsPage {
    rows: Vec<turn_work_item_projection::Model>,
    has_more_before: bool,
    has_more_after: bool,
}

struct TurnWorkPageSnapshot {
    projection: turn_work_projection::Model,
    rows_page: TurnWorkRowsPage,
    items: Vec<TurnWorkItem>,
}

struct TurnWorkItemsSnapshot {
    projection: turn_work_projection::Model,
    items: Vec<TurnWorkItem>,
    removed_work_item_ids: Vec<String>,
}

enum TurnWorkProjectionRead {
    Present(turn_work_projection::Model),
    DetachedAbsent { revision: (i64, i64) },
    Absent,
}

#[derive(Default)]
struct UserMessageTimelineBatch {
    turns: HashMap<String, Turn>,
    inputs: HashMap<String, Vec<UserInput>>,
    attachments: HashMap<String, Vec<UserMessageAttachment>>,
}

#[derive(Default)]
struct AssistantMessageTimelineBatch {
    response_executions: HashMap<String, String>,
    outputs: HashMap<(String, String), Vec<pioneer_protocol::ArtifactRef>>,
    statuses: HashMap<(String, String), TurnWorkItemStatus>,
    items: HashMap<(String, String), TurnItem>,
    html: HashMap<(String, String), Vec<pioneer_protocol::HtmlPublication>>,
    authors: HashMap<String, pioneer_protocol::TurnAuthorSnapshot>,
}

// A collaboration root owns the history block, but its source turn belongs
// to the child thread. Use that ID only for the batched author lookup.
fn workflow_report_turn_hint(row: &thread_timeline_block::Model) -> Option<String> {
    if row.block_kind != BLOCK_KIND_APPROVAL
        || row.turn_id.is_some()
        || row.source_kind.as_deref() != Some("workflow_message")
    {
        return None;
    }
    #[derive(serde::Deserialize)]
    struct Origin {
        #[serde(rename = "turnId")]
        turn_id: String,
    }
    serde_json::from_str::<Origin>(&row.metadata_json)
        .ok()
        .map(|origin| origin.turn_id)
}

fn approval_author_turn_id<'a>(
    row: &'a thread_timeline_block::Model,
    record: Option<&'a CliRuntimePendingRequestRecord>,
) -> Option<&'a str> {
    if row.source_kind.as_deref() == Some("workflow_answer") {
        return None;
    }
    if let Some(id) = row.turn_id.as_deref() {
        return Some(id);
    }
    // Metadata only primes the batch. The authorized request determines
    // which child turn actually authored a report in this root.
    let record = record?;
    if row.source_kind.as_deref() == Some("workflow_message")
        && record.is_workflow_message()
        && record.status.is_terminal()
        && row.source_key.as_deref() == Some(record.request_id.as_str())
        && record.workspace_id == row.workspace_id
        && record.native_thread_id.as_deref() == Some(row.thread_id.as_str())
    {
        return record.turn_id.as_deref();
    }
    None
}

fn exact_agent_turn_input_author(turn: &Turn) -> Option<pioneer_protocol::TurnAuthorSnapshot> {
    let author = turn.author.as_ref()?;
    let pioneer_protocol::PersistedActorRef::AgentExecution(execution_id) = &author.actor else {
        return None;
    };
    let presentation = author.agent.as_ref()?;
    if &presentation.agent_execution_id != execution_id
        || presentation.to_turn_author_snapshot() != *author
    {
        return None;
    }
    Some(author.clone())
}

fn log_thread_read_outcome(
    thread_id: &str,
    through_turn_id: &str,
    outcome: &'static str,
    unread_count: u64,
    started: std::time::Instant,
) {
    debug!(
        thread_id,
        through_turn_id,
        operation = "thread_read",
        outcome,
        unread_count,
        latency_ms = started.elapsed().as_millis(),
        "Thread read cursor outcome"
    );
}

impl MessageProcessor {
    pub(super) async fn thread_read(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedThread,
        request_id: RequestId,
        params: ThreadReadParams,
    ) {
        let started = std::time::Instant::now();
        let connection_id = request_context.connection_id();
        let thread_id = params.thread_id.trim();
        let through_turn_id = params.through_turn_id.trim();
        if authorization.thread_id() != thread_id
            || thread_id.is_empty()
            || through_turn_id.is_empty()
            || params.through_block.as_ref().is_some_and(|position| {
                position.block_id.trim().is_empty() || position.sort_key.is_empty()
            })
        {
            log_thread_read_outcome(thread_id, through_turn_id, "rejected", 0, started);
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        // One persisted row for this operation, before any peer keys/ready ack.
        // Hidden reads remain valid; sidebar membership is separate from ThreadRead.
        let sidebar_visible = match self.crud_store.get_thread_by_id(thread_id).await {
            Ok(Some(thread)) if thread.workspace_id == authorization.workspace_id() => {
                thread.sidebar_visibility == "visible"
            }
            _ => {
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
                return;
            }
        };
        let push_mutation = sidebar_visible
            .then(|| {
                self.begin_thread_read_push_mutation(
                    connection_id,
                    authorization.workspace_id(),
                    thread_id,
                )
            })
            .flatten();
        let response_payload = match self
            .crud_store
            .mark_thread_read(pioneer_crud::MarkThreadReadRequest {
                through_block: params.through_block.clone(),
                workspace_id: authorization.workspace_id().to_owned(),
                thread_id: thread_id.to_owned(),
                principal_id: request_context.principal().principal_id.clone(),
                through_turn_id: through_turn_id.to_owned(),
                read_at_unix: now_timestamp_secs(),
            })
            .await
        {
            Ok(response) => response,
            Err(error)
                if error
                    .downcast_ref::<pioneer_crud::ThreadReadFailure>()
                    .is_some() =>
            {
                log_thread_read_outcome(thread_id, through_turn_id, "rejected", 0, started);
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::NotFound.response(request_id),
                )
                .await;
                return;
            }
            Err(error) => {
                log_thread_read_outcome(thread_id, through_turn_id, "rejected", 0, started);
                warn!(
                    connection_id,
                    thread_id,
                    error = %format!("{error:#}"),
                    "failed to advance thread read cursor"
                );
                self.send_error(
                    connection_id,
                    AuthorizationExternalError::Unavailable.response(request_id),
                )
                .await;
                return;
            }
        };
        if sidebar_visible {
            self.dirty_push_peers(
                request_context,
                &response_payload.workspace_id,
                Some(&response_payload.thread_id),
                None,
            );
        }
        if let Some(mutation) = push_mutation {
            mutation.finish(
                Some((
                    response_payload.thread_id.clone(),
                    response_payload.unread_count,
                )),
                None,
            );
        }
        log_thread_read_outcome(
            thread_id,
            through_turn_id,
            "accepted",
            response_payload.unread_count,
            started,
        );
        let response = match JsonRpcResponse::from_result(request_id, &response_payload) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_delivery_error(
                        None,
                        INVALID_REQUEST_CODE,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };
        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send thread/read response"
            );
        }
        let notification = pioneer_protocol::ThreadReadCursorChangedNotification {
            workspace_id: response_payload.workspace_id,
            thread_id: response_payload.thread_id.clone(),
            cursor: response_payload.cursor,
            unread_count: response_payload.unread_count,
        };
        let candidate_connection_ids = self
            .session_manager
            .connection_ids_for_principal(&request_context.principal().principal_id)
            .await;
        self.send_thread_scoped_notification_to_connections(
            response_payload.thread_id.as_str(),
            events::THREAD_READ_CURSOR_CHANGED,
            &notification,
            candidate_connection_ids,
        )
        .await;
    }

    pub(super) async fn thread_timeline_page(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedThread,
        request_id: RequestId,
        params: ThreadTimelinePageParams,
    ) {
        let mut page_observation = pioneer_observability::opening::Measure::start(
            pioneer_observability::opening::Phase::TimelinePage,
            &pioneer_observability::scenario::Correlation::capture(),
            &[],
        );
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim() {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            page_observation.finish(pioneer_observability::opening::Result::Rejected);
            return;
        }
        if params.thread_id.trim().is_empty() {
            self.send_error(
                connection_id,
                timeline_public_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    format!(
                        "invalid params for `{}`: `thread_id` is required",
                        methods::THREAD_TIMELINE_PAGE
                    ),
                ),
            )
            .await;
            page_observation.finish(pioneer_observability::opening::Result::Rejected);
            return;
        }

        let limit =
            match validate_timeline_limit(params.limit, TimelineLimitPolicy::thread_timeline()) {
                Ok(limit) => limit,
                Err(error) => {
                    self.send_error(
                        connection_id,
                        error.into_error_response(request_id, methods::THREAD_TIMELINE_PAGE),
                    )
                    .await;
                    page_observation.finish(pioneer_observability::opening::Result::Rejected);
                    return;
                }
            };

        let anchor = match resolve_thread_timeline_anchor(
            &params.anchor,
            params.thread_id.as_str(),
            SEMANTIC_TIMELINE_PROJECTION_VERSION,
        ) {
            Ok(anchor) => anchor,
            Err(error) => {
                self.send_error(
                    connection_id,
                    error.into_error_response(request_id, methods::THREAD_TIMELINE_PAGE),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Rejected);
                return;
            }
        };
        let include_descendant_pending = matches!(&anchor, ResolvedTimelineAnchor::Newest);

        let trace = pioneer_observability::GatewayOperationTrace::start(
            pioneer_observability::GatewayOperation::ThreadTimelinePage,
        );
        trace.set_variant(match &anchor {
            ResolvedTimelineAnchor::Newest => {
                pioneer_observability::GatewayOperationVariant::ThreadTimelineNewest
            }
            ResolvedTimelineAnchor::Oldest => {
                pioneer_observability::GatewayOperationVariant::ThreadTimelineOldest
            }
            ResolvedTimelineAnchor::Before(_) => {
                pioneer_observability::GatewayOperationVariant::ThreadTimelineBefore
            }
            ResolvedTimelineAnchor::After(_) => {
                pioneer_observability::GatewayOperationVariant::ThreadTimelineAfter
            }
            ResolvedTimelineAnchor::Around(_) => {
                pioneer_observability::GatewayOperationVariant::ThreadTimelineAround
            }
        });

        let (workspace, can_observe_agent_requests) = tokio::join!(
            parallel_branch(async {
                let thread_load_stage = trace
                    .stage(pioneer_observability::GatewayOperationStage::ThreadTimelineThreadLoad);
                let result = self.crud_store.timeline_workspace(&params.thread_id).await;
                if matches!(&result, Ok(Some(_))) {
                    thread_load_stage.succeed();
                }
                result
            }),
            parallel_branch(async {
                let approval_resolve_stage = trace.stage(
                    pioneer_observability::GatewayOperationStage::ThreadTimelineApprovalResolve,
                );
                let approval_action = crate::authorization::ResourceAction::AgentRequestObserve;
                let approval_gate = crate::authorization::AuthorizationService::new()
                    .authorize_action(
                        request_context.principal().kind,
                        request_context.principal().role_key.as_ref(),
                        approval_action,
                    );
                let approval_resolver = crate::authorization::AuthorizationResolver::new(
                    self.crud_store.as_ref().clone(),
                );
                let mut approval_resolution = approval_resolver
                    .authorize_thread(
                        request_context.principal(),
                        &approval_gate,
                        approval_action,
                        params.thread_id.as_str(),
                        Some(authorization.workspace_id()),
                    )
                    .await;
                if matches!(
                    approval_resolution
                        .as_ref()
                        .ok()
                        .and_then(|resolution| resolution.denial()),
                    Some(crate::authorization::AuthorizationDecision::Deny {
                        reason: crate::authorization::DenyReason::MissingAuthoritativeResource,
                        ..
                    })
                ) {
                    approval_resolution = approval_resolver
                        .authorize_internal_thread_via_root(
                            request_context.principal(),
                            &approval_gate,
                            approval_action,
                            params.thread_id.as_str(),
                            Some(authorization.workspace_id()),
                        )
                        .await;
                }
                let can_observe_agent_requests = matches!(
                    approval_resolution,
                    Ok(crate::authorization::ProofResolution::Authorized(_))
                );
                approval_resolve_stage.succeed();
                can_observe_agent_requests
            })
        );
        let workspace_id = match workspace {
            Ok(Some(id)) => id,
            Ok(None) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("thread `{}` was not found", params.thread_id),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to load thread: {error:#}"),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
        };
        if workspace_id != authorization.workspace_id() {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            page_observation.finish(pioneer_observability::opening::Result::Failed);
            trace.finish_failure();
            return;
        }

        let approval_scope = ThreadTimelineApprovalScope {
            can_observe_agent_requests,
        };
        let rows_load_stage =
            trace.stage(pioneer_observability::GatewayOperationStage::ThreadTimelineRowsLoad);
        let rows_page = match self
            .load_thread_timeline_rows(
                params.thread_id.as_str(),
                Some(&approval_scope),
                anchor,
                limit,
            )
            .await
        {
            Ok(page) => {
                rows_load_stage.succeed();
                page
            }
            Err(error) => {
                drop(rows_load_stage);
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to load thread timeline page: {error:#}"),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
        };
        trace.record_items(
            pioneer_observability::GatewayOperationItemKind::ThreadTimelineProjectionRows,
            u64::try_from(rows_page.rows.len()).unwrap_or(u64::MAX),
        );

        let page_info_stage =
            trace.stage(pioneer_observability::GatewayOperationStage::ThreadTimelinePageInfoBuild);
        let page_info = match self.thread_timeline_page_info(
            rows_page.rows.as_slice(),
            rows_page.has_more_before,
            rows_page.has_more_after,
        ) {
            Ok(page_info) => {
                page_info_stage.succeed();
                page_info
            }
            Err(error) => {
                drop(page_info_stage);
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to encode timeline cursors: {error:#}"),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
        };

        let requested_thread_id = params.thread_id.clone();

        let (materialized, pending) = tokio::join!(
            parallel_branch(async {
                let blocks_materialize_stage = trace.stage(
                    pioneer_observability::GatewayOperationStage::ThreadTimelineBlocksMaterialize,
                );
                let result = self
                    .thread_timeline_blocks_from_rows(rows_page.rows, Some(&approval_scope))
                    .await;
                if result.is_ok() {
                    blocks_materialize_stage.succeed();
                }
                result
            }),
            parallel_branch(async {
                let descendant_pending_stage = trace.stage(
            pioneer_observability::GatewayOperationStage::ThreadTimelineDescendantPendingLoad,
        );
                let result = if include_descendant_pending {
                    self.descendant_pending_request_blocks(
                        &workspace_id,
                        &requested_thread_id,
                        Some(&approval_scope),
                    )
                    .await
                } else {
                    Ok(Vec::new())
                };
                if result.is_ok() {
                    descendant_pending_stage.succeed();
                }
                result
            })
        );
        let mut blocks = match materialized {
            Ok(blocks) => blocks,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to materialize thread timeline blocks: {error:#}"),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
        };
        if let Err(error) = self
            .enrich_codex_retry_notices(request_context, &mut blocks)
            .await
        {
            self.send_error(
                connection_id,
                timeline_public_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    format!("failed to load Codex retry notices: {error:#}"),
                ),
            )
            .await;
            page_observation.finish(pioneer_observability::opening::Result::Failed);
            trace.finish_failure();
            return;
        }
        trace.record_items(
            pioneer_observability::GatewayOperationItemKind::ThreadTimelineMaterializedBlocks,
            u64::try_from(blocks.len()).unwrap_or(u64::MAX),
        );
        let descendant_pending_blocks = match pending {
            Ok(blocks) => blocks,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to load descendant pending approvals: {error:#}"),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
        };
        trace.record_items(
            pioneer_observability::GatewayOperationItemKind::ThreadTimelineDescendantPendingBlocks,
            u64::try_from(descendant_pending_blocks.len()).unwrap_or(u64::MAX),
        );
        append_timeline_blocks_dedup(&mut blocks, descendant_pending_blocks);
        trace.record_items(
            pioneer_observability::GatewayOperationItemKind::ThreadTimelineReturnedBlocks,
            u64::try_from(blocks.len()).unwrap_or(u64::MAX),
        );

        let response_payload = ThreadTimelinePageResponse {
            workspace_id,
            thread_id: requested_thread_id,
            projection_version: SEMANTIC_TIMELINE_PROJECTION_VERSION,
            blocks,
            page: page_info,
        };
        self.foreground_starts
            .before_opening_snapshot(&response_payload.thread_id)
            .await;
        let response_encode_stage =
            trace.stage(pioneer_observability::GatewayOperationStage::ThreadTimelineResponseEncode);
        #[derive(serde::Serialize)]
        struct TimelineReply<'a> {
            jsonrpc: &'static str,
            id: RequestId,
            result: &'a ThreadTimelinePageResponse,
        }
        let response = match serde_json::to_string(&TimelineReply {
            jsonrpc: "2.0",
            id: request_id,
            result: &response_payload,
        }) {
            Ok(response) => {
                response_encode_stage.succeed();
                response
            }
            Err(error) => {
                drop(response_encode_stage);
                self.send_error(
                    connection_id,
                    timeline_delivery_error(
                        None,
                        INVALID_REQUEST_CODE,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                page_observation.finish(pioneer_observability::opening::Result::Failed);
                trace.finish_failure();
                return;
            }
        };

        let response_send_stage =
            trace.stage(pioneer_observability::GatewayOperationStage::ThreadTimelineResponseSend);
        if let Err(error) = self.send_encoded_json(connection_id, response).await {
            drop(response_send_stage);
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send thread/timeline/page response"
            );
            page_observation.finish(pioneer_observability::opening::Result::Failed);
            trace.finish_failure();
            return;
        }
        response_send_stage.succeed();
        page_observation.finish(pioneer_observability::opening::Result::Returned);
        trace.finish_success();
    }

    pub(super) async fn turn_work_page(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedTurn,
        request_id: RequestId,
        params: TurnWorkPageParams,
    ) {
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim()
            || authorization.turn_id() != params.turn_id.trim()
        {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if params.thread_id.trim().is_empty() || params.turn_id.trim().is_empty() {
            self.send_error(
                connection_id,
                timeline_public_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    format!(
                        "invalid params for `{}`: `thread_id` and `turn_id` are required",
                        methods::TURN_WORK_PAGE
                    ),
                ),
            )
            .await;
            return;
        }

        let limit = match validate_timeline_limit(params.limit, TimelineLimitPolicy::turn_work()) {
            Ok(limit) => limit,
            Err(error) => {
                self.send_error(
                    connection_id,
                    error.into_error_response(request_id, methods::TURN_WORK_PAGE),
                )
                .await;
                return;
            }
        };

        let anchor = match resolve_turn_work_anchor(
            &params.anchor,
            params.thread_id.as_str(),
            params.turn_id.as_str(),
            SEMANTIC_TIMELINE_PROJECTION_VERSION,
        ) {
            Ok(anchor) => anchor,
            Err(error) => {
                self.send_error(
                    connection_id,
                    error.into_error_response(request_id, methods::TURN_WORK_PAGE),
                )
                .await;
                return;
            }
        };

        let projection_read = match self
            .load_scoped_turn_work_projection(
                authorization.workspace_id(),
                &params.thread_id,
                &params.turn_id,
            )
            .await
        {
            Ok(read) => read,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to load turn work projection: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        let (work_projection, absent_revision) = match projection_read {
            TurnWorkProjectionRead::Present(projection) => (Some(projection), None),
            TurnWorkProjectionRead::DetachedAbsent { revision } => (None, Some(revision)),
            TurnWorkProjectionRead::Absent => (None, None),
        };

        let Some(work_projection) = work_projection else {
            // Other lawful empty page cases retain their existing behavior.
            let revision = match absent_revision {
                Some(revision) => Ok(revision),
                None => self
                    .crud_store
                    .get_turn_event_projection_stream_state(&params.turn_id)
                    .await
                    .map(|state| {
                        state
                            .map(|state| {
                                (
                                    state.projected_through_sequence,
                                    state.updated_at_unix_micros,
                                )
                            })
                            .unwrap_or_default()
                    }),
            };
            let (source_high_watermark, projection_updated_at_unix_micros) = match revision {
                Ok(revision) => revision,
                Err(error) => {
                    self.send_error(
                        connection_id,
                        timeline_public_error(
                            Some(request_id),
                            INVALID_REQUEST_CODE,
                            format!("failed to load turn work tombstone revision: {error:#}"),
                        ),
                    )
                    .await;
                    return;
                }
            };
            let workspace_id = authorization.workspace_id().to_owned();
            let response_payload = TurnWorkPageResponse {
                workspace_id,
                thread_id: params.thread_id,
                turn_id: params.turn_id,
                projection_version: SEMANTIC_TIMELINE_PROJECTION_VERSION,
                source_high_watermark,
                projection_updated_at_unix_micros,
                work: None,
                items: Vec::new(),
                page: TimelinePageInfo::default(),
            };
            self.foreground_starts
                .before_turn_snapshot(&response_payload.thread_id, &response_payload.turn_id)
                .await;
            let response = match JsonRpcResponse::from_result(request_id, &response_payload) {
                Ok(response) => response,
                Err(error) => {
                    self.send_error(
                        connection_id,
                        timeline_delivery_error(
                            None,
                            INVALID_REQUEST_CODE,
                            format!("failed to encode response: {error}"),
                        ),
                    )
                    .await;
                    return;
                }
            };
            if let Err(error) = self.send_json(connection_id, &response).await {
                warn!(
                    connection_id,
                    error = %format!("{error:#}"),
                    "failed to send empty turn/work/page response"
                );
            }
            return;
        };

        let snapshot = match self
            .load_consistent_turn_work_page_snapshot(work_projection, anchor, limit)
            .await
        {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to load turn work page: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };

        let page_info = match turn_work_page_info(
            snapshot.rows_page.rows.as_slice(),
            snapshot.rows_page.has_more_before,
            snapshot.rows_page.has_more_after,
        ) {
            Ok(page_info) => page_info,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to encode turn work cursors: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };

        let workspace_id = snapshot.projection.workspace_id.clone();
        let source_high_watermark = snapshot.projection.source_high_watermark;
        let projection_updated_at_unix_micros = snapshot.projection.updated_at.timestamp_micros();
        let work = match self
            .turn_work_block_from_projection(snapshot.projection)
            .await
        {
            Ok(work) => work,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to materialize turn work block: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };

        let response_payload = TurnWorkPageResponse {
            workspace_id,
            thread_id: params.thread_id,
            turn_id: params.turn_id,
            projection_version: SEMANTIC_TIMELINE_PROJECTION_VERSION,
            source_high_watermark,
            projection_updated_at_unix_micros,
            work: Some(work),
            items: snapshot.items,
            page: page_info,
        };
        self.foreground_starts
            .before_turn_snapshot(&response_payload.thread_id, &response_payload.turn_id)
            .await;
        let response = match JsonRpcResponse::from_result(request_id, &response_payload) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_delivery_error(
                        None,
                        INVALID_REQUEST_CODE,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/work/page response"
            );
        }
    }

    pub(super) async fn turn_work_items_get(
        &self,
        request_context: &RequestContext,
        authorization: &AuthorizedTurn,
        request_id: RequestId,
        params: TurnWorkItemsGetParams,
    ) {
        let connection_id = request_context.connection_id();
        if authorization.thread_id() != params.thread_id.trim()
            || authorization.turn_id() != params.turn_id.trim()
        {
            self.send_error(
                connection_id,
                AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if params.thread_id.trim().is_empty()
            || params.turn_id.trim().is_empty()
            || params.work_item_ids.is_empty()
            || params
                .work_item_ids
                .iter()
                .any(|work_item_id| work_item_id.trim().is_empty())
            || params.work_item_ids.len() > TURN_WORK_ITEMS_GET_MAX_IDS
        {
            self.send_error(
                connection_id,
                timeline_public_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    format!(
                        "invalid params for `{}`: `thread_id`, `turn_id`, and 1..={TURN_WORK_ITEMS_GET_MAX_IDS} non-empty `work_item_ids` are required",
                        methods::TURN_WORK_ITEMS_GET
                    ),
                ),
            )
            .await;
            return;
        }

        let mut work_item_ids = params.work_item_ids;
        work_item_ids.sort();
        work_item_ids.dedup();

        let response_payload = match self
            .load_turn_work_items_response(
                authorization.workspace_id(),
                &params.thread_id,
                &params.turn_id,
                work_item_ids,
                &params.detail_ids,
            )
            .await
        {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_public_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to load turn work items: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        self.foreground_starts
            .before_turn_snapshot(&response_payload.thread_id, &response_payload.turn_id)
            .await;
        let response = match JsonRpcResponse::from_result(request_id, &response_payload) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    timeline_delivery_error(
                        None,
                        INVALID_REQUEST_CODE,
                        format!("failed to encode response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(
                connection_id,
                error = %format!("{error:#}"),
                "failed to send turn/work/items/get response"
            );
        }
    }

    // Authorization is established by dispatch. This read independently validates
    // authoritative scope, including when there is no Work row to validate.
    async fn load_scoped_turn_work_projection(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<TurnWorkProjectionRead> {
        let owner = self
            .crud_store
            .get_turn_work_owner(workspace_id, thread_id, turn_id)
            .await?
            .context("Turn is absent from the authorized scope")?;
        if owner == pioneer_crud::TurnWorkOwner::DetachedTask {
            let revision = self
                .crud_store
                .get_detached_turn_work_tombstone(workspace_id, thread_id, turn_id)
                .await?
                .context("detached Work absence is not confirmed by a healthy projected stream")?;
            return Ok(TurnWorkProjectionRead::DetachedAbsent { revision });
        }
        let Some(projection) = self.crud_store.get_turn_work_projection(turn_id).await? else {
            return Ok(TurnWorkProjectionRead::Absent);
        };
        anyhow::ensure!(
            projection.workspace_id == workspace_id && projection.thread_id == thread_id,
            "Work projection does not belong to the authorized scope"
        );
        Ok(TurnWorkProjectionRead::Present(projection))
    }

    async fn load_turn_work_items_response(
        &self,
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        work_item_ids: Vec<String>,
        detail_ids: &[String],
    ) -> Result<TurnWorkItemsGetResponse> {
        anyhow::ensure!(
            detail_ids.len() <= work_item_ids.len()
                && detail_ids.iter().all(|id| work_item_ids.contains(id)),
            "invalid Work detail selection"
        );
        let (revision, items, removed_work_item_ids) = match self
            .load_scoped_turn_work_projection(workspace_id, thread_id, turn_id)
            .await?
        {
            TurnWorkProjectionRead::Present(projection) => {
                let snapshot = self
                    .load_consistent_turn_work_items_snapshot(projection, work_item_ids, detail_ids)
                    .await?;
                (
                    turn_work_projection_revision(&snapshot.projection),
                    snapshot.items,
                    snapshot.removed_work_item_ids,
                )
            }
            TurnWorkProjectionRead::DetachedAbsent { revision } => {
                (revision, Vec::new(), work_item_ids)
            }
            TurnWorkProjectionRead::Absent => bail!("Turn Work projection was not found"),
        };
        Ok(TurnWorkItemsGetResponse {
            workspace_id: workspace_id.to_owned(),
            thread_id: thread_id.to_owned(),
            turn_id: turn_id.to_owned(),
            projection_version: SEMANTIC_TIMELINE_PROJECTION_VERSION,
            source_high_watermark: revision.0,
            projection_updated_at_unix_micros: revision.1,
            items,
            removed_work_item_ids,
        })
    }

    async fn load_thread_timeline_rows(
        &self,
        thread_id: &str,
        approval_scope: Option<&ThreadTimelineApprovalScope>,
        anchor: ResolvedTimelineAnchor,
        limit: u64,
    ) -> Result<ThreadTimelineRowsPage> {
        let fetch_limit = limit.saturating_add(1);
        let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);

        match anchor {
            ResolvedTimelineAnchor::Newest => {
                let mut rows = self
                    .crud_store
                    .list_thread_timeline_projection_page(
                        thread_id,
                        approval_scope,
                        ProjectionPageAnchor::End,
                        fetch_limit,
                    )
                    .await?;
                let has_more_before = rows.len() > limit_usize;
                if has_more_before {
                    rows.remove(0);
                }
                Ok(ThreadTimelineRowsPage {
                    rows,
                    has_more_before,
                    has_more_after: false,
                })
            }
            ResolvedTimelineAnchor::Oldest => {
                let mut rows = self
                    .crud_store
                    .list_thread_timeline_projection_page(
                        thread_id,
                        approval_scope,
                        ProjectionPageAnchor::Start,
                        fetch_limit,
                    )
                    .await?;
                let has_more_after = rows.len() > limit_usize;
                if has_more_after {
                    rows.truncate(limit_usize);
                }
                Ok(ThreadTimelineRowsPage {
                    rows,
                    has_more_before: false,
                    has_more_after,
                })
            }
            ResolvedTimelineAnchor::Before(sort_key) => {
                let mut rows = self
                    .crud_store
                    .list_thread_timeline_projection_page(
                        thread_id,
                        approval_scope,
                        ProjectionPageAnchor::Before(sort_key.as_str()),
                        fetch_limit,
                    )
                    .await?;
                let has_more_before = rows.len() > limit_usize;
                if has_more_before {
                    rows.remove(0);
                }
                Ok(ThreadTimelineRowsPage {
                    rows,
                    has_more_before,
                    has_more_after: true,
                })
            }
            ResolvedTimelineAnchor::After(sort_key) => {
                let mut rows = self
                    .crud_store
                    .list_thread_timeline_projection_page(
                        thread_id,
                        approval_scope,
                        ProjectionPageAnchor::After(sort_key.as_str()),
                        fetch_limit,
                    )
                    .await?;
                let has_more_after = rows.len() > limit_usize;
                if has_more_after {
                    rows.truncate(limit_usize);
                }
                Ok(ThreadTimelineRowsPage {
                    rows,
                    has_more_before: true,
                    has_more_after,
                })
            }
            ResolvedTimelineAnchor::Around(sort_key) => {
                self.load_thread_timeline_rows_around(
                    thread_id,
                    approval_scope,
                    sort_key.as_str(),
                    limit,
                )
                .await
            }
        }
    }

    async fn load_thread_timeline_rows_around(
        &self,
        thread_id: &str,
        approval_scope: Option<&ThreadTimelineApprovalScope>,
        sort_key: &str,
        limit: u64,
    ) -> Result<ThreadTimelineRowsPage> {
        let before_limit = limit / 2;
        let mut before_rows = self
            .crud_store
            .list_thread_timeline_projection_page(
                thread_id,
                approval_scope,
                ProjectionPageAnchor::Before(sort_key),
                before_limit.saturating_add(1),
            )
            .await?;
        let has_more_before =
            before_rows.len() > usize::try_from(before_limit).unwrap_or(usize::MAX);
        if has_more_before {
            before_rows.remove(0);
        }

        let anchor_row = self
            .crud_store
            .find_thread_timeline_projection_block_by_sort_key(thread_id, approval_scope, sort_key)
            .await?;
        let anchor_len = u64::from(anchor_row.is_some());
        let after_limit = limit
            .saturating_sub(u64::try_from(before_rows.len()).unwrap_or(u64::MAX))
            .saturating_sub(anchor_len);
        let mut after_rows = self
            .crud_store
            .list_thread_timeline_projection_page(
                thread_id,
                approval_scope,
                ProjectionPageAnchor::After(sort_key),
                after_limit.saturating_add(1),
            )
            .await?;
        let has_more_after = after_rows.len() > usize::try_from(after_limit).unwrap_or(usize::MAX);
        if has_more_after {
            after_rows.truncate(usize::try_from(after_limit).unwrap_or(usize::MAX));
        }

        let mut rows = before_rows;
        if let Some(anchor_row) = anchor_row {
            rows.push(anchor_row);
        }
        rows.extend(after_rows);

        Ok(ThreadTimelineRowsPage {
            rows,
            has_more_before,
            has_more_after,
        })
    }

    async fn load_consistent_turn_work_page_snapshot(
        &self,
        mut projection: turn_work_projection::Model,
        anchor: ResolvedTimelineAnchor,
        limit: u64,
    ) -> Result<TurnWorkPageSnapshot> {
        for _ in 0..TURN_WORK_SNAPSHOT_MAX_ATTEMPTS {
            let rows_page = self
                .load_turn_work_rows(projection.turn_id.as_str(), anchor.clone(), limit)
                .await?;
            let items = self
                .turn_work_items_from_rows(rows_page.rows.as_slice(), &[])
                .await?;
            let Some(current_projection) = self
                .crud_store
                .get_turn_work_projection(projection.turn_id.as_str())
                .await?
            else {
                return Err(anyhow!(
                    "turn work projection for turn `{}` disappeared while reading its page",
                    projection.turn_id
                ));
            };

            if turn_work_projection_revision(&projection)
                == turn_work_projection_revision(&current_projection)
            {
                return Ok(TurnWorkPageSnapshot {
                    projection: current_projection,
                    rows_page,
                    items,
                });
            }
            projection = current_projection;
        }

        Err(anyhow!(
            "turn work projection for turn `{}` kept changing while reading its page",
            projection.turn_id
        ))
    }

    async fn load_consistent_turn_work_items_snapshot(
        &self,
        mut projection: turn_work_projection::Model,
        work_item_ids: Vec<String>,
        detail_ids: &[String],
    ) -> Result<TurnWorkItemsSnapshot> {
        for _ in 0..TURN_WORK_SNAPSHOT_MAX_ATTEMPTS {
            let rows = self
                .crud_store
                .list_turn_work_item_projections_by_ids(
                    projection.turn_id.as_str(),
                    work_item_ids.as_slice(),
                    Some(WORK_VISIBILITY_VISIBLE),
                )
                .await?;
            let items = self
                .turn_work_items_from_rows(rows.as_slice(), detail_ids)
                .await?;
            let Some(current_projection) = self
                .crud_store
                .get_turn_work_projection(projection.turn_id.as_str())
                .await?
            else {
                return Err(anyhow!(
                    "turn work projection for turn `{}` disappeared while reading its items",
                    projection.turn_id
                ));
            };

            if turn_work_projection_revision(&projection)
                == turn_work_projection_revision(&current_projection)
            {
                let returned_ids = rows
                    .iter()
                    .map(|row| row.work_item_id.as_str())
                    .collect::<HashSet<_>>();
                let removed_work_item_ids = work_item_ids
                    .iter()
                    .filter(|work_item_id| !returned_ids.contains(work_item_id.as_str()))
                    .cloned()
                    .collect();
                return Ok(TurnWorkItemsSnapshot {
                    projection: current_projection,
                    items,
                    removed_work_item_ids,
                });
            }
            projection = current_projection;
        }

        Err(anyhow!(
            "turn work projection for turn `{}` kept changing while reading its items",
            projection.turn_id
        ))
    }

    async fn load_turn_work_rows(
        &self,
        turn_id: &str,
        anchor: ResolvedTimelineAnchor,
        limit: u64,
    ) -> Result<TurnWorkRowsPage> {
        let fetch_limit = limit.saturating_add(1);
        let limit_usize = usize::try_from(limit).unwrap_or(usize::MAX);
        let visibility = Some(WORK_VISIBILITY_VISIBLE);

        match anchor {
            ResolvedTimelineAnchor::Newest => {
                let mut rows = self
                    .crud_store
                    .list_turn_work_item_projection_page(
                        turn_id,
                        visibility,
                        ProjectionPageAnchor::End,
                        fetch_limit,
                    )
                    .await?;
                let has_more_before = rows.len() > limit_usize;
                if has_more_before {
                    rows.remove(0);
                }
                Ok(TurnWorkRowsPage {
                    rows,
                    has_more_before,
                    has_more_after: false,
                })
            }
            ResolvedTimelineAnchor::Oldest => {
                let mut rows = self
                    .crud_store
                    .list_turn_work_item_projection_page(
                        turn_id,
                        visibility,
                        ProjectionPageAnchor::Start,
                        fetch_limit,
                    )
                    .await?;
                let has_more_after = rows.len() > limit_usize;
                if has_more_after {
                    rows.truncate(limit_usize);
                }
                Ok(TurnWorkRowsPage {
                    rows,
                    has_more_before: false,
                    has_more_after,
                })
            }
            ResolvedTimelineAnchor::Before(order_key) => {
                let mut rows = self
                    .crud_store
                    .list_turn_work_item_projection_page(
                        turn_id,
                        visibility,
                        ProjectionPageAnchor::Before(order_key.as_str()),
                        fetch_limit,
                    )
                    .await?;
                let has_more_before = rows.len() > limit_usize;
                if has_more_before {
                    rows.remove(0);
                }
                Ok(TurnWorkRowsPage {
                    rows,
                    has_more_before,
                    has_more_after: true,
                })
            }
            ResolvedTimelineAnchor::After(order_key) => {
                let mut rows = self
                    .crud_store
                    .list_turn_work_item_projection_page(
                        turn_id,
                        visibility,
                        ProjectionPageAnchor::After(order_key.as_str()),
                        fetch_limit,
                    )
                    .await?;
                let has_more_after = rows.len() > limit_usize;
                if has_more_after {
                    rows.truncate(limit_usize);
                }
                Ok(TurnWorkRowsPage {
                    rows,
                    has_more_before: true,
                    has_more_after,
                })
            }
            ResolvedTimelineAnchor::Around(order_key) => {
                self.load_turn_work_rows_around(turn_id, order_key.as_str(), limit)
                    .await
            }
        }
    }

    async fn load_turn_work_rows_around(
        &self,
        turn_id: &str,
        order_key: &str,
        limit: u64,
    ) -> Result<TurnWorkRowsPage> {
        let visibility = Some(WORK_VISIBILITY_VISIBLE);
        let before_limit = limit / 2;
        let mut before_rows = self
            .crud_store
            .list_turn_work_item_projection_page(
                turn_id,
                visibility,
                ProjectionPageAnchor::Before(order_key),
                before_limit.saturating_add(1),
            )
            .await?;
        let has_more_before =
            before_rows.len() > usize::try_from(before_limit).unwrap_or(usize::MAX);
        if has_more_before {
            before_rows.remove(0);
        }

        let anchor_row = self
            .crud_store
            .find_turn_work_item_projection_by_order_key(turn_id, order_key, visibility)
            .await?;
        let anchor_len = u64::from(anchor_row.is_some());
        let after_limit = limit
            .saturating_sub(u64::try_from(before_rows.len()).unwrap_or(u64::MAX))
            .saturating_sub(anchor_len);
        let mut after_rows = self
            .crud_store
            .list_turn_work_item_projection_page(
                turn_id,
                visibility,
                ProjectionPageAnchor::After(order_key),
                after_limit.saturating_add(1),
            )
            .await?;
        let has_more_after = after_rows.len() > usize::try_from(after_limit).unwrap_or(usize::MAX);
        if has_more_after {
            after_rows.truncate(usize::try_from(after_limit).unwrap_or(usize::MAX));
        }

        let mut rows = before_rows;
        if let Some(anchor_row) = anchor_row {
            rows.push(anchor_row);
        }
        rows.extend(after_rows);

        Ok(TurnWorkRowsPage {
            rows,
            has_more_before,
            has_more_after,
        })
    }

    fn thread_timeline_page_info(
        &self,
        rows: &[thread_timeline_block::Model],
        has_more_before: bool,
        has_more_after: bool,
    ) -> Result<TimelinePageInfo> {
        let before_cursor = rows
            .first()
            .map(|row| {
                encode_thread_timeline_cursor(
                    SEMANTIC_TIMELINE_PROJECTION_VERSION,
                    row.thread_id.as_str(),
                    row.block_id.as_str(),
                    row.sort_key.as_str(),
                )
            })
            .transpose()
            .map_err(|error| anyhow!(error))?;
        let after_cursor = rows
            .last()
            .map(|row| {
                encode_thread_timeline_cursor(
                    SEMANTIC_TIMELINE_PROJECTION_VERSION,
                    row.thread_id.as_str(),
                    row.block_id.as_str(),
                    row.sort_key.as_str(),
                )
            })
            .transpose()
            .map_err(|error| anyhow!(error))?;

        Ok(TimelinePageInfo {
            before_cursor,
            after_cursor,
            has_more_before,
            has_more_after,
        })
    }

    async fn thread_timeline_blocks_from_rows(
        &self,
        rows: Vec<thread_timeline_block::Model>,
        approval_scope: Option<&ThreadTimelineApprovalScope>,
    ) -> Result<Vec<TimelineBlock>> {
        let action_targets = rows
            .iter()
            .filter_map(|row| match row.block_kind.as_str() {
                BLOCK_KIND_USER_MESSAGE | BLOCK_KIND_RUNNING => {
                    row.turn_id.clone().map(|turn_id| (turn_id, None))
                }
                BLOCK_KIND_ASSISTANT_MESSAGE => row
                    .turn_id
                    .clone()
                    .zip(row.source_key.clone())
                    .map(|(turn_id, item_id)| (turn_id, Some(item_id))),
                _ => None,
            })
            .collect::<Vec<_>>();
        // Fixed fan-out per page, independent of the number of rows.
        let db = self.crud_store.database_connection();
        let (user_messages, action_timeline, assistant_messages, (projections, edges)) = tokio::try_join!(
            parallel_branch(async {
                let _s = opening_segment(OpeningTiming::Users);
                self.user_message_timeline_batch(&rows).await
            }),
            parallel_branch(async {
                let _s = opening_segment(OpeningTiming::Actions);
                pioneer_crud::load_agent_action_timeline_projections_for_targets(
                    &db,
                    &action_targets,
                )
                .await
            }),
            parallel_branch(async {
                let _s = opening_segment(OpeningTiming::Assistants);
                self.assistant_message_timeline_batch(&rows).await
            }),
            parallel_branch(async {
                let _s = opening_segment(OpeningTiming::WorkSummary);
                let mut ids = HashSet::new();
                for row in rows.iter().filter(|r| r.block_kind == BLOCK_KIND_TURN_WORK) {
                    if row.workspace_id != rows[0].workspace_id
                        || row.thread_id != rows[0].thread_id
                    {
                        bail!("cross-thread work projection")
                    }
                    ids.insert(row.turn_id.clone().context("missing Work turn")?);
                }
                let projections = if ids.is_empty() {
                    Vec::new()
                } else {
                    self.crud_store
                        .timeline_work_projections(
                            &rows[0].workspace_id,
                            &rows[0].thread_id,
                            &ids.into_iter().collect::<Vec<_>>(),
                        )
                        .await?
                };
                let edges = self.work_boundaries(&projections).await?;
                Ok::<_, anyhow::Error>((projections, edges))
            })
        )?;
        let bindings = projections
            .iter()
            .filter_map(|p| {
                assistant_messages
                    .response_executions
                    .get(&p.turn_id)
                    .map(|id| (p.turn_id.clone(), id.clone()))
            })
            .collect::<Vec<_>>();
        let mut graphs = {
            let _s = opening_segment(OpeningTiming::WorkGraph);
            self.crud_store.timeline_response_graphs(&bindings).await?
        };
        let mut work = HashMap::new();
        for projection in projections {
            let turn = projection.turn_id.clone();
            let author = assistant_messages.authors.get(&turn).cloned();
            let summary = Self::assemble_work(projection, author, &edges, graphs.remove(&turn));
            work.insert(turn, summary);
        }
        let mut blocks = Vec::with_capacity(rows.len());
        for row in rows {
            let target_key = match row.block_kind.as_str() {
                BLOCK_KIND_USER_MESSAGE => {
                    row.turn_id.as_ref().map(|turn_id| (turn_id.clone(), None))
                }
                BLOCK_KIND_ASSISTANT_MESSAGE => row.turn_id.as_ref().and_then(|turn_id| {
                    row.source_key
                        .as_ref()
                        .map(|item_id| (turn_id.clone(), Some(item_id.clone())))
                }),
                BLOCK_KIND_RUNNING => row.turn_id.as_ref().map(|turn_id| (turn_id.clone(), None)),
                _ => None,
            };
            let action_projection = target_key
                .as_ref()
                .and_then(|target_key| action_timeline.get(target_key));
            if let Some(block) = self
                .thread_timeline_block_from_row(
                    row,
                    approval_scope,
                    &user_messages,
                    &assistant_messages,
                    &mut work,
                    action_projection,
                )
                .await?
            {
                blocks.push(block);
            }
        }
        Ok(blocks)
    }

    async fn user_message_timeline_batch(
        &self,
        rows: &[thread_timeline_block::Model],
    ) -> Result<UserMessageTimelineBatch> {
        let mut page_turn_ids = Vec::new();
        let mut seen_turn_ids = HashSet::new();
        for row in rows
            .iter()
            .filter(|row| row.block_kind == BLOCK_KIND_USER_MESSAGE)
        {
            let turn_id = row
                .turn_id
                .as_deref()
                .or(row.source_key.as_deref())
                .context("user message timeline block is missing turn_id")?;
            if seen_turn_ids.insert(turn_id.to_owned()) {
                page_turn_ids.push(turn_id.to_owned());
            }
        }
        if page_turn_ids.is_empty() {
            return Ok(UserMessageTimelineBatch::default());
        }

        let first_row = rows
            .first()
            .context("timeline user-message batch has no source row")?;
        let thread_id = first_row.thread_id.as_str();
        let workspace_id = first_row.workspace_id.as_str();
        let mut turns = self
            .crud_store
            .get_turns_by_thread_and_ids(thread_id, page_turn_ids.as_slice())
            .await?;
        let reply_turn_ids = page_turn_ids
            .iter()
            .filter_map(|turn_id| turns.get(turn_id))
            .filter_map(|turn| turn.reply_to_turn_id.as_ref())
            .filter(|turn_id| !turns.contains_key(turn_id.as_str()))
            .cloned()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        turns.extend(
            self.crud_store
                .get_turns_by_thread_and_ids(thread_id, reply_turn_ids.as_slice())
                .await?,
        );

        for turn_id in &page_turn_ids {
            if !turns.contains_key(turn_id.as_str()) {
                anyhow::bail!("user message timeline block references a missing Turn `{turn_id}`");
            }
        }

        let input_turn_ids = turns
            .values()
            .filter(|turn| !turn.message_deleted)
            .map(|turn| turn.id.clone())
            .collect::<Vec<_>>();
        let (inputs, item_attachments) = tokio::try_join!(
            self.crud_store.get_turn_inputs_for_turns(&input_turn_ids),
            self.crud_store
                .list_turn_items_by_type_for_turns(&page_turn_ids, "user_message")
        )?;
        let requested_artifacts = inputs
            .values()
            .flatten()
            .filter_map(|input| match input {
                UserInput::Artifact {
                    artifact_id,
                    version_id: Some(version_id),
                } => Some((artifact_id.clone(), version_id.clone())),
                _ => None,
            })
            .collect::<Vec<_>>();
        let exact_artifact_refs = self
            .crud_store
            .list_exact_artifact_refs(workspace_id, requested_artifacts.as_slice())
            .await?;

        let mut attachments = HashMap::new();
        for turn_id in &page_turn_ids {
            let Some(turn) = turns.get(turn_id.as_str()) else {
                continue;
            };
            if turn.message_deleted {
                attachments.insert(turn_id.clone(), Vec::new());
                continue;
            }
            let mut resolved = Vec::new();
            if let Some(items) = item_attachments.get(turn_id.as_str()) {
                for item in items {
                    if let TurnItem::UserMessage {
                        attachments: item_attachments,
                        ..
                    } = item
                    {
                        resolved.extend(item_attachments.iter().cloned());
                    }
                }
            }
            if let Some(inputs) = inputs.get(turn_id.as_str()) {
                let exact = inputs
                    .iter()
                    .filter_map(|input| match input {
                        UserInput::Artifact {
                            artifact_id,
                            version_id: Some(version_id),
                        } => exact_artifact_refs
                            .get(&(artifact_id.clone(), version_id.clone()))
                            .cloned()
                            .map(|artifact| UserMessageAttachment::Artifact { artifact }),
                        _ => None,
                    })
                    .collect();
                resolved = merge_user_message_attachments(resolved, exact);
            }
            attachments.insert(turn_id.clone(), resolved);
        }

        Ok(UserMessageTimelineBatch {
            turns,
            inputs,
            attachments,
        })
    }

    async fn assistant_message_timeline_batch(
        &self,
        rows: &[thread_timeline_block::Model],
    ) -> Result<AssistantMessageTimelineBatch> {
        let item_targets = rows
            .iter()
            .filter(|row| row.block_kind == BLOCK_KIND_ASSISTANT_MESSAGE)
            .map(|row| {
                Ok::<_, anyhow::Error>((
                    row.turn_id
                        .clone()
                        .context("assistant message timeline block is missing turn_id")?,
                    row.source_key
                        .clone()
                        .context("assistant message timeline block is missing source_key")?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        let turn_ids = rows
            .iter()
            .filter(|row| {
                matches!(
                    row.block_kind.as_str(),
                    BLOCK_KIND_ASSISTANT_MESSAGE
                        | BLOCK_KIND_RUNNING
                        | BLOCK_KIND_TURN_WORK
                        | BLOCK_KIND_DETACHED_TASK_RUN
                        | BLOCK_KIND_APPROVAL
                        | BLOCK_KIND_SYSTEM
                )
            })
            .filter_map(|row| row.turn_id.clone())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let report_turn_ids = rows
            .iter()
            .filter_map(workflow_report_turn_hint)
            .collect::<HashSet<_>>();
        if turn_ids.is_empty() {
            let mut batch = AssistantMessageTimelineBatch::default();
            if !report_turn_ids.is_empty() {
                let ids = report_turn_ids.into_iter().collect::<Vec<_>>();
                batch.authors = self.timeline_row_authors(&HashMap::new(), &ids).await?.0;
            }
            return Ok(batch);
        }
        let thread_id = rows
            .first()
            .context("assistant message timeline batch has no source row")?
            .thread_id
            .as_str();
        let turns = self
            .crud_store
            .get_turns_by_thread_and_ids(thread_id, turn_ids.as_slice())
            .await?;
        for turn_id in &turn_ids {
            if !turns.contains_key(turn_id.as_str()) {
                bail!("assistant message timeline block references missing Turn `{turn_id}`");
            }
        }

        let turn_items = self
            .crud_store
            .get_timeline_assistant_items(&rows[0].workspace_id, thread_id, &item_targets)
            .await?;
        let mut items = HashMap::new();
        let mut statuses = HashMap::new();
        let mut html_targets = Vec::new();
        for (turn_id, item_id) in &item_targets {
            let (item, status, is_final) = turn_items
                .get(&(turn_id.clone(), item_id.clone()))
                .with_context(|| {
                    format!("assistant message item `{item_id}` for turn `{turn_id}` was not found")
                })?;
            if *is_final
                || pioneer_protocol::task_delivery_id_from_result_item_id(item_id).is_some()
            {
                html_targets.push((
                    turn_id.clone(),
                    item_id.clone(),
                    matches!(
                        item,
                        pioneer_protocol::TurnItem::AgentMessage {
                            phase: pioneer_protocol::AgentMessagePhase::FinalAnswer,
                            ..
                        }
                    ),
                ));
            }
            statuses.insert(
                (turn_id.clone(), item_id.clone()),
                parse_turn_work_item_status(status.as_deref().unwrap_or("running")),
            );
            items.insert((turn_id.clone(), item_id.clone()), item.clone());
        }

        let mut author_ids = turn_ids;
        author_ids.extend(
            report_turn_ids
                .into_iter()
                .filter(|id| !turns.contains_key(id)),
        );
        let (outputs, html, (authors, response_executions)) = tokio::try_join!(
            parallel_branch(self.timeline_assistant_outputs(
                &rows[0].workspace_id,
                thread_id,
                &html_targets
            )),
            parallel_branch(self.html_publications_for_agent_responses(
                &rows[0].workspace_id,
                thread_id,
                &html_targets
            )),
            parallel_branch(self.timeline_row_authors(&turns, &author_ids))
        )?;
        Ok(AssistantMessageTimelineBatch {
            response_executions,
            outputs,
            statuses,
            items,
            authors,
            html,
        })
    }

    async fn timeline_row_authors(
        &self,
        turns: &HashMap<String, Turn>,
        turn_ids: &[String],
    ) -> Result<(
        HashMap<String, pioneer_protocol::TurnAuthorSnapshot>,
        HashMap<String, String>,
    )> {
        let _s = opening_segment(OpeningTiming::Authors);
        let database = self.crud_store.database_connection();
        let (responses, executions, runtime_kinds_by_turn) = tokio::try_join!(
            pioneer_crud::load_agent_turn_responses_for_turns(&database, turn_ids),
            pioneer_crud::load_turn_executions_for_turns(&database, turn_ids),
            pioneer_crud::load_cli_runtime_kinds_for_turns(&database, turn_ids)
        )?;
        let responses_by_turn = responses
            .iter()
            .map(|response| (response.turn_id.as_str(), response))
            .collect::<HashMap<_, _>>();
        let executions_by_turn = executions
            .into_iter()
            .map(|execution| (execution.turn_id.clone(), execution))
            .collect::<HashMap<_, _>>();
        let direct_authors_by_turn = turn_ids
            .iter()
            .filter_map(|turn_id| {
                turns
                    .get(turn_id.as_str())
                    .filter(|turn| turn.turn_kind == pioneer_protocol::TurnKind::TaskRun)
                    .and_then(exact_agent_turn_input_author)
                    .map(|author| (turn_id.clone(), author))
            })
            .collect::<HashMap<_, _>>();
        let direct_execution_ids_by_turn = direct_authors_by_turn
            .iter()
            .filter_map(|(turn_id, author)| {
                let pioneer_protocol::PersistedActorRef::AgentExecution(execution_id) =
                    &author.actor
                else {
                    return None;
                };
                Some((turn_id.as_str(), execution_id.as_str()))
            })
            .collect::<HashMap<_, _>>();
        let execution_ids = responses
            .iter()
            .map(|response| response.execution_id.clone())
            .chain(
                direct_execution_ids_by_turn
                    .values()
                    .map(|execution_id| (*execution_id).to_owned()),
            )
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let projected_by_execution = pioneer_crud::load_current_agent_authors_for_executions(
            &database,
            execution_ids.as_slice(),
        )
        .await?;
        let mut authors = HashMap::new();
        let mut cli_authors_by_source: HashMap<
            (String, String),
            Option<pioneer_protocol::TurnAuthorSnapshot>,
        > = HashMap::new();
        for turn_id in turn_ids {
            let author = if let Some(response) = responses_by_turn.get(turn_id.as_str()) {
                projected_by_execution
                    .get(response.execution_id.as_str())
                    .filter(|projected| {
                        projected.presentation_snapshot_id == response.presentation_snapshot_id
                    })
                    .map(|projected| projected.author.clone())
            } else if let Some(execution_id) = direct_execution_ids_by_turn.get(turn_id.as_str()) {
                projected_by_execution
                    .get(*execution_id)
                    .map(|projected| projected.author.clone())
                    .or_else(|| direct_authors_by_turn.get(turn_id.as_str()).cloned())
            } else if let Some(execution) = executions_by_turn.get(turn_id)
                && execution.executor_kind == pioneer_crud::TurnExecutorKind::CliRuntime
                && let Some(runtime_id) = execution.executor_key.as_deref()
            {
                let source_key = (execution.workspace_id.clone(), runtime_id.to_owned());
                if let Some(author) = cli_authors_by_source.get(&source_key) {
                    author.clone()
                } else {
                    let author = if let Some(identity) =
                        pioneer_crud::load_agent_identity_by_source(
                            &database,
                            execution.workspace_id.as_str(),
                            pioneer_crud::SOURCE_CLI_RUNTIME_INSTANCE,
                            runtime_id,
                        )
                        .await?
                    {
                        pioneer_crud::load_current_agent_presentation_snapshot(
                            &database,
                            identity.id.as_str(),
                            identity.source_revision,
                            identity.source_fingerprint.as_str(),
                        )
                        .await?
                        .map(|presentation| {
                            pioneer_protocol::TurnAuthorSnapshot {
                                // Foreground CLI turns have a real runtime executor but no
                                // AgentExecution. Keep that distinction explicit instead of
                                // attaching the response to a completed Task execution.
                                actor: pioneer_protocol::PersistedActorRef::System,
                                display_name: presentation.display_name,
                                nickname: presentation.nickname,
                                avatar_revision: presentation.avatar_revision,
                                cli_runtime_kind: None,
                                agent: None,
                            }
                        })
                    } else {
                        None
                    };
                    cli_authors_by_source.insert(source_key, author.clone());
                    author
                }
            } else {
                None
            };
            if let Some(mut author) = author {
                author.cli_runtime_kind = author
                    .cli_runtime_kind
                    .or_else(|| runtime_kinds_by_turn.get(turn_id).copied());
                authors.insert(turn_id.clone(), author);
            }
        }
        // Remote presentation never participates in execution/authority resolution.
        let missing = turn_ids
            .iter()
            .filter(|id| !authors.contains_key(*id))
            .cloned()
            .collect::<Vec<_>>();
        authors.extend(self.crud_store.linked_turn_authors(&missing).await?);
        Ok((
            authors,
            responses
                .into_iter()
                .map(|r| (r.turn_id, r.execution_id))
                .collect(),
        ))
    }

    async fn descendant_pending_request_blocks(
        &self,
        workspace_id: &str,
        thread_id: &str,
        approval_scope: Option<&ThreadTimelineApprovalScope>,
    ) -> Result<Vec<TimelineBlock>> {
        if approval_scope.is_some_and(|scope| !scope.can_observe_agent_requests) {
            return Ok(Vec::new());
        }
        let requests = self
            .crud_store
            .list_open_cli_runtime_pending_requests_for_descendant_threads(workspace_id, thread_id)
            .await?;
        let mut blocks = Vec::new();
        for request in requests {
            if cli_runtime_pending_request_visible_to_scope(&request, approval_scope) {
                let author = match request.turn_id.as_deref() {
                    Some(turn_id) => {
                        self.timeline_agent_author_for_turn(request.thread_id.as_str(), turn_id)
                            .await?
                    }
                    None => None,
                };
                if let Some(block) = pending_request_proxy_block(request, author)? {
                    blocks.push(block);
                }
            }
        }
        blocks.sort_by(|left, right| {
            left.sort_key
                .cmp(&right.sort_key)
                .then_with(|| left.block_id.cmp(&right.block_id))
        });
        Ok(blocks)
    }

    async fn thread_timeline_block_from_row(
        &self,
        row: thread_timeline_block::Model,
        approval_scope: Option<&ThreadTimelineApprovalScope>,
        user_messages: &UserMessageTimelineBatch,
        assistant_messages: &AssistantMessageTimelineBatch,
        work: &mut HashMap<String, TurnWorkBlock>,
        action_projection: Option<&pioneer_crud::AgentActionTimelineProjection>,
    ) -> Result<Option<TimelineBlock>> {
        let _row_timer = match row.block_kind.as_str() {
            BLOCK_KIND_TURN_WORK => Some(opening_segment(OpeningTiming::WorkSummary)),
            BLOCK_KIND_DETACHED_TASK_RUN => Some(opening_segment(OpeningTiming::TaskRow)),
            BLOCK_KIND_APPROVAL => Some(opening_segment(OpeningTiming::Approvals)),
            _ => None,
        };
        let kind = match row.block_kind.as_str() {
            BLOCK_KIND_USER_MESSAGE => user_message_timeline_block_kind(
                &row,
                user_messages,
                action_projection.and_then(|projection| projection.route.clone()),
            )?,
            BLOCK_KIND_TURN_WORK => {
                let id = row.turn_id.as_deref().context("missing Work turn")?;
                TimelineBlockKind::TurnWork {
                    work: work.remove(id).context("missing Work projection")?,
                }
            }
            BLOCK_KIND_DETACHED_TASK_RUN => {
                let author = row
                    .turn_id
                    .as_deref()
                    .and_then(|turn_id| assistant_messages.authors.get(turn_id))
                    .cloned();
                self.detached_task_run_timeline_block_kind(&row, author)
                    .await?
            }
            BLOCK_KIND_ASSISTANT_MESSAGE => self.assistant_message_timeline_block_kind(
                &row,
                assistant_messages,
                action_projection,
            )?,
            BLOCK_KIND_RUNNING => TimelineBlockKind::TurnState {
                state: TurnWorkState::Running,
                message: None,
                author: row
                    .turn_id
                    .as_deref()
                    .and_then(|turn_id| assistant_messages.authors.get(turn_id))
                    .cloned(),
                route: action_projection.and_then(|projection| projection.route.clone()),
            },
            BLOCK_KIND_APPROVAL => {
                let Some(kind) = self
                    .approval_timeline_block_kind(&row, approval_scope, &assistant_messages.authors)
                    .await?
                else {
                    return Ok(None);
                };
                kind
            }
            BLOCK_KIND_SYSTEM => {
                let author = row
                    .turn_id
                    .as_deref()
                    .and_then(|turn_id| assistant_messages.authors.get(turn_id))
                    .cloned();
                terminal_turn_state_timeline_block_kind(&row, author)?
            }
            other => {
                return Err(anyhow!(
                    "unsupported thread timeline block kind `{other}` for block `{}`",
                    row.block_id
                ));
            }
        };

        Ok(Some(TimelineBlock {
            workspace_id: row.workspace_id,
            thread_id: row.thread_id,
            block_id: row.block_id,
            turn_id: row.turn_id,
            sort_key: row.sort_key,
            started_at_unix_ms: row.started_at.map(|value| value.timestamp_millis()),
            updated_at_unix_ms: Some(row.updated_at.timestamp_millis()),
            kind,
        }))
    }

    async fn approval_timeline_block_kind(
        &self,
        row: &thread_timeline_block::Model,
        approval_scope: Option<&ThreadTimelineApprovalScope>,
        authors: &HashMap<String, pioneer_protocol::TurnAuthorSnapshot>,
    ) -> Result<Option<TimelineBlockKind>> {
        let request_id = row
            .source_key
            .as_deref()
            .context("approval timeline block is missing source request id")?;
        let record = self
            .crud_store
            .get_cli_runtime_pending_request(request_id)
            .await
            .with_context(|| {
                format!("failed to load CLI runtime pending request `{request_id}`")
            })?;
        let Some(record) = record else {
            if approval_scope.is_some_and(|scope| !scope.can_observe_agent_requests) {
                return Ok(None);
            }
            return Ok(Some(TimelineBlockKind::PendingRequest {
                runtime_id: String::new(),
                request_id: request_id.to_owned(),
                status: CLIRuntimePendingRequestStatus::Expired,
                item_id: None,
                author: approval_author_turn_id(row, None)
                    .and_then(|id| authors.get(id))
                    .cloned(),
                request: CLIRuntimePendingRequest {
                    kind: CLIRuntimeRequestKind::Other,
                    title: None,
                    message: None,
                    native_request_id: None,
                    payload: None,
                },
            }));
        };
        if !cli_runtime_pending_request_visible_to_scope(&record, approval_scope) {
            return Ok(None);
        }
        let author = match approval_author_turn_id(row, Some(&record)) {
            Some(turn_id) if row.turn_id.is_none() && !authors.contains_key(turn_id) => {
                // Older projections may lack the hint. Task turns can also
                // carry the agent presentation directly on the child turn.
                self.timeline_agent_author_for_turn(&record.thread_id, turn_id)
                    .await?
            }
            Some(turn_id) => authors.get(turn_id).cloned(),
            None => None,
        };
        let mut request =
            serde_json::from_str::<CLIRuntimePendingRequest>(record.payload_json.as_str())
                .with_context(|| {
                    format!(
                        "failed to decode CLI runtime pending request `{}` payload",
                        record.request_id
                    )
                })?;

        if record.is_workflow_message() && record.status.is_terminal() {
            let data = request
                .payload
                .as_mut()
                .context("missing workflow message")?;
            data["closed"] = true.into();
            data["answered"] =
                (record.status == pioneer_crud::CliRuntimePendingRequestStatus::Answered).into();
            data["questions"][0]["actions"] = serde_json::Value::Null;
        }
        if row.source_kind.as_deref() == Some("workflow_answer") {
            anyhow::ensure!(
                record.is_workflow_message()
                    && record.status == pioneer_crud::CliRuntimePendingRequestStatus::Answered,
                "invalid workflow answer"
            );
            let pioneer_protocol::CLIRuntimeRequestResolution::Answered {
                response: Some(answer),
            } = serde_json::from_str(
                record
                    .response_json
                    .as_deref()
                    .context("missing workflow answer")?,
            )?
            else {
                anyhow::bail!("missing workflow answer")
            };
            let payload = request
                .payload
                .as_mut()
                .context("missing workflow message")?;
            // Only a bounded citation travels with the answer, not the report.
            payload["markdown"] = serde_json::to_value(markdown::parse_markdown_document(
                answer["text"].as_str().unwrap_or_default(),
            ))?;
            let question = &mut payload["questions"][0];
            let preview = question["question"]
                .as_str()
                .unwrap_or_default()
                .chars()
                .take(120)
                .collect::<String>();
            question["question"] = preview.into();
            question["description"] = serde_json::Value::Null;
            question["actions"] = serde_json::Value::Null;
            question["answer"] = answer;
        }
        Ok(Some(TimelineBlockKind::PendingRequest {
            runtime_id: record.runtime_id,
            request_id: record.request_id,
            status: parse_cli_runtime_pending_request_status(record.status.as_str()),
            item_id: record.native_item_id,
            author,
            request,
        }))
    }

    fn assistant_message_timeline_block_kind(
        &self,
        row: &thread_timeline_block::Model,
        batch: &AssistantMessageTimelineBatch,
        action_projection: Option<&pioneer_crud::AgentActionTimelineProjection>,
    ) -> Result<TimelineBlockKind> {
        let turn_id = row
            .turn_id
            .as_deref()
            .context("assistant message timeline block is missing turn_id")?;
        let item_id = row
            .source_key
            .as_deref()
            .context("assistant message timeline block is missing source_key")?;
        let item = batch
            .items
            .get(&(turn_id.to_owned(), item_id.to_owned()))
            .with_context(|| {
                format!("assistant message item `{item_id}` for turn `{turn_id}` was not batched")
            })?
            .clone();
        let author = batch.authors.get(turn_id).cloned();

        let TurnItem::AgentMessage {
            id, text, markdown, ..
        } = item
        else {
            return Err(anyhow!(
                "timeline block `{}` points to non-agent item `{item_id}`",
                row.block_id
            ));
        };
        let markdown = markdown.or_else(|| Some(markdown::parse_markdown_document(text.as_str())));

        Ok(TimelineBlockKind::AssistantMessage {
            outputs: batch
                .outputs
                .get(&(turn_id.to_owned(), item_id.to_owned()))
                .cloned()
                .unwrap_or_default(),
            html_publications: batch
                .html
                .get(&(turn_id.to_owned(), item_id.to_owned()))
                .cloned()
                .unwrap_or_default(),
            item_id: id,
            text,
            status: *batch
                .statuses
                .get(&(turn_id.to_owned(), item_id.to_owned()))
                .context("assistant message status was not batched")?,
            markdown,
            author,
            route: action_projection.and_then(|projection| projection.route.clone()),
        })
    }

    async fn enrich_codex_retry_notices(
        &self,
        request_context: &RequestContext,
        blocks: &mut [TimelineBlock],
    ) -> Result<()> {
        use crate::authorization::{AuthorizationResolver, AuthorizationService, ResourceAction};
        let _s = opening_segment(OpeningTiming::RetryNotices);
        let source_turns = blocks
            .iter()
            .filter_map(|block| match &block.kind {
                TimelineBlockKind::DetachedTaskRun { task, .. } => task.child_turn_id.clone(),
                _ => None,
            })
            .collect::<Vec<_>>();
        let reads = self
            .crud_store
            .codex_retry_notice_reads(&source_turns)
            .await?;
        if reads.is_empty() {
            return Ok(());
        }
        let principal = request_context.principal();
        let action = ResourceAction::ThreadRead;
        let gate = AuthorizationService::new().authorize_action(
            principal.kind,
            principal.role_key.as_ref(),
            action,
        );
        let resolver = AuthorizationResolver::new((*self.crud_store).clone());
        let requested = blocks
            .iter()
            .filter_map(|block| match &block.kind {
                TimelineBlockKind::DetachedTaskRun { task, .. }
                    if task
                        .child_turn_id
                        .as_ref()
                        .is_some_and(|id| reads.contains_key(id)) =>
                {
                    task.child_thread_id
                        .as_ref()
                        .map(|child| (block.workspace_id.clone(), child.clone()))
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        let authorized = resolver
            .authorize_internal_thread_page(principal, &gate, action, &requested)
            .await?;
        let mut indices = Vec::new();
        let mut targets = Vec::new();
        for (index, block) in blocks.iter().enumerate() {
            let TimelineBlockKind::DetachedTaskRun { task, .. } = &block.kind else {
                continue;
            };
            let (Some(child), Some(child_turn), Some(turn_id)) =
                (&task.child_thread_id, &task.child_turn_id, &block.turn_id)
            else {
                continue;
            };
            if reads.contains_key(child_turn)
                && authorized.contains(&(block.workspace_id.clone(), child.clone()))
            {
                indices.push(index);
                targets.push(pioneer_crud::CodexRetryNoticeTarget {
                    workspace_id: block.workspace_id.clone(),
                    thread_id: block.thread_id.clone(),
                    turn_id: turn_id.clone(),
                    task: task.clone(),
                });
            }
        }
        let notices = self
            .crud_store
            .codex_retry_notices_for_tasks(&targets, &reads)
            .await?;
        anyhow::ensure!(
            notices.len() == indices.len(),
            "retry notice batch lost a page target"
        );
        for (index, notices) in indices.into_iter().zip(notices) {
            if let TimelineBlockKind::DetachedTaskRun {
                codex_retry_notices,
                ..
            } = &mut blocks[index].kind
            {
                *codex_retry_notices = notices;
            }
        }
        Ok(())
    }

    async fn detached_task_run_timeline_block_kind(
        &self,
        row: &thread_timeline_block::Model,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
    ) -> Result<TimelineBlockKind> {
        let turn_id = row
            .turn_id
            .as_deref()
            .context("detached task run timeline block is missing turn_id")?;
        let item_id = row
            .source_key
            .as_deref()
            .context("detached task run timeline block is missing source_key")?;
        let Some(item) = self.crud_store.get_turn_item(turn_id, item_id).await? else {
            return Err(anyhow!(
                "detached task run item `{item_id}` for turn `{turn_id}` was not found"
            ));
        };
        let TurnItem::Task { item: task } = item else {
            return Err(anyhow!(
                "timeline block `{}` points to non-task item `{item_id}`",
                row.block_id
            ));
        };
        let author = if task.linked.is_some() {
            task.execution_author.clone()
        } else {
            author
        };
        Ok(TimelineBlockKind::DetachedTaskRun {
            task,
            author,
            codex_retry_notices: Vec::new(),
        })
    }

    async fn turn_work_items_from_rows(
        &self,
        rows: &[turn_work_item_projection::Model],
        detail_ids: &[String],
    ) -> Result<Vec<TurnWorkItem>> {
        let Some(first) = rows.first() else {
            return Ok(Vec::new());
        };
        let mut ids = Vec::new();
        let mut headers = Vec::with_capacity(rows.len());
        for row in rows {
            anyhow::ensure!(
                row.workspace_id == first.workspace_id
                    && row.thread_id == first.thread_id
                    && row.turn_id == first.turn_id,
                "cross-turn Work item"
            );
            let kind = serde_json::from_value::<pioneer_protocol::TurnItemType>(
                serde_json::Value::String(row.item_type.clone()),
            )?;
            if kind.has_work_detail() && !detail_ids.contains(&row.work_item_id) {
                headers.push(Some(TurnItem::work_header(
                    kind,
                    &row.item_id,
                    parse_turn_work_item_status(&row.status),
                    &row.metadata_json["workHeader"],
                )?));
            } else {
                ids.push(row.item_id.clone());
                headers.push(None);
            }
        }
        let mut bodies = if ids.is_empty() {
            HashMap::new()
        } else {
            self.crud_store
                .get_turn_items_by_ids(&first.turn_id, &ids)
                .await?
        };
        rows.iter()
            .zip(headers)
            .map(|(row, header)| {
                let deferred = header.is_some();
                let item = if let Some(header) = header {
                    header
                } else {
                    let mut item = bodies
                        .remove(&row.item_id)
                        .context("missing Work item body")?;
                    Self::normalize_item_markdown(&mut item);
                    item
                };
                let mut result = Self::turn_work_item_from_row(row, item)?;
                if let Some(meta) = result
                    .metadata
                    .as_mut()
                    .and_then(serde_json::Value::as_object_mut)
                {
                    meta.remove("workHeader");
                }
                if deferred {
                    result.set_detail_state("collapsed");
                } else if result.item_type.has_work_detail() {
                    result.set_detail_state("open");
                }
                Ok(result)
            })
            .collect()
    }

    fn turn_work_item_from_row(
        row: &turn_work_item_projection::Model,
        mut item: TurnItem,
    ) -> Result<TurnWorkItem> {
        pioneer_protocol::compact_html_timeline_item(&mut item);
        Ok(TurnWorkItem {
            work_item_id: row.work_item_id.clone(),
            item_id: row.item_id.clone(),
            turn_id: row.turn_id.clone(),
            order_key: row.order_key.clone(),
            source_sequence: row.source_sequence,
            source_updated_at_unix_micros: row.updated_at.timestamp_micros(),
            item_type: item.item_type(),
            status: item
                .system_event_lifecycle_status()
                .unwrap_or_else(|| parse_turn_work_item_status(row.status.as_str())),
            started_at_unix_ms: row.started_at.map(|value| value.timestamp_millis()),
            completed_at_unix_ms: row.completed_at.map(|value| value.timestamp_millis()),
            item,
            metadata: optional_metadata(row.metadata_json.clone()),
        })
    }

    pub(super) async fn turn_work_block_from_projection(
        &self,
        projection: turn_work_projection::Model,
    ) -> Result<TurnWorkBlock> {
        let (author, edges, agent_work_graph) = tokio::try_join!(
            parallel_branch(
                self.timeline_agent_author_for_turn(&projection.thread_id, &projection.turn_id)
            ),
            parallel_branch(self.work_boundaries(std::slice::from_ref(&projection))),
            parallel_branch(async {
                let _s = opening_segment(OpeningTiming::WorkGraph);
                self.crud_store
                    .get_agent_work_graph_projection_for_turn(&projection.turn_id)
                    .await
            })
        )?;
        Ok(Self::assemble_work(
            projection,
            author,
            &edges,
            agent_work_graph,
        ))
    }

    async fn work_boundaries(
        &self,
        projections: &[turn_work_projection::Model],
    ) -> Result<HashMap<(String, String), pioneer_protocol::TimelineCursor>> {
        let mut edges = HashMap::new();
        let Some(first) = projections.first() else {
            return Ok(edges);
        };
        for (turn, id, key) in self
            .crud_store
            .timeline_work_boundaries(projections)
            .await?
        {
            let cursor = encode_turn_work_cursor(
                SEMANTIC_TIMELINE_PROJECTION_VERSION,
                &first.thread_id,
                &turn,
                &id,
                &key,
            )
            .map_err(|e| anyhow!(e))?;
            edges.insert((turn, id), cursor);
        }
        Ok(edges)
    }

    fn assemble_work(
        projection: turn_work_projection::Model,
        author: Option<pioneer_protocol::TurnAuthorSnapshot>,
        edges: &HashMap<(String, String), pioneer_protocol::TimelineCursor>,
        agent_work_graph: Option<pioneer_protocol::AgentWorkGraphProjection>,
    ) -> TurnWorkBlock {
        let cursor = |id: &String| {
            edges
                .get(&(projection.turn_id.clone(), id.clone()))
                .cloned()
        };
        let first_cursor = projection.first_work_item_id.as_ref().and_then(cursor);
        let last_cursor = projection.last_work_item_id.as_ref().and_then(cursor);
        let visible_work_count = projection.visible_work_count.max(0) as u64;
        TurnWorkBlock {
            html_publications: Vec::new(),
            turn_id: projection.turn_id,
            presentation: parse_turn_work_presentation(projection.presentation.as_str()),
            state: parse_turn_work_state(projection.state.as_str()),
            agent_work_graph,
            author,
            started_at_unix_ms: projection.started_at.map(|value| value.timestamp_millis()),
            completed_at_unix_ms: projection
                .completed_at
                .map(|value| value.timestamp_millis()),
            elapsed_ms: projection
                .elapsed_ms
                .and_then(|value| u64::try_from(value).ok()),
            work_count: projection.work_count.max(0) as u64,
            visible_work_count,
            hidden_work_count: projection.hidden_work_count.max(0) as u64,
            has_more_before: visible_work_count > 0,
            has_more_after: visible_work_count > 0,
            before_cursor: first_cursor,
            after_cursor: last_cursor,
            first_work_item_id: projection.first_work_item_id,
            last_work_item_id: projection.last_work_item_id,
        }
    }

    pub(super) async fn timeline_agent_author_for_turn(
        &self,
        thread_id: &str,
        turn_id: &str,
    ) -> Result<Option<pioneer_protocol::TurnAuthorSnapshot>> {
        let Some((_, turn)) = self.crud_store.get_turn(thread_id, turn_id).await? else {
            return Ok(None);
        };
        let turn_id = turn_id.to_owned();
        let turns = HashMap::from([(turn_id.clone(), turn)]);
        Ok(self
            .timeline_row_authors(&turns, std::slice::from_ref(&turn_id))
            .await?
            .0
            .remove(turn_id.as_str()))
    }
}

fn turn_work_page_info(
    rows: &[turn_work_item_projection::Model],
    has_more_before: bool,
    has_more_after: bool,
) -> Result<TimelinePageInfo> {
    let before_cursor = rows
        .first()
        .map(|row| {
            encode_turn_work_cursor(
                SEMANTIC_TIMELINE_PROJECTION_VERSION,
                row.thread_id.as_str(),
                row.turn_id.as_str(),
                row.work_item_id.as_str(),
                row.order_key.as_str(),
            )
        })
        .transpose()
        .map_err(|error| anyhow!(error))?;
    let after_cursor = rows
        .last()
        .map(|row| {
            encode_turn_work_cursor(
                SEMANTIC_TIMELINE_PROJECTION_VERSION,
                row.thread_id.as_str(),
                row.turn_id.as_str(),
                row.work_item_id.as_str(),
                row.order_key.as_str(),
            )
        })
        .transpose()
        .map_err(|error| anyhow!(error))?;

    Ok(TimelinePageInfo {
        before_cursor,
        after_cursor,
        has_more_before,
        has_more_after,
    })
}

fn turn_work_projection_revision(projection: &turn_work_projection::Model) -> (i64, i64) {
    (
        projection.source_high_watermark,
        projection.updated_at.timestamp_micros(),
    )
}

fn user_message_timeline_block_kind(
    row: &thread_timeline_block::Model,
    batch: &UserMessageTimelineBatch,
    route: Option<pioneer_protocol::SafeRouteProvenance>,
) -> Result<TimelineBlockKind> {
    let turn_id = row
        .turn_id
        .as_deref()
        .or(row.source_key.as_deref())
        .context("user message timeline block is missing turn_id")?;
    let turn = batch.turns.get(turn_id).with_context(|| {
        format!("user message timeline block references missing Turn `{turn_id}`")
    })?;
    let inputs = if turn.message_deleted {
        Vec::new()
    } else {
        batch.inputs.get(turn_id).cloned().unwrap_or_default()
    };
    let (text, input_attachments) = user_message_text_and_attachments(inputs.as_slice());
    let attachments = if turn.message_deleted {
        Vec::new()
    } else {
        merge_user_message_attachments(
            input_attachments,
            batch.attachments.get(turn_id).cloned().unwrap_or_default(),
        )
    };
    let reply = turn
        .reply_to_turn_id
        .as_deref()
        .map(|reply_turn_id| {
            let target = batch.turns.get(reply_turn_id).with_context(|| {
                format!(
                    "reply target `{reply_turn_id}` for timeline Turn `{turn_id}` is unavailable"
                )
            })?;
            let text = if target.message_deleted {
                None
            } else {
                let target_inputs = batch
                    .inputs
                    .get(reply_turn_id)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                let (text, _) = user_message_text_and_attachments(target_inputs);
                bounded_timeline_reply_text(text.as_str())
            };
            Ok::<_, anyhow::Error>(TimelineReplySummary {
                turn_id: reply_turn_id.to_owned(),
                author: target.author.clone(),
                text,
                deleted: target.message_deleted,
            })
        })
        .transpose()?;

    Ok(TimelineBlockKind::UserMessage {
        item_id: None,
        inputs,
        text,
        attachments,
        mode: turn.mode,
        author: turn.author.clone(),
        route,
        reply,
        mentions: turn.mentions.clone(),
        revision: turn.message_revision,
        edited: turn.message_revision > 0,
        deleted: turn.message_deleted,
    })
}

fn bounded_timeline_reply_text(text: &str) -> Option<String> {
    let text = text.trim();
    if text.is_empty() {
        return None;
    }
    let mut bounded = text
        .chars()
        .take(TIMELINE_REPLY_TEXT_MAX_CHARS)
        .collect::<String>();
    if text.chars().count() > TIMELINE_REPLY_TEXT_MAX_CHARS {
        bounded.push('…');
    }
    Some(bounded)
}

fn user_message_text_and_attachments(input: &[UserInput]) -> (String, Vec<UserMessageAttachment>) {
    let mut attachments = Vec::new();

    for value in input {
        match value {
            UserInput::Text { .. } | UserInput::Mention { .. } => {}
            UserInput::Image { url } => {
                attachments.push(UserMessageAttachment::Image { url: url.clone() });
            }
            UserInput::LocalImage { path } => {
                attachments.push(UserMessageAttachment::LocalImage { path: path.clone() });
            }
            UserInput::File { url } => {
                attachments.push(UserMessageAttachment::File { url: url.clone() });
            }
            UserInput::LocalFile { path } => {
                attachments.push(UserMessageAttachment::LocalFile { path: path.clone() });
            }
            UserInput::Audio { url } => {
                attachments.push(UserMessageAttachment::Audio { url: url.clone() });
            }
            UserInput::LocalAudio { path } => {
                attachments.push(UserMessageAttachment::LocalAudio { path: path.clone() });
            }
            UserInput::Video { url } => {
                attachments.push(UserMessageAttachment::Video { url: url.clone() });
            }
            UserInput::LocalVideo { path } => {
                attachments.push(UserMessageAttachment::LocalVideo { path: path.clone() });
            }
            UserInput::Artifact { .. } => {}
            UserInput::AppContext { attachment } => {
                attachments.push(UserMessageAttachment::AppContext {
                    attachment: attachment.clone(),
                });
            }
            UserInput::SpeechVoice { .. } => {}
        }
    }

    (timeline_user_message_text(input), attachments)
}

fn merge_user_message_attachments(
    mut primary: Vec<UserMessageAttachment>,
    secondary: Vec<UserMessageAttachment>,
) -> Vec<UserMessageAttachment> {
    for attachment in secondary {
        if let UserMessageAttachment::Artifact { artifact: incoming } = attachment {
            if let Some(UserMessageAttachment::Artifact { artifact: existing }) =
                primary.iter_mut().find(|candidate| {
                    matches!(
                        candidate,
                        UserMessageAttachment::Artifact { artifact }
                            if artifact.artifact_id == incoming.artifact_id
                                && artifact.version_id == incoming.version_id
                    )
                })
            {
                // The persisted user-message snapshot can carry a generated
                // preview while the fresh exact-version lookup deliberately
                // omits it. Artifact identity is the immutable
                // (artifact_id, version_id) pair, not the entire mutable
                // presentation snapshot. Refresh canonical metadata without
                // turning the two snapshots into duplicate chips.
                let preview = incoming
                    .preview
                    .clone()
                    .or_else(|| existing.preview.clone());
                *existing = incoming;
                existing.preview = preview;
            } else {
                primary.push(UserMessageAttachment::Artifact { artifact: incoming });
            }
        } else if !primary.contains(&attachment) {
            primary.push(attachment);
        }
    }
    primary
}

fn parse_turn_work_presentation(value: &str) -> TurnWorkPresentation {
    match value {
        "collapsed_after_final" => TurnWorkPresentation::CollapsedAfterFinal,
        "expanded_terminal_no_final" => TurnWorkPresentation::ExpandedTerminalNoFinal,
        "expanded_live" => TurnWorkPresentation::ExpandedLive,
        _ => TurnWorkPresentation::ExpandedLive,
    }
}

fn terminal_turn_state_timeline_block_kind(
    row: &thread_timeline_block::Model,
    author: Option<pioneer_protocol::TurnAuthorSnapshot>,
) -> Result<TimelineBlockKind> {
    terminal_turn_state_timeline_block_kind_from_metadata(row.metadata_json.as_str(), author)
}

fn terminal_turn_state_timeline_block_kind_from_metadata(
    metadata_json: &str,
    author: Option<pioneer_protocol::TurnAuthorSnapshot>,
) -> Result<TimelineBlockKind> {
    let metadata = parse_optional_metadata(metadata_json)?;
    let state = metadata
        .as_ref()
        .and_then(|value| value.get("state"))
        .and_then(JsonValue::as_str)
        .map(parse_turn_work_state)
        .unwrap_or(TurnWorkState::Running);
    let message = metadata
        .as_ref()
        .and_then(|value| value.get("message"))
        .and_then(JsonValue::as_str)
        .map(str::to_owned);
    Ok(TimelineBlockKind::TurnState {
        state,
        message,
        author,
        route: None,
    })
}

fn parse_turn_work_state(value: &str) -> TurnWorkState {
    match value {
        "starting" => TurnWorkState::Starting,
        "running" => TurnWorkState::Running,
        "waiting_for_approval" => TurnWorkState::WaitingForApproval,
        "stalled" => TurnWorkState::Stalled,
        "completed" => TurnWorkState::Completed,
        "blocked" => TurnWorkState::Blocked,
        "failed" => TurnWorkState::Failed,
        "interrupted" => TurnWorkState::Interrupted,
        _ => TurnWorkState::Running,
    }
}

fn parse_turn_work_item_status(value: &str) -> TurnWorkItemStatus {
    match value {
        "running" | "in_progress" => TurnWorkItemStatus::Running,
        "blocked" => TurnWorkItemStatus::Blocked,
        "failed" | "timed_out" => TurnWorkItemStatus::Failed,
        "cancelled" | "canceled" => TurnWorkItemStatus::Cancelled,
        "completed" => TurnWorkItemStatus::Completed,
        _ => TurnWorkItemStatus::Completed,
    }
}

fn parse_cli_runtime_pending_request_status(value: &str) -> CLIRuntimePendingRequestStatus {
    match value {
        "pending" => CLIRuntimePendingRequestStatus::Pending,
        "answered" => CLIRuntimePendingRequestStatus::Answered,
        "resolved" => CLIRuntimePendingRequestStatus::Resolved,
        "cancelled" => CLIRuntimePendingRequestStatus::Cancelled,
        "expired" => CLIRuntimePendingRequestStatus::Expired,
        _ => CLIRuntimePendingRequestStatus::Expired,
    }
}

fn cli_runtime_pending_request_visible_to_scope(
    _record: &CliRuntimePendingRequestRecord,
    approval_scope: Option<&ThreadTimelineApprovalScope>,
) -> bool {
    approval_scope.is_none_or(|scope| scope.can_observe_agent_requests)
}

fn pending_request_proxy_block(
    record: CliRuntimePendingRequestRecord,
    author: Option<pioneer_protocol::TurnAuthorSnapshot>,
) -> Result<Option<TimelineBlock>> {
    if record.status.is_terminal() {
        return Ok(None);
    }
    let Some(turn_id) = record.turn_id.clone() else {
        return Ok(None);
    };

    let request = serde_json::from_str::<CLIRuntimePendingRequest>(record.payload_json.as_str())
        .with_context(|| {
            format!(
                "failed to decode CLI runtime pending request `{}` payload",
                record.request_id
            )
        })?;
    let sort_key = pending_request_proxy_sort_key(&record, turn_id.as_str());

    Ok(Some(TimelineBlock {
        workspace_id: record.workspace_id,
        thread_id: record.thread_id,
        block_id: approval_block_id(turn_id.as_str(), record.request_id.as_str()),
        turn_id: Some(turn_id.clone()),
        sort_key,
        started_at_unix_ms: Some(record.created_at.timestamp_millis()),
        updated_at_unix_ms: Some(record.updated_at.timestamp_millis()),
        kind: TimelineBlockKind::PendingRequest {
            runtime_id: record.runtime_id,
            request_id: record.request_id,
            status: CLIRuntimePendingRequestStatus::Pending,
            item_id: record.native_item_id,
            author,
            request,
        },
    }))
}

fn pending_request_proxy_sort_key(
    record: &CliRuntimePendingRequestRecord,
    turn_id: &str,
) -> String {
    format!(
        "{:020}:{}:150:approval:{}",
        record.workflow_message_time_ms().max(0),
        turn_id,
        record.request_id
    )
}

fn append_timeline_blocks_dedup(blocks: &mut Vec<TimelineBlock>, extra: Vec<TimelineBlock>) {
    if extra.is_empty() {
        return;
    }
    let mut existing = blocks
        .iter()
        .map(|block| block.block_id.clone())
        .collect::<HashSet<_>>();
    blocks.extend(
        extra
            .into_iter()
            .filter(|block| existing.insert(block.block_id.clone())),
    );
}

fn parse_optional_metadata(value: &str) -> Result<Option<JsonValue>> {
    if value.trim().is_empty() {
        return Ok(None);
    }
    let parsed = serde_json::from_str(value).context("failed to decode timeline metadata")?;
    Ok(optional_metadata(parsed))
}

fn optional_metadata(value: JsonValue) -> Option<JsonValue> {
    match &value {
        JsonValue::Null => None,
        JsonValue::Object(map) if map.is_empty() => None,
        JsonValue::String(text) if text.trim().is_empty() => None,
        _ => Some(value),
    }
}

#[cfg(test)]
mod timeline_handler_unit_tests {
    use super::*;

    #[test]
    fn compaction_reconnect_uses_durable_lifecycle_even_with_legacy_projection_status() {
        let now = chrono::DateTime::from_timestamp(1, 0)
            .unwrap()
            .fixed_offset();
        let row = turn_work_item_projection::Model {
            work_item_id: "work".into(),
            workspace_id: "ws".into(),
            thread_id: "thread".into(),
            turn_id: "turn".into(),
            item_id: "compaction:one".into(),
            source_event_id: None,
            source_sequence: 2,
            order_key: "2".into(),
            item_type: "system_event".into(),
            visibility: "visible".into(),
            classification: "system_event".into(),
            status: "completed".into(),
            started_at: Some(now),
            completed_at: Some(now),
            metadata_json: "{}".into(),
            created_at: now,
            updated_at: now,
        };
        for (status, expected) in [
            ("cancelled", TurnWorkItemStatus::Cancelled),
            ("failed", TurnWorkItemStatus::Failed),
        ] {
            let item = TurnItem::SystemEvent {
                id: row.item_id.clone(),
                level: pioneer_protocol::SystemEventLevel::Info,
                message: "Context preparation ended".into(),
                code: Some("agent_context_compaction".into()),
                details: Some(serde_json::json!({"status":status})),
            };
            let projected = MessageProcessor::turn_work_item_from_row(&row, item).unwrap();
            assert_eq!(projected.status, expected);
            assert_eq!(projected.work_item_id, row.work_item_id);
        }
    }

    fn agent_authored_turn() -> Turn {
        let presentation = pioneer_protocol::AgentPresentationSnapshot {
            agent_identity_id: pioneer_protocol::AgentIdentityId::new("AAAAAAAAAAAAAAAAAAAAA")
                .unwrap(),
            agent_execution_id: pioneer_protocol::AgentExecutionId::new("EAAAAAAAAAAAAAAAAAAAA")
                .unwrap(),
            identity_source_kind: pioneer_protocol::AgentIdentitySourceKind::NativeAgent,
            identity_source_revision: 1,
            display_name: "Codex CLI".to_owned(),
            nickname: "codex".to_owned(),
            avatar_revision: Some("agent-avatar".to_owned()),
            role_label: None,
        };
        Turn {
            work_owner: Default::default(),
            id: "turn".to_owned(),
            status: pioneer_protocol::TurnStatus::InProgress,
            turn_kind: pioneer_protocol::TurnKind::TaskRun,
            origin: pioneer_protocol::TurnOrigin::DetachedTask,
            mode: pioneer_protocol::ThreadMode::Agent,
            author: Some(presentation.to_turn_author_snapshot()),
            reply_to_turn_id: None,
            mentions: Vec::new(),
            message_revision: 0,
            message_deleted: false,
            error: None,
            prompt_manifest: None,
            permission_profile: pioneer_protocol::compile_turn_permission_profile(
                pioneer_protocol::TurnPermissionMode::FullAccess,
                pioneer_protocol::TurnPermissionProfileSource::TaskPermissionCap,
            ),
        }
    }

    fn artifact_attachment(
        status: pioneer_protocol::ArtifactStatus,
        preview: Option<pioneer_protocol::ArtifactPreviewRef>,
    ) -> UserMessageAttachment {
        UserMessageAttachment::Artifact {
            artifact: pioneer_protocol::ArtifactRef {
                artifact_id: "artifact".to_owned(),
                version_id: Some("version".to_owned()),
                display_name: "attachment.png".to_owned(),
                kind: pioneer_protocol::ArtifactKind::Image,
                mime_type: Some("image/png".to_owned()),
                size_bytes: Some(42),
                sha256: Some("sha256".to_owned()),
                status,
                preview,
            },
        }
    }

    #[test]
    fn closed_workflow_report_keeps_its_child_author_in_root_history() {
        let mut request = pending_request_for("owner", "session");
        request.runtime_id = pioneer_protocol::constants::runtime_ids::WORKFLOW.into();
        request.request_kind = "workflow_message".into();
        request.native_thread_id = Some("root".into());
        let mut row = thread_timeline_block::Model {
            block_id: "report".into(),
            workspace_id: request.workspace_id.clone(),
            thread_id: "root".into(),
            turn_id: None,
            block_kind: BLOCK_KIND_APPROVAL.into(),
            sort_key: "report".into(),
            source_kind: Some("workflow_message".into()),
            source_key: Some(request.request_id.clone()),
            started_at: Some(request.created_at),
            completed_at: Some(request.updated_at),
            metadata_json: r#"{"turnId":"turn"}"#.into(),
            created_at: request.created_at,
            updated_at: request.updated_at,
        };
        let turn = agent_authored_turn();
        assert_eq!(
            workflow_report_turn_hint(&row).as_deref(),
            Some(turn.id.as_str())
        );
        let authors = HashMap::from([(turn.id, turn.author.unwrap())]);
        for status in [
            StoredCliRuntimePendingRequestStatus::Answered,
            StoredCliRuntimePendingRequestStatus::Cancelled,
            StoredCliRuntimePendingRequestStatus::Expired,
        ] {
            request.status = status;
            let id = approval_author_turn_id(&row, Some(&request)).unwrap();
            let author = &authors[id];
            assert_eq!(author.display_name, "Codex CLI");
            assert_eq!(author.nickname, "codex");
            assert_eq!(author.avatar_revision.as_deref(), Some("agent-avatar"));
        }

        row.metadata_json = "{}".into();
        assert_eq!(workflow_report_turn_hint(&row), None);
        assert_eq!(approval_author_turn_id(&row, Some(&request)), Some("turn"));
        row.thread_id = "other-root".into();
        assert_eq!(approval_author_turn_id(&row, Some(&request)), None);
        row.thread_id = "root".into();
        request.status = StoredCliRuntimePendingRequestStatus::Answered;
        row.source_kind = Some("workflow_answer".into());
        assert_eq!(approval_author_turn_id(&row, Some(&request)), None);
        row.thread_id = request.thread_id.clone();
        row.turn_id = request.turn_id.clone();
        assert_eq!(approval_author_turn_id(&row, Some(&request)), None);
    }

    #[test]
    fn report_position_advances_only_when_its_content_changes() {
        let mut request = pending_request_for("owner", "session");
        request.runtime_id = pioneer_protocol::constants::runtime_ids::WORKFLOW.into();
        request.request_kind = "workflow_message".into();
        let initial = pending_request_proxy_sort_key(&request, "turn");
        request.updated_at = request.created_at + chrono::Duration::minutes(1);
        assert_eq!(pending_request_proxy_sort_key(&request, "turn"), initial);
        let edit = request.updated_at.timestamp_millis();
        request.payload_json =
            serde_json::json!({"payload":{"questions":[{"updatedAtMs":edit}]}}).to_string();
        let revised = pending_request_proxy_sort_key(&request, "turn");
        assert!(revised > initial);
        request.status = StoredCliRuntimePendingRequestStatus::Answered;
        request.updated_at += chrono::Duration::minutes(2);
        request.resolved_at = Some(request.updated_at);
        assert_eq!(pending_request_proxy_sort_key(&request, "turn"), revised);
    }

    fn pending_request_for(principal_id: &str, session_id: &str) -> CliRuntimePendingRequestRecord {
        let now = chrono::Utc::now().fixed_offset();
        CliRuntimePendingRequestRecord {
            request_id: "approval-request".to_owned(),
            runtime_id: "codex".to_owned(),
            runtime_kind: "codex".to_owned(),
            workspace_id: "workspace".to_owned(),
            thread_id: "thread".to_owned(),
            turn_id: Some("turn".to_owned()),
            native_thread_id: None,
            native_turn_id: None,
            native_item_id: None,
            request_kind: "command_approval".to_owned(),
            payload_json: "{}".to_owned(),
            status: StoredCliRuntimePendingRequestStatus::Pending,
            response_json: None,
            authorization_binding: Some(pioneer_crud::CliRuntimeRequestAuthorizationBinding {
                initiating_principal_id: principal_id.to_owned(),
                initiating_session_id: session_id.to_owned(),
                initiating_session_generation: 0,
                authorization_context_fingerprint: "a".repeat(64),
            }),
            responding_principal_id: None,
            responding_session_id: None,
            response_authorization_revision: None,
            delivery_attempts: 0,
            delivery_error: None,
            response_contains_secret: false,
            created_at: now,
            updated_at: now,
            resolved_at: None,
        }
    }

    #[test]
    fn approval_payload_visibility_follows_atomic_observe_action_not_initiator_identity() {
        let record = pending_request_for("principal-a", "session-a");
        let observer = ThreadTimelineApprovalScope {
            can_observe_agent_requests: true,
        };
        let reader_without_agent_observe = ThreadTimelineApprovalScope {
            can_observe_agent_requests: false,
        };

        assert!(cli_runtime_pending_request_visible_to_scope(
            &record,
            Some(&observer)
        ));
        assert!(!cli_runtime_pending_request_visible_to_scope(
            &record,
            Some(&reader_without_agent_observe)
        ));
        assert!(
            cli_runtime_pending_request_visible_to_scope(&record, None),
            "trusted internal projections may include already-authorized approvals"
        );
    }

    #[test]
    fn linked_execution_author_requires_the_matching_agent_snapshot() {
        let mut author = agent_authored_turn().author.unwrap();
        assert!(author.is_execution_author());
        author.agent.as_mut().unwrap().agent_execution_id =
            pioneer_protocol::AgentExecutionId::new("E0000000000000000000B").unwrap();
        assert!(!author.is_execution_author());
        author.agent = None;
        assert!(!author.is_execution_author());
    }

    #[test]
    fn exact_agent_input_author_is_available_before_execution_graph_projection() {
        let turn = agent_authored_turn();

        assert_eq!(exact_agent_turn_input_author(&turn), turn.author);
    }

    #[test]
    fn agent_input_author_without_immutable_presentation_is_omitted() {
        let mut turn = agent_authored_turn();
        turn.author.as_mut().unwrap().agent = None;

        assert!(exact_agent_turn_input_author(&turn).is_none());
    }

    #[test]
    fn terminal_system_row_metadata_preserves_state_and_message() {
        assert_eq!(
            terminal_turn_state_timeline_block_kind_from_metadata(
                r#"{"state":"interrupted","message":"stopped by user"}"#,
                None,
            )
            .unwrap(),
            TimelineBlockKind::TurnState {
                state: TurnWorkState::Interrupted,
                message: Some("stopped by user".to_owned()),
                author: None,
                route: None,
            }
        );
    }

    #[test]
    fn attachment_merge_deduplicates_artifact_snapshots_by_exact_version() {
        let preview = pioneer_protocol::ArtifactPreviewRef {
            projection_kind: pioneer_protocol::ArtifactProjectionKind::Thumbnail,
            status: pioneer_protocol::ArtifactProjectionStatus::Ready,
            artifact_id: "artifact".to_owned(),
            version_id: "version".to_owned(),
            blob_id: Some("preview-blob".to_owned()),
            mime_type: Some("image/png".to_owned()),
            size_bytes: Some(12),
            sha256: Some("preview-sha256".to_owned()),
        };
        let merged = merge_user_message_attachments(
            vec![artifact_attachment(
                pioneer_protocol::ArtifactStatus::Pending,
                Some(preview.clone()),
            )],
            vec![artifact_attachment(
                pioneer_protocol::ArtifactStatus::Ready,
                None,
            )],
        );

        assert_eq!(merged.len(), 1);
        assert!(matches!(
            merged.as_slice(),
            [UserMessageAttachment::Artifact { artifact }]
                if artifact.status == pioneer_protocol::ArtifactStatus::Ready
                    && artifact.preview.as_ref() == Some(&preview)
        ));
    }
}

impl MessageProcessor {
    pub(super) async fn linked_run_operation(
        &self,
        o: &pioneer_crud::LinkedTaskOrigin,
        op: pioneer_protocol::linked_tasks::TaskOperation,
    ) -> Result<pioneer_protocol::linked_tasks::TaskReply> {
        use pioneer_protocol::linked_tasks::{TaskOperation as Op, TaskReply as Reply};
        let (run, turn) = match &op {
            Op::Timeline { run_id, .. }
            | Op::Observe { run_id, .. }
            | Op::Pending { run_id }
            | Op::Permission { run_id, .. }
            | Op::CliPermission { run_id, .. } => (run_id, None),
            Op::ReadTurn { run_id, turn_id } | Op::StopTurn { run_id, turn_id } => {
                (run_id, Some(turn_id))
            }
            Op::Work { run_id, page } => (run_id, Some(&page.turn_id)),
            Op::Items { run_id, page } => (run_id, Some(&page.turn_id)),
            _ => bail!("invalid run operation"),
        };
        let binding = self
            .crud_store
            .get_task_run_primary_thread_binding(run)
            .await?
            .context("unknown run")?;
        anyhow::ensure!(
            binding.task_id == o.id && &binding.run_id == run,
            "run outside delegation"
        );
        let thread_id = binding.thread_id;
        let workspace_id = o.workspace_id.clone();
        let mut continuation = None;
        if let Some(id) = turn {
            if let Some(link) = self
                .crud_store
                .get_task_run_turn_by_turn(&thread_id, id)
                .await?
            {
                anyhow::ensure!(
                    link.task_id == o.id && link.run_id == binding.run_id,
                    "turn outside delegation"
                );
            } else {
                let b = self
                    .crud_store
                    .linked_turn_binding(id)
                    .await?
                    .context("unknown turn")?;
                anyhow::ensure!(
                    b.run_id.as_deref() == Some(run.as_str())
                        && b.thread_id == thread_id
                        && b.workspace_id == workspace_id
                        && b.pairing == o.pairing
                        && b.request_id == o.request_id
                        && b.history_owner
                        && !b.revoked,
                    "wrong continuation"
                );
                continuation = Some(b);
            }
        }
        let projection_version = SEMANTIC_TIMELINE_PROJECTION_VERSION;
        match op {
            Op::Observe { run_id, subscribe } => {
                let thread = self
                    .crud_store
                    .get_thread_model(&thread_id)
                    .await?
                    .context("missing task thread")?;
                anyhow::ensure!(
                    thread.workspace_id == workspace_id
                        && thread.origin_kind == pioneer_protocol::ThreadOriginKind::TaskRun,
                    "invalid execution thread"
                );
                self.watch_linked_run(o, run_id, thread_id, subscribe).await;
                Ok(Reply::Open(Box::new(thread)))
            }
            Op::ReadTurn { ref turn_id, .. } | Op::StopTurn { ref turn_id, .. } => {
                if matches!(op, Op::StopTurn { .. }) {
                    if let Some(b) = continuation {
                        self.stop_foreground(&b).await?
                    } else {
                        self.stop_linked_run(o, &binding.run_id, &thread_id, turn_id)
                            .await?
                    }
                }
                let (_, turn) = self
                    .crud_store
                    .get_turn(&thread_id, &turn_id)
                    .await?
                    .context("missing execution turn")?;
                let mut turn = turn;
                turn.prompt_manifest = None;
                Ok(Reply::Turn(Box::new(turn)))
            }
            Op::Timeline { page: input, .. } => {
                let limit =
                    validate_timeline_limit(input.limit, TimelineLimitPolicy::thread_timeline())
                        .map_err(|_| anyhow!("invalid page size"))?;
                let anchor =
                    resolve_thread_timeline_anchor(&input.anchor, &thread_id, projection_version)
                        .map_err(|_| anyhow!("invalid cursor"))?;
                let scope = ThreadTimelineApprovalScope {
                    can_observe_agent_requests: true,
                };
                let rows = self
                    .load_thread_timeline_rows(&thread_id, Some(&scope), anchor, limit)
                    .await?;
                let page = self.thread_timeline_page_info(
                    &rows.rows,
                    rows.has_more_before,
                    rows.has_more_after,
                )?;
                let blocks = self
                    .thread_timeline_blocks_from_rows(rows.rows, Some(&scope))
                    .await?;
                Ok(Reply::Timeline(Box::new(ThreadTimelinePageResponse {
                    workspace_id,
                    thread_id,
                    projection_version,
                    blocks,
                    page,
                })))
            }
            Op::Work { page: input, .. } => {
                let turn_id = input.turn_id;
                let limit = validate_timeline_limit(input.limit, TimelineLimitPolicy::turn_work())
                    .map_err(|_| anyhow!("invalid page size"))?;
                let anchor = resolve_turn_work_anchor(
                    &input.anchor,
                    &thread_id,
                    &turn_id,
                    projection_version,
                )
                .map_err(|_| anyhow!("invalid cursor"))?;
                let (revision, work, items, page) = match self
                    .load_scoped_turn_work_projection(&workspace_id, &thread_id, &turn_id)
                    .await?
                {
                    TurnWorkProjectionRead::Present(projection) => {
                        let snapshot = self
                            .load_consistent_turn_work_page_snapshot(projection, anchor, limit)
                            .await?;
                        let rows = snapshot.rows_page;
                        let page = turn_work_page_info(
                            &rows.rows,
                            rows.has_more_before,
                            rows.has_more_after,
                        )?;
                        let revision = turn_work_projection_revision(&snapshot.projection);
                        let work = self
                            .turn_work_block_from_projection(snapshot.projection)
                            .await?;
                        (revision, Some(work), snapshot.items, page)
                    }
                    TurnWorkProjectionRead::DetachedAbsent { revision } => {
                        (revision, None, vec![], TimelinePageInfo::default())
                    }
                    TurnWorkProjectionRead::Absent => {
                        ((0, 0), None, vec![], TimelinePageInfo::default())
                    }
                };
                Ok(Reply::Work(Box::new(TurnWorkPageResponse {
                    workspace_id,
                    thread_id,
                    turn_id,
                    projection_version,
                    source_high_watermark: revision.0,
                    projection_updated_at_unix_micros: revision.1,
                    work,
                    items,
                    page,
                })))
            }
            Op::Items { page, .. } => {
                anyhow::ensure!(
                    (1..=TURN_WORK_ITEMS_GET_MAX_IDS).contains(&page.work_item_ids.len())
                        && page.work_item_ids.iter().all(|id| !id.trim().is_empty()),
                    "invalid items"
                );
                Ok(Reply::Items(Box::new(
                    self.load_turn_work_items_response(
                        &workspace_id,
                        &thread_id,
                        &page.turn_id,
                        page.work_item_ids,
                        &page.detail_ids,
                    )
                    .await?,
                )))
            }
            _ => self.linked_interaction(o, &thread_id, op).await,
        }
    }
}
