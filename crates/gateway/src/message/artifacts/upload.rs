use super::super::*;
use crate::message::artifacts::capabilities::{
    ARTIFACT_UPLOAD_MAX_CHUNK_SIZE_BYTES, ARTIFACT_UPLOAD_MAX_FILE_SIZE_BYTES,
    ARTIFACT_UPLOAD_RECOMMENDED_CHUNK_SIZE_BYTES,
};
use anyhow::{Context, Result, bail};
use pioneer_artifacts::{IngestArtifactTempFileRequest, mime::classify_kind};
use pioneer_protocol::{
    ArtifactBindingDirection, ArtifactBindingKind, ArtifactCreatedByKind, ArtifactRole,
    ArtifactUploadAbortParams, ArtifactUploadAbortResponse, ArtifactUploadChunkAckNotification,
    ArtifactUploadChunkHeader, ArtifactUploadFinishParams, ArtifactUploadFinishResponse,
    ArtifactUploadSourceKind, ArtifactUploadStartParams, ArtifactUploadStartResponse,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use tokio::sync::Mutex;

pub(in crate::message) const ARTIFACT_UPLOAD_CHUNK_FRAME_MAGIC: &[u8; 4] = b"ARTU";
const ARTIFACT_UPLOAD_TTL_SECS: i64 = 3600;

pub(in crate::message) enum ArtifactUploadAuthorization<'a> {
    Workspace(&'a crate::authorization::AuthorizedWorkspace),
    Thread(&'a crate::authorization::AuthorizedThread),
    RuntimeDraft(&'a crate::thread::RuntimeDraftAccess),
}

impl ArtifactUploadAuthorization<'_> {
    fn permits(&self, workspace_id: &str, thread_id: Option<&str>, turn_id: Option<&str>) -> bool {
        match (self, thread_id, turn_id) {
            (Self::Workspace(proof), None, None) => proof.workspace_id() == workspace_id,
            (Self::Thread(proof), Some(thread_id), _) => {
                proof.workspace_id() == workspace_id && proof.thread_id() == thread_id
            }
            (Self::RuntimeDraft(access), Some(thread_id), _) => {
                access.workspace_id() == workspace_id && access.thread_id() == thread_id
            }
            _ => false,
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::message) struct ArtifactUploadSession {
    pub upload_id: String,
    pub owner: AuthenticatedTransferOwner,
    pub workspace_id: String,
    pub thread_id: Option<String>,
    pub planned_turn_id: Option<String>,
    pub client_attachment_id: String,
    pub display_name: String,
    pub mime_type: Option<String>,
    pub expected_size_bytes: u64,
    pub expected_sha256: String,
    pub received_bytes: u64,
    pub temp_path: PathBuf,
    pub expires_at: i64,
    pub source_kind: ArtifactUploadSourceKind,
    pub status: ArtifactUploadStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::message) enum ArtifactUploadStatus {
    Receiving,
    Finalizing,
    Completed {
        artifact: pioneer_protocol::ArtifactRef,
    },
}

#[derive(Debug, Clone)]
pub(in crate::message) enum ArtifactUploadFinishState {
    Ready(ArtifactUploadSession, Arc<tempfile::TempPath>),
    Completed(pioneer_protocol::ArtifactRef),
}

#[derive(Debug)]
pub(in crate::message) struct ArtifactUploadSessionManager {
    temp_root: PathBuf,
    staging: Option<pioneer_artifacts::ArtifactStaging>,
    changed: tokio::sync::Notify,
    sessions: Mutex<HashMap<String, UploadEntry>>,
}

#[derive(Debug)]
struct UploadEntry {
    session: ArtifactUploadSession,
    // Finalization retains a second reference through ingestion. Expiry,
    // cancellation and disconnect can retire the session without unlinking
    // a file still being read. Completed receipts retain no file.
    payload: Option<Arc<tempfile::TempPath>>,
}

impl ArtifactUploadSessionManager {
    pub fn new(temp_root: PathBuf) -> Self {
        Self {
            temp_root,
            staging: None,
            changed: tokio::sync::Notify::new(),
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub fn with_staging(staging: pioneer_artifacts::ArtifactStaging) -> Self {
        Self {
            staging: Some(staging.clone()),
            ..Self::new(staging.root().to_owned())
        }
    }

    pub async fn run_expiry(self: Arc<Self>) {
        loop {
            let next = self
                .sessions
                .lock()
                .await
                .values()
                .map(|entry| entry.session.expires_at)
                .min();
            let Some(deadline) = next else {
                self.changed.notified().await;
                continue;
            };
            let now = now_timestamp_secs();
            if deadline <= now {
                self.prune_expired(now).await;
                continue;
            }
            tokio::select! {
                _ = self.changed.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(deadline.abs_diff(now))) => {}
            }
        }
    }

    pub async fn start<O>(
        &self,
        owner: O,
        params: ArtifactUploadStartParams,
        now: i64,
    ) -> Result<ArtifactUploadSession>
    where
        O: Into<AuthenticatedTransferOwner>,
    {
        let owner = owner.into();
        let upload_id = pioneer_protocol::generate_id(21);
        let root = self.temp_root.clone();
        let staging = self.staging.clone();
        let payload = pioneer_observability::work::spawn_blocking(move || {
            if staging.is_none() {
                fs::create_dir_all(&root)?;
            }
            tempfile::Builder::new()
                .prefix("upload-")
                .suffix(".part")
                .rand_bytes(21)
                .tempfile_in(root)
                .map(|file| file.into_temp_path())
        })
        .await?
        .context("create artifact upload payload")?;
        let temp_path = payload.to_path_buf();

        let session = ArtifactUploadSession {
            upload_id: upload_id.clone(),
            owner,
            workspace_id: params.workspace_id,
            thread_id: params.thread_id,
            planned_turn_id: params.planned_turn_id,
            client_attachment_id: params.client_attachment_id,
            display_name: sanitize_file_name(params.file_name.as_str()),
            mime_type: params.mime_type,
            expected_size_bytes: params.size_bytes,
            expected_sha256: params.sha256,
            received_bytes: 0,
            temp_path,
            expires_at: now.saturating_add(ARTIFACT_UPLOAD_TTL_SECS),
            source_kind: params.source_kind,
            status: ArtifactUploadStatus::Receiving,
        };
        self.sessions.lock().await.insert(
            upload_id,
            UploadEntry {
                session: session.clone(),
                payload: Some(Arc::new(payload)),
            },
        );
        self.changed.notify_one();
        Ok(session)
    }

    pub async fn append_chunk<O>(
        &self,
        owner: O,
        header: &ArtifactUploadChunkHeader,
        chunk: &[u8],
        now: i64,
    ) -> Result<ArtifactUploadSession>
    where
        O: Into<AuthenticatedTransferOwner>,
    {
        let owner = owner.into();
        let mut guard = self.sessions.lock().await;
        let session = guard
            .get_mut(header.upload_id.as_str())
            .map(|entry| &mut entry.session)
            .ok_or_else(|| anyhow::anyhow!("artifact upload not found"))?;
        validate_session_owner(session, &owner, header.workspace_id.as_str(), now)?;
        if session.status != ArtifactUploadStatus::Receiving {
            bail!("artifact upload is not receiving chunks");
        }
        if chunk.is_empty() {
            bail!("artifact upload chunk is empty");
        }
        if chunk.len() > ARTIFACT_UPLOAD_MAX_CHUNK_SIZE_BYTES as usize {
            bail!("artifact upload chunk exceeds max chunk size");
        }
        if header.offset != session.received_bytes {
            bail!("artifact upload chunk offset mismatch");
        }
        let next_offset = header.offset.saturating_add(header.len);
        if next_offset > session.expected_size_bytes {
            bail!("artifact upload chunk exceeds declared size");
        }
        append_chunk(session.temp_path.as_path(), chunk, header.offset)?;
        session.received_bytes = next_offset;
        Ok(session.clone())
    }

    pub async fn finish<O>(
        &self,
        owner: O,
        workspace_id: &str,
        upload_id: &str,
        now: i64,
    ) -> Result<ArtifactUploadFinishState>
    where
        O: Into<AuthenticatedTransferOwner>,
    {
        let owner = owner.into();
        let (session, payload) = {
            let mut guard = self.sessions.lock().await;
            let entry = guard
                .get_mut(upload_id)
                .ok_or_else(|| anyhow::anyhow!("artifact upload not found"))?;
            let session = &mut entry.session;
            validate_session_owner(session, &owner, workspace_id, now)?;
            match &session.status {
                ArtifactUploadStatus::Completed { artifact } => {
                    return Ok(ArtifactUploadFinishState::Completed(artifact.clone()));
                }
                ArtifactUploadStatus::Finalizing => {
                    bail!("artifact upload is already finalizing");
                }
                ArtifactUploadStatus::Receiving => {}
            }
            if session.received_bytes != session.expected_size_bytes {
                bail!("artifact upload is incomplete");
            }
            let payload = entry.payload.clone().context("missing upload payload")?;
            session.status = ArtifactUploadStatus::Finalizing;
            (session.clone(), payload)
        };
        let actual_sha256 = match sha256_file(session.temp_path.as_path()) {
            Ok(value) => value,
            Err(error) => {
                self.fail_finalizing(upload_id).await;
                return Err(error);
            }
        };
        if actual_sha256 != session.expected_sha256 {
            self.abort_upload(upload_id).await;
            bail!("artifact upload final sha256 mismatch");
        }
        Ok(ArtifactUploadFinishState::Ready(session, payload))
    }

    pub async fn complete_success(&self, upload_id: &str, artifact: pioneer_protocol::ArtifactRef) {
        let payload = {
            let mut guard = self.sessions.lock().await;
            let Some(entry) = guard.get_mut(upload_id) else {
                return;
            };
            entry.session.status = ArtifactUploadStatus::Completed { artifact };
            entry.payload.take()
        };
        drop(payload);
    }

    pub async fn fail_finalizing(&self, upload_id: &str) {
        let mut guard = self.sessions.lock().await;
        if let Some(session) = guard.get_mut(upload_id).map(|entry| &mut entry.session)
            && session.status == ArtifactUploadStatus::Finalizing
        {
            session.status = ArtifactUploadStatus::Receiving;
        }
    }

    pub async fn abort<O>(
        &self,
        owner: O,
        workspace_id: &str,
        upload_id: &str,
        now: i64,
    ) -> Result<()>
    where
        O: Into<AuthenticatedTransferOwner>,
    {
        let owner = owner.into();
        let session = {
            let guard = self.sessions.lock().await;
            guard
                .get(upload_id)
                .map(|entry| entry.session.clone())
                .ok_or_else(|| anyhow::anyhow!("artifact upload not found"))?
        };
        validate_session_owner(&session, &owner, workspace_id, now)?;
        self.abort_upload(upload_id).await;
        Ok(())
    }

    pub async fn abort_connection(&self, connection_id: ConnectionId) {
        self.retire(|session| session.owner.connection_id == connection_id)
            .await;
    }

    pub async fn abort_connection_scope(
        &self,
        connection_id: ConnectionId,
        workspace_id: &str,
        thread_id: Option<&str>,
    ) -> usize {
        self.retire(|session| {
            session.owner.connection_id == connection_id
                && session.workspace_id == workspace_id
                && thread_id.is_none_or(|id| session.thread_id.as_deref() == Some(id))
        })
        .await
    }

    pub async fn lookup_for_owner(
        &self,
        owner: &AuthenticatedTransferOwner,
        workspace_id: &str,
        upload_id: &str,
        now: i64,
    ) -> Result<ArtifactUploadSession> {
        let session = self
            .sessions
            .lock()
            .await
            .get(upload_id)
            .map(|entry| entry.session.clone())
            .ok_or_else(|| anyhow::anyhow!("artifact upload not found"))?;
        validate_session_owner(&session, owner, workspace_id, now)?;
        Ok(session)
    }

    pub async fn prune_expired(&self, now: i64) -> usize {
        self.retire(|session| session.expires_at <= now).await
    }

    async fn retire(&self, matches: impl Fn(&ArtifactUploadSession) -> bool) -> usize {
        let retired = self
            .sessions
            .lock()
            .await
            .extract_if(|_, entry| matches(&entry.session))
            .collect::<Vec<_>>();
        let count = retired.len();
        if count != 0 {
            self.changed.notify_one();
            // Filesystem cleanup must not hold the session map lock.
            drop(retired);
        }
        count
    }

    async fn abort_upload(&self, upload_id: &str) {
        let removed = self.sessions.lock().await.remove(upload_id);
        if removed.is_some() {
            self.changed.notify_one();
        }
    }
}

impl MessageProcessor {
    pub(in crate::message) async fn artifact_upload_start(
        &self,
        request_context: &RequestContext,
        authorization: ArtifactUploadAuthorization<'_>,
        request_id: RequestId,
        mut params: ArtifactUploadStartParams,
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let workspace_id = match self
            .validate_artifact_workspace(
                connection_id,
                request_id.clone(),
                params.workspace_id,
                methods::ARTIFACT_UPLOAD_START,
            )
            .await
        {
            Ok(workspace_id) => workspace_id,
            Err(error) => {
                self.send_error(connection_id, error).await;
                return;
            }
        };
        params.workspace_id = workspace_id;
        if !authorization.permits(
            params.workspace_id.as_str(),
            params.thread_id.as_deref(),
            params.planned_turn_id.as_deref(),
        ) {
            self.send_error(
                connection_id,
                crate::authorization::AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        if params.file_name.trim().is_empty()
            || params.client_attachment_id.trim().is_empty()
            || params.size_bytes > ARTIFACT_UPLOAD_MAX_FILE_SIZE_BYTES
            || !is_lower_hex_sha256(params.sha256.as_str())
        {
            self.send_error(
                connection_id,
                JsonRpcErrorResponse::new(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    "invalid artifact upload start params",
                ),
            )
            .await;
            return;
        }

        let now = now_timestamp_secs();
        let session = match self.artifact_uploads.start(owner, params, now).await {
            Ok(session) => session,
            Err(error) => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to create artifact upload session: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };

        let payload = ArtifactUploadStartResponse {
            upload_id: session.upload_id,
            recommended_chunk_size_bytes: ARTIFACT_UPLOAD_RECOMMENDED_CHUNK_SIZE_BYTES,
            max_chunk_size_bytes: ARTIFACT_UPLOAD_MAX_CHUNK_SIZE_BYTES,
            max_size_bytes: ARTIFACT_UPLOAD_MAX_FILE_SIZE_BYTES,
            expires_at_unix: session.expires_at,
        };
        self.send_artifact_result(
            connection_id,
            request_id,
            &payload,
            methods::ARTIFACT_UPLOAD_START,
        )
        .await;
    }

    pub(in crate::message) async fn artifact_upload_finish(
        &self,
        request_context: &RequestContext,
        authorization: ArtifactUploadAuthorization<'_>,
        request_id: RequestId,
        params: ArtifactUploadFinishParams,
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let workspace_id = match self
            .validate_artifact_workspace(
                connection_id,
                request_id.clone(),
                params.workspace_id,
                methods::ARTIFACT_UPLOAD_FINISH,
            )
            .await
        {
            Ok(workspace_id) => workspace_id,
            Err(error) => {
                self.send_error(connection_id, error).await;
                return;
            }
        };
        let now = now_timestamp_secs();
        let finish_state = match self
            .artifact_uploads
            .finish(
                &owner,
                workspace_id.as_str(),
                params.upload_id.as_str(),
                now,
            )
            .await
        {
            Ok(state) => state,
            Err(error) => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("artifact upload finish failed: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        let (session, payload) = match finish_state {
            ArtifactUploadFinishState::Completed(artifact) => {
                let payload = ArtifactUploadFinishResponse {
                    upload_id: params.upload_id,
                    artifact,
                };
                self.send_artifact_result(
                    connection_id,
                    request_id,
                    &payload,
                    methods::ARTIFACT_UPLOAD_FINISH,
                )
                .await;
                return;
            }
            ArtifactUploadFinishState::Ready(session, payload) => (session, payload),
        };
        if !authorization.permits(
            session.workspace_id.as_str(),
            session.thread_id.as_deref(),
            session.planned_turn_id.as_deref(),
        ) || !self
            .revalidate_artifact_upload_terminal(request_context, &session)
            .await
        {
            self.artifact_uploads
                .fail_finalizing(params.upload_id.as_str())
                .await;
            self.send_error(
                connection_id,
                crate::authorization::AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }

        let binding =
            session
                .thread_id
                .as_ref()
                .map(|thread_id| pioneer_artifacts::ArtifactBindingTarget {
                    thread_id: Some(thread_id.clone()),
                    turn_id: session.planned_turn_id.clone(),
                    message_id: None,
                    turn_item_id: None,
                    tool_call_id: None,
                    task_id: None,
                    task_run_id: None,
                    binding_kind: ArtifactBindingKind::DraftUpload,
                    direction: ArtifactBindingDirection::Input,
                    role: Some(ArtifactRole::User),
                    item_index: None,
                });
        let mime_type = session.mime_type.clone();
        let kind = classify_kind(mime_type.as_deref(), Some(session.temp_path.as_path()));
        let mut metadata = std::collections::BTreeMap::new();
        metadata.insert(
            "client_attachment_id".to_owned(),
            json!(session.client_attachment_id.clone()),
        );
        metadata.insert("upload_id".to_owned(), json!(session.upload_id.clone()));
        metadata.insert(
            "source_kind".to_owned(),
            json!(artifact_upload_source_kind_label(session.source_kind)),
        );

        let summary = match self
            .artifact_service
            .ingest_temp_file(IngestArtifactTempFileRequest {
                workspace_id: session.workspace_id.clone(),
                primary_thread_id: session.thread_id.clone(),
                temp_path: session.temp_path.clone(),
                display_name: session.display_name.clone(),
                kind,
                mime_type,
                created_by_kind: ArtifactCreatedByKind::User,
                created_by_actor_id: Some(session.owner.principal_id.to_string()),
                binding,
                metadata,
            })
            .await
        {
            Ok(summary) => summary,
            Err(error) => {
                self.artifact_uploads
                    .fail_finalizing(params.upload_id.as_str())
                    .await;
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        format!("failed to persist artifact upload: {error}"),
                    ),
                )
                .await;
                return;
            }
        };

        drop(payload);
        let artifact = summary.artifact.clone();
        self.artifact_uploads
            .complete_success(params.upload_id.as_str(), artifact.clone())
            .await;
        if let Some(thread_id) = session.thread_id.as_deref() {
            self.send_notification_to_thread_subscribers(
                thread_id,
                events::ARTIFACT_CREATED,
                &ArtifactCreatedNotification {
                    workspace_id: session.workspace_id.clone(),
                    artifact: summary.clone(),
                },
            )
            .await;
            self.send_thread_artifacts_changed_to_thread_and_ancestors(
                session.workspace_id.as_str(),
                thread_id,
                vec![artifact.artifact_id.clone()],
                "user_upload",
                now_timestamp_secs(),
            )
            .await;
        }

        let payload = ArtifactUploadFinishResponse {
            upload_id: params.upload_id,
            artifact,
        };
        self.send_artifact_result(
            connection_id,
            request_id,
            &payload,
            methods::ARTIFACT_UPLOAD_FINISH,
        )
        .await;
    }

    pub(in crate::message) async fn artifact_upload_abort(
        &self,
        request_context: &RequestContext,
        authorization: ArtifactUploadAuthorization<'_>,
        request_id: RequestId,
        params: ArtifactUploadAbortParams,
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let workspace_id = match self
            .validate_artifact_workspace(
                connection_id,
                request_id.clone(),
                params.workspace_id,
                methods::ARTIFACT_UPLOAD_ABORT,
            )
            .await
        {
            Ok(workspace_id) => workspace_id,
            Err(error) => {
                self.send_error(connection_id, error).await;
                return;
            }
        };
        let now = now_timestamp_secs();
        let session = match self
            .artifact_uploads
            .lookup_for_owner(
                &owner,
                workspace_id.as_str(),
                params.upload_id.as_str(),
                now,
            )
            .await
        {
            Ok(session) => session,
            Err(error) => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        Some(request_id),
                        INVALID_PARAMS_CODE,
                        format!("artifact upload abort failed: {error:#}"),
                    ),
                )
                .await;
                return;
            }
        };
        if !authorization.permits(
            session.workspace_id.as_str(),
            session.thread_id.as_deref(),
            session.planned_turn_id.as_deref(),
        ) {
            self.send_error(
                connection_id,
                crate::authorization::AuthorizationExternalError::NotFound.response(request_id),
            )
            .await;
            return;
        }
        if let Err(error) = self
            .artifact_uploads
            .abort(
                &owner,
                workspace_id.as_str(),
                params.upload_id.as_str(),
                now,
            )
            .await
        {
            self.send_error(
                connection_id,
                JsonRpcErrorResponse::new(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    format!("artifact upload abort failed: {error:#}"),
                ),
            )
            .await;
            return;
        }
        let payload = ArtifactUploadAbortResponse {
            upload_id: params.upload_id,
            status: "aborted".to_owned(),
        };
        self.send_artifact_result(
            connection_id,
            request_id,
            &payload,
            methods::ARTIFACT_UPLOAD_ABORT,
        )
        .await;
    }

    pub(crate) async fn process_artifact_upload_chunk_frame(
        &self,
        request_context: &RequestContext,
        frame: &[u8],
    ) {
        let connection_id = request_context.connection_id();
        let owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let (header, chunk) = match parse_artifact_upload_chunk_frame(frame) {
            Ok(value) => value,
            Err(error) => {
                warn!(connection_id, error = %format!("{error:#}"), "invalid artifact upload chunk frame");
                return;
            }
        };
        let now = now_timestamp_secs();
        let updated = match self
            .artifact_uploads
            .append_chunk(&owner, &header, chunk, now)
            .await
        {
            Ok(session) => session,
            Err(error) => {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    error = %format!("{error:#}"),
                    "artifact upload chunk rejected"
                );
                return;
            }
        };
        let ack = ArtifactUploadChunkAckNotification {
            workspace_id: updated.workspace_id,
            upload_id: updated.upload_id,
            offset: header.offset,
            len: header.len,
            received_bytes: updated.received_bytes,
            next_offset: updated.received_bytes,
        };
        self.send_notification_to_connections(
            events::ARTIFACT_UPLOAD_CHUNK_ACK,
            &ack,
            vec![connection_id],
        )
        .await;
    }

    pub(in crate::message) async fn validate_artifact_workspace(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        workspace_id: String,
        method: &str,
    ) -> Result<String, JsonRpcErrorResponse> {
        if workspace_id.trim().is_empty() {
            return Err(JsonRpcErrorResponse::new(
                Some(request_id),
                INVALID_PARAMS_CODE,
                format!("`workspace_id` is required for `{method}`"),
            ));
        }
        let workspace_id = self
            .workspace_manager
            .validate_workspace_id(workspace_id.as_str())
            .await
            .map_err(|error| {
                JsonRpcErrorResponse::new(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    format!("workspace unavailable for `{method}`: {error}"),
                )
            })?;
        self.session_manager
            .set_connection_workspace(connection_id, Some(workspace_id.clone()))
            .await;
        Ok(workspace_id)
    }

    async fn revalidate_artifact_upload_terminal(
        &self,
        request_context: &RequestContext,
        session: &ArtifactUploadSession,
    ) -> bool {
        if !self
            .revalidate_artifact_upload_action(
                request_context,
                session,
                crate::authorization::ResourceAction::ArtifactCreateThread,
            )
            .await
        {
            return false;
        }
        if session.thread_id.is_some()
            && !self
                .revalidate_artifact_upload_action(
                    request_context,
                    session,
                    crate::authorization::ResourceAction::ArtifactBindThread,
                )
                .await
        {
            return false;
        }
        true
    }

    async fn revalidate_artifact_upload_action(
        &self,
        request_context: &RequestContext,
        session: &ArtifactUploadSession,
        action: crate::authorization::ResourceAction,
    ) -> bool {
        let service = crate::authorization::AuthorizationService::new();
        let gate = service.authorize_action(
            request_context.principal().kind,
            request_context.role_key(),
            action,
        );
        let resolver = crate::authorization::AuthorizationResolver::new((*self.crud_store).clone());
        let resolution = if let Some(thread_id) = session.thread_id.as_deref() {
            resolver
                .authorize_thread(
                    request_context.principal(),
                    &gate,
                    action,
                    thread_id,
                    Some(session.workspace_id.as_str()),
                )
                .await
                .map(|resolution| match resolution {
                    crate::authorization::ProofResolution::Authorized(_) => Some(true),
                    crate::authorization::ProofResolution::Denied(decision)
                        if matches!(
                            decision,
                            crate::authorization::AuthorizationDecision::Deny {
                                reason:
                                    crate::authorization::DenyReason::MissingAuthoritativeResource,
                                ..
                            }
                        ) =>
                    {
                        None
                    }
                    crate::authorization::ProofResolution::Denied(_) => Some(false),
                })
        } else {
            resolver
                .authorize_workspace(
                    request_context.principal(),
                    &gate,
                    action,
                    session.workspace_id.as_str(),
                )
                .await
                .map(|resolution| match resolution {
                    crate::authorization::ProofResolution::Authorized(_) => Some(true),
                    crate::authorization::ProofResolution::Denied(_) => Some(false),
                })
        };
        match resolution {
            Ok(Some(authorized)) => authorized,
            Ok(None) => {
                self.revalidate_artifact_runtime_draft(request_context, action, session)
                    .await
            }
            Err(_) => false,
        }
    }

    async fn revalidate_artifact_runtime_draft(
        &self,
        request_context: &RequestContext,
        action: crate::authorization::ResourceAction,
        session: &ArtifactUploadSession,
    ) -> bool {
        let Some(thread_id) = session.thread_id.as_deref() else {
            return false;
        };
        matches!(
            self.authorize_runtime_draft_for_request(
                request_context,
                action,
                thread_id,
                Some(session.workspace_id.as_str()),
            )
            .await,
            Ok(Some(_))
        )
    }

    pub(in crate::message) async fn send_artifact_result<T: serde::Serialize>(
        &self,
        connection_id: ConnectionId,
        request_id: RequestId,
        payload: &T,
        label: &str,
    ) {
        let response = match JsonRpcResponse::from_result(request_id, payload) {
            Ok(response) => response,
            Err(error) => {
                self.send_error(
                    connection_id,
                    JsonRpcErrorResponse::new(
                        None,
                        INVALID_REQUEST_CODE,
                        format!("failed to encode {label} response: {error}"),
                    ),
                )
                .await;
                return;
            }
        };
        if let Err(error) = self.send_json(connection_id, &response).await {
            warn!(connection_id, error = %format!("{error:#}"), "failed to send {label} response");
        }
    }
}

pub(in crate::message) fn parse_artifact_upload_chunk_frame(
    frame: &[u8],
) -> Result<(ArtifactUploadChunkHeader, &[u8])> {
    if frame.len() < 8 {
        bail!("artifact upload frame is too short");
    }
    if &frame[0..4] != ARTIFACT_UPLOAD_CHUNK_FRAME_MAGIC {
        bail!("artifact upload frame has invalid magic");
    }
    let header_len = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
    let header_start = 8usize;
    let header_end = header_start.saturating_add(header_len);
    if header_end > frame.len() {
        bail!("artifact upload frame header length exceeds frame length");
    }
    let header =
        serde_json::from_slice::<ArtifactUploadChunkHeader>(&frame[header_start..header_end])
            .context("failed to parse artifact upload frame header")?;
    let chunk = &frame[header_end..];
    if header.len != u64::try_from(chunk.len()).unwrap_or(u64::MAX) {
        bail!("artifact upload frame chunk length mismatch");
    }
    if let Some(expected) = header.chunk_sha256.as_deref() {
        let actual = sha256_bytes(chunk);
        if expected != actual {
            bail!("artifact upload frame chunk sha256 mismatch");
        }
    }
    Ok((header, chunk))
}

fn validate_session_owner(
    session: &ArtifactUploadSession,
    owner: &AuthenticatedTransferOwner,
    workspace_id: &str,
    now: i64,
) -> Result<()> {
    if session.workspace_id != workspace_id || session.owner != *owner {
        bail!("artifact upload not found");
    }
    if session.expires_at <= now {
        bail!("artifact upload expired");
    }
    Ok(())
}

fn append_chunk(path: &Path, chunk: &[u8], offset: u64) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let mut file = fs::OpenOptions::new()
        .write(true)
        .read(true)
        .open(path)
        .with_context(|| format!("failed to open artifact upload payload {}", path.display()))?;
    let metadata = file
        .metadata()
        .with_context(|| format!("failed to stat artifact upload payload {}", path.display()))?;
    if metadata.len() < offset {
        bail!(
            "payload length {} does not match chunk offset {}",
            metadata.len(),
            offset
        );
    }
    if metadata.len() > offset {
        file.set_len(offset)
            .context("failed to truncate artifact upload payload")?;
    }
    file.seek(SeekFrom::Start(offset))
        .context("failed to seek artifact upload payload")?;
    file.write_all(chunk)
        .context("failed to write artifact upload payload")?;
    file.sync_data()
        .context("failed to flush artifact upload payload")?;
    Ok(())
}

fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn sha256_file(path: &Path) -> Result<String> {
    use std::io::Read;

    let mut file =
        fs::File::open(path).with_context(|| format!("failed to open `{}`", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("failed to read `{}`", path.display()))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn is_lower_hex_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn sanitize_file_name(value: &str) -> String {
    let sanitized = value
        .chars()
        .map(|ch| {
            if ch.is_control() || ch == '/' || ch == '\\' {
                '_'
            } else {
                ch
            }
        })
        .collect::<String>();
    let trimmed = sanitized.trim();
    if trimmed.is_empty() {
        "artifact".to_owned()
    } else {
        trimmed.to_owned()
    }
}

fn artifact_upload_source_kind_label(value: ArtifactUploadSourceKind) -> &'static str {
    match value {
        ArtifactUploadSourceKind::UserComposer => "user_composer",
        ArtifactUploadSourceKind::DragDrop => "drag_drop",
        ArtifactUploadSourceKind::Paste => "paste",
        ArtifactUploadSourceKind::Api => "api",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn authenticated_owner(
        connection_id: ConnectionId,
        principal_byte: char,
        session_byte: char,
    ) -> AuthenticatedTransferOwner {
        AuthenticatedTransferOwner {
            principal_id: pioneer_protocol::PrincipalId::new(principal_byte.to_string().repeat(21))
                .expect("principal id"),
            auth_session_id: pioneer_protocol::AuthSessionId::new(
                session_byte.to_string().repeat(21),
            )
            .expect("auth session id"),
            connection_id,
        }
    }

    #[test]
    fn artifact_upload_parse_valid_frame() {
        let chunk = b"hello";
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: "upl_a".to_owned(),
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };
        let header_json = serde_json::to_vec(&header).unwrap();
        let mut frame = Vec::new();
        frame.extend_from_slice(ARTIFACT_UPLOAD_CHUNK_FRAME_MAGIC);
        frame.extend_from_slice(&(header_json.len() as u32).to_be_bytes());
        frame.extend_from_slice(&header_json);
        frame.extend_from_slice(chunk);

        let (parsed, parsed_chunk) = parse_artifact_upload_chunk_frame(&frame).unwrap();

        assert_eq!(parsed, header);
        assert_eq!(parsed_chunk, chunk);
    }

    #[test]
    fn artifact_upload_parse_rejects_sha_mismatch() {
        let chunk = b"hello";
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: "upl_a".to_owned(),
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some("0".repeat(64)),
        };
        let header_json = serde_json::to_vec(&header).unwrap();
        let mut frame = Vec::new();
        frame.extend_from_slice(ARTIFACT_UPLOAD_CHUNK_FRAME_MAGIC);
        frame.extend_from_slice(&(header_json.len() as u32).to_be_bytes());
        frame.extend_from_slice(&header_json);
        frame.extend_from_slice(chunk);

        assert!(parse_artifact_upload_chunk_frame(&frame).is_err());
    }

    fn start_params(
        workspace_id: &str,
        sha256: String,
        size_bytes: u64,
    ) -> ArtifactUploadStartParams {
        ArtifactUploadStartParams {
            workspace_id: workspace_id.to_owned(),
            thread_id: Some("thr_a".to_owned()),
            planned_turn_id: Some("turn_a".to_owned()),
            client_attachment_id: "client_a".to_owned(),
            file_name: "upload.txt".to_owned(),
            mime_type: Some("text/plain".to_owned()),
            size_bytes,
            sha256,
            source_kind: pioneer_protocol::ArtifactUploadSourceKind::UserComposer,
        }
    }

    #[tokio::test]
    async fn artifact_upload_zero_byte_session_finishes_without_chunks() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let session = manager
            .start(7, start_params("ws_a", sha256_bytes(b""), 0), 10)
            .await
            .expect("start empty upload");

        assert_eq!(
            tokio::fs::metadata(session.temp_path.as_path())
                .await
                .expect("empty payload metadata")
                .len(),
            0
        );
        assert!(matches!(
            manager
                .finish(7, "ws_a", session.upload_id.as_str(), 11)
                .await
                .expect("finish empty upload"),
            ArtifactUploadFinishState::Ready(..)
        ));
    }

    #[tokio::test]
    async fn artifact_upload_session_offset_mismatch_fails() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let session = manager
            .start(
                7,
                start_params("ws_a", sha256_bytes(chunk), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: session.upload_id,
            offset: 1,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };

        assert!(manager.append_chunk(7, &header, chunk, 11).await.is_err());
    }

    #[tokio::test]
    async fn artifact_upload_session_is_connection_bound() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let session = manager
            .start(
                7,
                start_params("ws_a", sha256_bytes(chunk), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: session.upload_id,
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };

        assert!(manager.append_chunk(8, &header, chunk, 11).await.is_err());
    }

    #[tokio::test]
    async fn artifact_upload_session_is_principal_and_auth_session_bound() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let owner = authenticated_owner(7, 'P', 'S');
        let session = manager
            .start(
                owner.clone(),
                start_params("ws_a", sha256_bytes(chunk), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: session.upload_id,
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };

        assert!(
            manager
                .append_chunk(authenticated_owner(7, 'Q', 'S'), &header, chunk, 11)
                .await
                .is_err()
        );
        assert!(
            manager
                .append_chunk(authenticated_owner(7, 'P', 'T'), &header, chunk, 11)
                .await
                .is_err()
        );
        assert!(
            manager
                .append_chunk(owner, &header, chunk, 11)
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn artifact_upload_final_sha_mismatch_removes_temp_state() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let session = manager
            .start(
                7,
                start_params("ws_a", "0".repeat(64), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let upload_id = session.upload_id.clone();
        let temp_path = session.temp_path.clone();
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: upload_id.clone(),
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };
        manager
            .append_chunk(7, &header, chunk, 11)
            .await
            .expect("append chunk");

        assert!(manager.finish(7, "ws_a", &upload_id, 12).await.is_err());
        assert!(!temp_path.exists());
        assert!(!manager.sessions.lock().await.contains_key(&upload_id));
    }

    #[tokio::test]
    async fn artifact_upload_finish_is_idempotent_after_completion() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let session = manager
            .start(
                7,
                start_params("ws_a", sha256_bytes(chunk), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let upload_id = session.upload_id.clone();
        let temp_path = session.temp_path.clone();
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: upload_id.clone(),
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };
        let updated = manager
            .append_chunk(7, &header, chunk, 11)
            .await
            .expect("append chunk");
        assert_eq!(updated.received_bytes, chunk.len() as u64);
        assert!(updated.temp_path.exists());

        let first = manager
            .finish(7, "ws_a", upload_id.as_str(), 12)
            .await
            .expect("finish upload");
        assert!(matches!(first, ArtifactUploadFinishState::Ready(..)));
        drop(first);
        assert!(
            manager
                .finish(7, "ws_a", upload_id.as_str(), 13)
                .await
                .is_err(),
            "concurrent finish must not create a second ingestion"
        );

        let artifact = pioneer_protocol::ArtifactRef {
            artifact_id: "art_upload".to_owned(),
            version_id: Some("ver_upload".to_owned()),
            display_name: "upload.txt".to_owned(),
            kind: pioneer_protocol::ArtifactKind::Text,
            mime_type: Some("text/plain".to_owned()),
            size_bytes: Some(chunk.len() as u64),
            sha256: Some(sha256_bytes(chunk)),
            status: pioneer_protocol::ArtifactStatus::Ready,
            preview: None,
        };
        manager
            .complete_success(upload_id.as_str(), artifact.clone())
            .await;
        assert!(!temp_path.exists());

        let retry = manager
            .finish(7, "ws_a", upload_id.as_str(), 14)
            .await
            .expect("completed finish retry");
        assert!(matches!(
            retry,
            ArtifactUploadFinishState::Completed(ref completed)
                if completed.artifact_id == artifact.artifact_id
        ));
    }

    #[tokio::test]
    async fn artifact_upload_connection_close_cleans_temp_files() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let session = manager
            .start(
                7,
                start_params("ws_a", sha256_bytes(chunk), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let upload_id = session.upload_id.clone();
        let temp_path = session.temp_path.clone();
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: upload_id.clone(),
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };
        manager
            .append_chunk(7, &header, chunk, 11)
            .await
            .expect("append chunk");

        manager.abort_connection(7).await;

        assert!(!temp_path.exists());
        assert!(!manager.sessions.lock().await.contains_key(&upload_id));
    }

    #[tokio::test]
    async fn artifact_upload_prunes_expired_sessions_and_temp_files() {
        let temp = tempfile::tempdir().expect("temp dir");
        let manager = ArtifactUploadSessionManager::new(temp.path().join("uploads"));
        let chunk = b"hello";
        let session = manager
            .start(
                7,
                start_params("ws_a", sha256_bytes(chunk), chunk.len() as u64),
                10,
            )
            .await
            .expect("start upload");
        let upload_id = session.upload_id.clone();
        let temp_path = session.temp_path.clone();
        let header = ArtifactUploadChunkHeader {
            workspace_id: "ws_a".to_owned(),
            upload_id: upload_id.clone(),
            offset: 0,
            len: chunk.len() as u64,
            chunk_sha256: Some(sha256_bytes(chunk)),
        };
        manager
            .append_chunk(7, &header, chunk, 11)
            .await
            .expect("append chunk");

        let removed = manager
            .prune_expired(10 + ARTIFACT_UPLOAD_TTL_SECS + 1)
            .await;

        assert_eq!(removed, 1);
        assert!(!temp_path.exists());
        assert!(!manager.sessions.lock().await.contains_key(&upload_id));
    }

    #[tokio::test]
    async fn artifact_upload_finalizer_keeps_payload_through_expiry_and_disconnect() {
        let home = tempfile::tempdir().unwrap();
        let staging = pioneer_artifacts::ArtifactStaging::open(home.path()).unwrap();
        let manager = ArtifactUploadSessionManager::with_staging(staging);
        for disconnect in [true, false] {
            let session = manager
                .start(7, start_params("ws_a", sha256_bytes(b""), 0), 10)
                .await
                .unwrap();
            let pending = manager
                .finish(7, "ws_a", &session.upload_id, 11)
                .await
                .unwrap();
            if disconnect {
                manager.abort_connection(7).await;
            } else {
                assert_eq!(manager.prune_expired(session.expires_at).await, 1);
            }
            assert!(session.temp_path.exists());
            drop(pending);
            assert!(!session.temp_path.exists());
        }
    }

    #[tokio::test]
    async fn artifact_upload_expiry_wakes_for_earlier_deadline_without_another_request() {
        let home = tempfile::tempdir().unwrap();
        let manager = Arc::new(ArtifactUploadSessionManager::new(
            home.path().join("uploads"),
        ));
        let worker = tokio::spawn(manager.clone().run_expiry());
        tokio::task::yield_now().await;
        let now = now_timestamp_secs();
        let live = manager
            .start(7, start_params("ws_a", sha256_bytes(b""), 0), now)
            .await
            .unwrap();
        tokio::task::yield_now().await;
        let expiring = manager
            .start(
                8,
                start_params("ws_b", sha256_bytes(b""), 0),
                now_timestamp_secs() - ARTIFACT_UPLOAD_TTL_SECS + 1,
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while expiring.temp_path.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("expired payload should disappear without a request");
        assert!(live.temp_path.exists());
        manager.abort_connection(7).await;
        assert!(!live.temp_path.exists());
        worker.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn artifact_upload_expiry_has_no_idle_timer() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let home = tempfile::tempdir().unwrap();
        let manager = Arc::new(ArtifactUploadSessionManager::new(
            home.path().join("unused"),
        ));
        let polls = Arc::new(AtomicUsize::new(0));
        let count = polls.clone();
        let mut expiry = Box::pin(manager.run_expiry());
        let worker = tokio::spawn(std::future::poll_fn(move |cx| {
            count.fetch_add(1, Ordering::Relaxed);
            expiry.as_mut().poll(cx)
        }));
        tokio::task::yield_now().await;
        for _ in 0..24 {
            tokio::time::advance(Duration::from_secs(3600)).await;
            tokio::task::yield_now().await;
        }
        assert_eq!(polls.load(Ordering::Relaxed), 1);
        assert!(!home.path().join("unused").exists());
        worker.abort();
    }
}
