use std::collections::BTreeMap;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use chrono::Utc;
use pioneer_crud::{
    ArtifactBindingTargetRecord, ArtifactListFilterRecord, CrudStore, IngestArtifactMetadataRecord,
    NewArtifactBlobRecord,
};
use pioneer_protocol::{
    ArtifactBindingSummary, ArtifactProjectionKind, ArtifactRef, ArtifactStatus, ArtifactSummary,
};
use serde_json::json;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, ReadBuf};

use crate::blob_store::{ArtifactBlobInput, ArtifactBlobStore, ArtifactReadHandle};
use crate::error::{ArtifactError, ArtifactLocalPathRejectionKind, ArtifactResult};
use crate::gc::{
    ArtifactGcPlan, ArtifactGcPolicy, ArtifactGcReport, execute_gc_with_policy, plan_gc_with_policy,
};
use crate::ids::is_lower_hex_sha256;
use crate::mime::{
    MAX_MIME_SNIFF_BYTES, OCTET_STREAM, classify_kind, detect_mime_from_bytes,
    display_name_with_mime_extension, effective_mime_type as choose_effective_mime_type,
    is_safe_visible_name, normalize_mime_type, record_mime_metadata, sanitize_display_name,
};
use crate::models::{
    ArtifactListFilter, ArtifactListPage, BindArtifactRequest, IngestArtifactBytesRequest,
    IngestArtifactTempFileRequest,
};
use crate::projection::{
    ArtifactProjectionRecord, MAX_THUMBNAIL_SOURCE_BYTES, create_inline_projections,
    list_projections, supports_inline_plain_text_projection, supports_thumbnail_projection,
};
use crate::quota::{ArtifactQuotaPolicy, ArtifactWorkspaceUsage};
use crate::security::read_validated_local_file;
use crate::source::{ArtifactSource, IngestArtifactSourceRequest};

#[derive(Clone)]
pub struct ArtifactService {
    pub(crate) store: Arc<CrudStore>,
    pub(crate) blob_store: Arc<dyn ArtifactBlobStore>,
    quota_policy: ArtifactQuotaPolicy,
    gc_policy: ArtifactGcPolicy,
    preview_activity: Arc<tokio::sync::RwLock<()>>,
    preview_released: Arc<tokio::sync::Notify>,
}

/// Drop the actual activity fence before waking maintenance. No SQL in Drop.
pub struct HtmlPreviewActivityGuard {
    guard: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
    released: Arc<tokio::sync::Notify>,
}
impl Drop for HtmlPreviewActivityGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.released.notify_one();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HtmlPreviewMaintenanceOutcome {
    More,
    Idle,
    Deferred,
}

/// Cursors and EOF are one pass: a short traversal stays finished while the
/// others catch up. The next quantum after idle starts a fresh bounded pass.
#[derive(Default)]
pub struct HtmlPreviewMaintenanceProgress {
    previews: pioneer_crud::HtmlPreviewRetentionProgress,
    blobs: String,
    finished: [bool; 2],
    // Earliest GC cutoff observed in this bounded pass. A grace deadline can
    // expire behind the cursor before EOF; it must still trigger a fresh pass.
    gc_cutoff_ms: Option<i64>,
    blob_upper: Option<String>,
    // Each family's error/cancellation survives successful suffix quanta until
    // that family's EOF; unrelated Deferred work must not postpone its rewind.
    retry_debt: [bool; 2],
}

impl HtmlPreviewMaintenanceProgress {
    /// Reopen completed families without destroying an unrelated preparation
    /// still waiting for an activity/read hold. The caller retains invalidation
    /// for unfinished keysets until their captured pass finishes as well.
    pub fn invalidate_completed(&mut self) {
        for family in 0..2 {
            if self.finished[family] {
                self.invalidate_family(family);
            }
        }
    }

    fn invalidate_family(&mut self, family: usize) {
        if family == 0 {
            self.previews = Default::default();
        } else {
            self.blobs.clear();
            self.blob_upper = None;
            self.gc_cutoff_ms = None;
        }
        self.finished[family] = false;
        self.retry_debt[family] = false;
    }
}

/// Domain-owned bounded read used by the agent artifact tool.
///
/// This is intentionally not a JSON-RPC DTO: native clients read artifact
/// content through authenticated HTTP storage routes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactBoundedReadRequest {
    pub workspace_id: String,
    pub artifact_id: String,
    pub version_id: Option<String>,
    pub projection_kind: Option<ArtifactProjectionKind>,
    pub offset: Option<u64>,
    pub max_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactBoundedReadResult {
    pub artifact: ArtifactRef,
    pub offset: u64,
    pub len: u64,
    pub total_size_bytes: u64,
    pub sha256: String,
    pub bytes: Vec<u8>,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArtifactContentKind {
    Original {
        blob_id: String,
    },
    Projection {
        projection_id: String,
        projection_kind: ArtifactProjectionKind,
        blob_id: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactContentSnapshot {
    artifact: ArtifactRef,
    workspace_id: String,
    artifact_id: String,
    artifact_version_id: String,
    content_kind: ArtifactContentKind,
    storage_key: String,
    safe_display_name: String,
    effective_mime_type: String,
    size_bytes: u64,
    sha256: String,
}

impl ArtifactContentSnapshot {
    pub fn artifact(&self) -> &ArtifactRef {
        &self.artifact
    }

    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub fn artifact_id(&self) -> &str {
        &self.artifact_id
    }

    pub fn artifact_version_id(&self) -> &str {
        &self.artifact_version_id
    }

    pub fn content_kind(&self) -> &ArtifactContentKind {
        &self.content_kind
    }

    pub fn safe_display_name(&self) -> &str {
        &self.safe_display_name
    }

    pub fn effective_mime_type(&self) -> &str {
        &self.effective_mime_type
    }

    pub fn size_bytes(&self) -> u64 {
        self.size_bytes
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }
}

#[derive(Debug)]
pub struct ArtifactContentReader {
    reader: tokio::io::Take<ArtifactReadHandle>,
    offset: u64,
    length: u64,
}

impl ArtifactContentReader {
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn remaining(&self) -> u64 {
        self.reader.limit()
    }
}

impl AsyncRead for ArtifactContentReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let remaining_before = self.reader.limit();
        let capacity_before = buffer.remaining();
        let filled_before = buffer.filled().len();
        match Pin::new(&mut self.reader).poll_read(cx, buffer) {
            Poll::Ready(Ok(()))
                if remaining_before > 0
                    && capacity_before > 0
                    && buffer.filled().len() == filled_before =>
            {
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "artifact content ended before the immutable snapshot length",
                )))
            }
            result => result,
        }
    }
}

struct ArtifactReadBlobDescriptor {
    storage_key: String,
    size_bytes: u64,
    sha256: String,
}

impl ArtifactService {
    /// Preserve shared activity/read-hold state while selecting the database
    /// class at an operator/background operation boundary.
    pub fn with_maintenance_access(&self) -> Self {
        let mut service = self.clone();
        service.store = Arc::new(self.store.with_maintenance_access());
        service
    }

    /// Preserve the operator invocation's existing GC policy while sharing the
    /// running owner's store, blob root and preview activity fences.
    pub fn with_gc_policy(&self, policy: ArtifactGcPolicy) -> Self {
        let mut service = self.clone();
        service.gc_policy = policy;
        service
    }

    pub fn new(store: Arc<CrudStore>, blob_store: Arc<dyn ArtifactBlobStore>) -> Self {
        Self {
            store,
            blob_store,
            quota_policy: ArtifactQuotaPolicy::default(),
            gc_policy: ArtifactGcPolicy::default(),
            preview_activity: Default::default(),
            preview_released: Default::default(),
        }
    }

    pub fn new_with_quota(
        store: Arc<CrudStore>,
        blob_store: Arc<dyn ArtifactBlobStore>,
        quota_policy: ArtifactQuotaPolicy,
    ) -> Self {
        Self {
            store,
            blob_store,
            quota_policy,
            gc_policy: ArtifactGcPolicy::default(),
            preview_activity: Default::default(),
            preview_released: Default::default(),
        }
    }

    pub fn new_with_policies(
        store: Arc<CrudStore>,
        blob_store: Arc<dyn ArtifactBlobStore>,
        quota_policy: ArtifactQuotaPolicy,
        gc_policy: ArtifactGcPolicy,
    ) -> Self {
        Self {
            store,
            blob_store,
            quota_policy,
            gc_policy,
            preview_activity: Default::default(),
            preview_released: Default::default(),
        }
    }

    /// In-process execution/delivery complements durable runtime/frozen owners.
    /// Shared by this service and its maintenance owner; never a DB permit.
    pub async fn html_preview_activity(&self) -> HtmlPreviewActivityGuard {
        self.html_preview_activity_signaled().await
    }

    pub async fn html_preview_activity_signaled(&self) -> HtmlPreviewActivityGuard {
        HtmlPreviewActivityGuard {
            guard: Some(self.preview_activity.clone().read_owned().await),
            released: self.preview_released.clone(),
        }
    }

    /// Retained local hint only; durable due discovery remains authoritative.
    pub async fn html_preview_release_notified(&self) {
        self.preview_released.notified().await;
    }

    pub async fn ingest_bytes(
        &self,
        request: IngestArtifactBytesRequest,
    ) -> ArtifactResult<ArtifactSummary> {
        validate_ingest_request(&request)?;
        let request = normalize_ingest_mime(request);
        self.enforce_quota(&request.workspace_id, request.bytes.len() as u64)
            .await?;
        let needs_plain_text_projection = supports_inline_plain_text_projection(
            request.kind,
            request.mime_type.as_deref(),
            request.bytes.len(),
        );
        let needs_thumbnail_projection =
            supports_thumbnail_projection(request.kind, request.mime_type.as_deref())
                && (request.bytes.len() as u64) <= MAX_THUMBNAIL_SOURCE_BYTES;
        let projection_bytes = (!request.bytes.is_empty()
            && (needs_plain_text_projection || needs_thumbnail_projection))
            .then(|| request.bytes.clone());
        self.ingest_blob_input(
            request.clone(),
            ArtifactBlobInput::Bytes(request.bytes.clone()),
            projection_bytes,
        )
        .await
    }

    /// A native output uses the same atomic ownership, quota and retry checks
    /// as other idempotent publications, without tool policy or HTML semantics.
    pub async fn ingest_turn_output(
        &self,
        request: IngestArtifactBytesRequest,
        identity: String,
        policy_generation: u64,
        cancel: tokio_util::sync::CancellationToken,
    ) -> ArtifactResult<ArtifactSummary> {
        validate_ingest_request(&request)?;
        let request = normalize_ingest_mime(request);
        self.quota_policy
            .check_file_size(request.bytes.len() as u64)?;
        let preview = (supports_thumbnail_projection(request.kind, request.mime_type.as_deref())
            && request.bytes.len() as u64 <= MAX_THUMBNAIL_SOURCE_BYTES)
            .then(|| request.bytes.clone());
        let body = ArtifactBlobInput::Bytes(request.bytes.clone());
        self.ingest_blob_input_with_identity(
            request,
            body,
            preview,
            Some(identity),
            Some((policy_generation, cancel)),
        )
        .await
    }

    /// A Gateway-owned identity, never a model-controlled identifier. Retries share
    /// one exact version and binding; different canonical calls remain independent.
    pub async fn ingest_tool_bytes(
        &self,
        request: IngestArtifactBytesRequest,
        identity: String,
        policy_generation: u64,
        cancel: tokio_util::sync::CancellationToken,
    ) -> ArtifactResult<ArtifactSummary> {
        validate_ingest_request(&request)?;
        // Only a first-party HTML execution establishes active document semantics;
        // generic attachments continue to use the existing MIME sniffing boundary.
        let is_html = request.mime_type.as_deref() == Some("text/html")
            && request.created_by_kind == pioneer_protocol::ArtifactCreatedByKind::Tool
            && matches!(
                request.created_by_actor_id.as_deref(),
                Some("html_render" | "html_preview")
            );
        let original_name = request.display_name.clone();
        let mut request = normalize_ingest_mime(request);
        if is_html {
            std::str::from_utf8(&request.bytes).map_err(|_| ArtifactError::InvalidRequest {
                message: "HTML document must be UTF-8".into(),
            })?;
            request.mime_type = Some("text/html".into());
            request.display_name =
                display_name_with_mime_extension(original_name, Some("text/html"));
            request
                .metadata
                .insert("effective_mime_type".into(), serde_json::json!("text/html"));
        }
        self.quota_policy
            .check_file_size(request.bytes.len() as u64)?;
        // Workspace headroom is checked atomically after retry recovery. A stored
        // same-call result remains recoverable when the workspace becomes full.
        self.ingest_blob_input_with_identity(
            request.clone(),
            ArtifactBlobInput::Bytes(request.bytes.clone()),
            None,
            Some(identity),
            Some((policy_generation, cancel)),
        )
        .await
    }

    pub async fn ingest_temp_file(
        &self,
        request: IngestArtifactTempFileRequest,
    ) -> ArtifactResult<ArtifactSummary> {
        validate_workspace_id(&request.workspace_id)?;
        validate_non_empty("display_name", &request.display_name)?;
        let file_metadata = tokio::fs::metadata(&request.temp_path)
            .await
            .map_err(|source| ArtifactError::Io {
                message: format!(
                    "failed to stat temp artifact input {}",
                    request.temp_path.display()
                ),
                source,
            })?;
        let file_size = file_metadata.len();
        if file_size > i64::MAX as u64 {
            return Err(ArtifactError::InvalidRequest {
                message: "artifact temp file exceeds i64 storage limit".to_owned(),
            });
        }
        self.enforce_quota(&request.workspace_id, file_size).await?;
        let detected_mime_type = detect_mime_from_temp_file(&request.temp_path).await?;
        let declared_mime_type = request
            .mime_type
            .as_deref()
            .map(normalize_mime_type)
            .filter(|value| !value.is_empty());
        let effective_mime_type =
            choose_effective_mime_type(declared_mime_type.as_deref(), detected_mime_type.as_str());
        let mut metadata = request.metadata;
        record_mime_metadata(
            &mut metadata,
            declared_mime_type.as_deref(),
            detected_mime_type.as_str(),
            effective_mime_type.as_str(),
        );
        let needs_plain_text_projection = usize::try_from(file_size).ok().is_some_and(|size| {
            supports_inline_plain_text_projection(
                request.kind,
                Some(effective_mime_type.as_str()),
                size,
            )
        });
        let needs_thumbnail_projection =
            supports_thumbnail_projection(request.kind, Some(effective_mime_type.as_str()))
                && file_size <= MAX_THUMBNAIL_SOURCE_BYTES;
        let projection_bytes =
            if file_size > 0 && (needs_plain_text_projection || needs_thumbnail_projection) {
                Some(
                    tokio::fs::read(&request.temp_path)
                        .await
                        .map_err(|source| ArtifactError::Io {
                            message: format!(
                                "failed to read temp artifact input {} for projection",
                                request.temp_path.display()
                            ),
                            source,
                        })?,
                )
            } else {
                None
            };
        let metadata_request = IngestArtifactBytesRequest {
            workspace_id: request.workspace_id,
            primary_thread_id: request.primary_thread_id,
            bytes: Vec::new(),
            display_name: display_name_with_mime_extension(
                request.display_name,
                Some(effective_mime_type.as_str()),
            ),
            kind: request.kind,
            mime_type: Some(effective_mime_type),
            created_by_kind: request.created_by_kind,
            created_by_actor_id: request.created_by_actor_id,
            binding: request.binding,
            metadata,
        };
        self.ingest_blob_input(
            metadata_request,
            ArtifactBlobInput::TempFile {
                path: request.temp_path,
            },
            projection_bytes,
        )
        .await
    }

    async fn ingest_blob_input(
        &self,
        request: IngestArtifactBytesRequest,
        input: ArtifactBlobInput,
        projection_bytes: Option<Vec<u8>>,
    ) -> ArtifactResult<ArtifactSummary> {
        self.ingest_blob_input_with_identity(request, input, projection_bytes, None, None)
            .await
    }

    async fn ingest_blob_input_with_identity(
        &self,
        request: IngestArtifactBytesRequest,
        input: ArtifactBlobInput,
        projection_bytes: Option<Vec<u8>>,
        identity: Option<String>,
        commit_guard: Option<(u64, tokio_util::sync::CancellationToken)>,
    ) -> ArtifactResult<ArtifactSummary> {
        let html_temporary_metadata = if request.created_by_kind
            == pioneer_protocol::ArtifactCreatedByKind::Tool
            && matches!(
                request.created_by_actor_id.as_deref(),
                Some("html_preview" | "html_render")
            )
            && request.metadata.get("htmlTool").is_some_and(|m| {
                ((request.created_by_actor_id.as_deref() == Some("html_preview")
                    && matches!(m["version"].as_u64(), Some(1 | 2))
                    && m["publication"] == false)
                    || (request.created_by_actor_id.as_deref() == Some("html_render")
                        && m["version"] == 1
                        && m["publication"] == true))
                    && m["turnId"].is_string()
                    && m["callId"].is_string()
            }) {
            BTreeMap::from([("htmlToolTemporary".into(), json!(1))])
        } else {
            BTreeMap::new()
        };
        let mutation_guard = self
            .blob_store
            .acquire_mutation_guard(&request.workspace_id)
            .await?;
        // First-party HTML always supplies bytes. Register the content-addressed
        // orphan before filesystem publication: cancellation can then leave only
        // durable, idempotent existing GC work, including a late rename.
        let staged_publication =
            if identity.is_some() && self.blob_store.local_artifact_root().is_some() {
                use sha2::{Digest, Sha256};
                if let ArtifactBlobInput::Bytes(bytes) = &input {
                    let sha = hex::encode(Sha256::digest(bytes));
                    self.store
                        .find_or_create_artifact_blob(NewArtifactBlobRecord {
                            workspace_id: request.workspace_id.clone(),
                            sha256: sha.clone(),
                            size_bytes: bytes.len() as u64,
                            mime_type: request.mime_type.clone(),
                            storage_backend: "local".into(),
                            storage_key: crate::ids::sha256_storage_key(&sha),
                            metadata: html_temporary_metadata.clone(),
                        })
                        .await?;
                    true
                } else {
                    false
                }
            } else {
                false
            };
        let stored_blob = if staged_publication {
            self.blob_store
                .put_bytes_guarded(&request.workspace_id, input, mutation_guard.clone())
                .await?
        } else {
            self.blob_store
                .put_bytes(&request.workspace_id, input)
                .await?
        };

        let ingested = match self
            .store
            .ingest_artifact_metadata_with_identity(
                NewArtifactBlobRecord {
                    workspace_id: request.workspace_id.clone(),
                    sha256: stored_blob.sha256.clone(),
                    size_bytes: stored_blob.size_bytes,
                    mime_type: request.mime_type.clone(),
                    storage_backend: stored_blob.storage_backend.clone(),
                    storage_key: stored_blob.storage_key.clone(),
                    metadata: Default::default(),
                },
                metadata_record_from_ingest(&request),
                request
                    .binding
                    .as_ref()
                    .map(binding_target_record_from_model),
                request.metadata.clone(),
                identity.clone(),
                identity.as_ref().map(|_| {
                    (
                        self.quota_policy.max_workspace_bytes,
                        self.quota_policy.max_files_per_workspace,
                    )
                }),
                commit_guard,
            )
            .await
        {
            Ok(ingested) => ingested,
            Err(error) => {
                let registration_error = ArtifactError::from(error);
                if identity.is_some() {
                    // Another ingestion may have deduplicated this same file while
                    // our owner/quota transaction failed. Do not unlink its bytes.
                    // Register an unbound row for retry/manual GC. Only proven HTML
                    // staging dependencies join automatic preview cleanup.
                    self.store
                        .find_or_create_artifact_blob(NewArtifactBlobRecord {
                            workspace_id: request.workspace_id.clone(),
                            sha256: stored_blob.sha256.clone(),
                            size_bytes: stored_blob.size_bytes,
                            mime_type: request.mime_type.clone(),
                            storage_backend: stored_blob.storage_backend.clone(),
                            storage_key: stored_blob.storage_key.clone(),
                            metadata: html_temporary_metadata.clone(),
                        })
                        .await?;
                } else if self
                    .store
                    .artifact_storage_key_is_unreferenced(
                        &request.workspace_id,
                        &stored_blob.storage_key,
                    )
                    .await?
                {
                    cleanup_stored_blob_after_failed_registration(
                        self.blob_store.as_ref(),
                        request.workspace_id.as_str(),
                        &stored_blob,
                        &registration_error,
                        mutation_guard.clone(),
                    )
                    .await?;
                }
                return Err(registration_error);
            }
        };

        drop(mutation_guard);
        if projection_bytes.is_some() {
            let bytes = projection_bytes.as_deref().unwrap_or(&[]);
            let _ = create_inline_projections(
                self.store.as_ref(),
                self.blob_store.as_ref(),
                &request.workspace_id,
                &ingested.artifact.id,
                &ingested.version.id,
                request.kind,
                request.mime_type.as_deref(),
                bytes,
            )
            .await;
        }
        let summary = self
            .store
            .get_artifact_summary(&request.workspace_id, &ingested.artifact.id, None)
            .await?;
        Ok(summary)
    }

    pub async fn ingest_source(
        &self,
        request: IngestArtifactSourceRequest,
    ) -> ArtifactResult<ArtifactSummary> {
        match request.source {
            ArtifactSource::Bytes(bytes) => {
                let detected_mime_type = detect_mime_from_bytes(
                    bytes.as_slice(),
                    request.display_name.as_deref().map(Path::new),
                );
                let declared_mime_type = request
                    .mime_type
                    .as_deref()
                    .map(normalize_mime_type)
                    .filter(|value| !value.is_empty());
                let effective_mime_type = choose_effective_mime_type(
                    declared_mime_type.as_deref(),
                    detected_mime_type.as_str(),
                );
                let kind = request
                    .kind
                    .unwrap_or_else(|| classify_kind(Some(effective_mime_type.as_str()), None));
                self.ingest_bytes(IngestArtifactBytesRequest {
                    workspace_id: request.workspace_id,
                    primary_thread_id: request.primary_thread_id,
                    bytes,
                    display_name: request
                        .display_name
                        .as_deref()
                        .map(sanitize_display_name)
                        .unwrap_or_else(|| "artifact".to_owned()),
                    kind,
                    mime_type: request.mime_type,
                    created_by_kind: request.created_by_kind,
                    created_by_actor_id: request.created_by_actor_id,
                    binding: request.binding,
                    metadata: request.metadata,
                })
                .await
            }
            ArtifactSource::LocalPath(path) => {
                let policy = request.local_path_policy.ok_or_else(|| {
                    ArtifactError::local_path_rejected(
                        ArtifactLocalPathRejectionKind::InvalidPath,
                        "local path policy is required",
                    )
                })?;
                let local_file = read_validated_local_file(&path, &policy).await?;
                let declared_mime_type = request
                    .mime_type
                    .as_deref()
                    .map(normalize_mime_type)
                    .filter(|value| !value.is_empty());
                let effective_mime_type = choose_effective_mime_type(
                    declared_mime_type.as_deref(),
                    local_file.mime_type.as_str(),
                );
                let mime_type = request.mime_type;
                let kind = request.kind.unwrap_or_else(|| {
                    classify_kind(
                        Some(effective_mime_type.as_str()),
                        Some(local_file.canonical_path.as_path()),
                    )
                });
                let display_name = request
                    .display_name
                    .as_deref()
                    .map(sanitize_display_name)
                    .unwrap_or_else(|| local_file.display_name.clone());
                let mut metadata = request.metadata;
                append_local_path_metadata(&mut metadata, &local_file);

                self.ingest_bytes(IngestArtifactBytesRequest {
                    workspace_id: request.workspace_id,
                    primary_thread_id: request.primary_thread_id,
                    bytes: local_file.bytes,
                    display_name,
                    kind,
                    mime_type,
                    created_by_kind: request.created_by_kind,
                    created_by_actor_id: request.created_by_actor_id,
                    binding: request.binding,
                    metadata,
                })
                .await
            }
        }
    }

    pub async fn bind_artifact(
        &self,
        request: BindArtifactRequest,
    ) -> ArtifactResult<ArtifactBindingSummary> {
        validate_workspace_id(&request.workspace_id)?;
        validate_non_empty("artifact_id", &request.artifact_id)?;
        Ok(self
            .store
            .bind_artifact(
                &request.workspace_id,
                &request.artifact_id,
                request.version_id.as_deref(),
                binding_target_record_from_model(&request.target),
                request.metadata,
            )
            .await?)
    }

    pub async fn get_artifact(
        &self,
        workspace_id: &str,
        artifact_id: &str,
        version_id: Option<&str>,
    ) -> ArtifactResult<ArtifactSummary> {
        validate_workspace_id(workspace_id)?;
        validate_non_empty("artifact_id", artifact_id)?;
        Ok(self
            .store
            .get_artifact_summary(workspace_id, artifact_id, version_id)
            .await?)
    }

    pub async fn list_thread_artifacts(
        &self,
        workspace_id: &str,
        thread_id: &str,
        filter: ArtifactListFilter,
    ) -> ArtifactResult<ArtifactListPage> {
        validate_workspace_id(workspace_id)?;
        validate_non_empty("thread_id", thread_id)?;
        let page = self
            .store
            .list_thread_artifacts(workspace_id, thread_id, list_filter_record(filter))
            .await?;
        Ok(ArtifactListPage {
            items: page.items,
            next_cursor: page.next_cursor,
        })
    }

    pub async fn list_artifacts(
        &self,
        workspace_id: &str,
        filter: ArtifactListFilter,
    ) -> ArtifactResult<ArtifactListPage> {
        validate_workspace_id(workspace_id)?;
        let page = self
            .store
            .list_artifacts(workspace_id, list_filter_record(filter))
            .await?;
        Ok(ArtifactListPage {
            items: page.items,
            next_cursor: page.next_cursor,
        })
    }

    pub async fn workspace_usage(
        &self,
        workspace_id: &str,
    ) -> ArtifactResult<ArtifactWorkspaceUsage> {
        let usage = self.store.artifact_workspace_usage(workspace_id).await?;
        let mut usage = ArtifactWorkspaceUsage {
            workspace_id: usage.workspace_id,
            bytes: usage.bytes,
            files: usage.files,
            warning: None,
        };
        usage.warning = self.quota_policy.workspace_warning(&usage);
        Ok(usage)
    }

    pub async fn list_projections(
        &self,
        workspace_id: &str,
        artifact_id: &str,
        artifact_version_id: Option<&str>,
    ) -> ArtifactResult<Vec<ArtifactProjectionRecord>> {
        list_projections(
            self.store.as_ref(),
            workspace_id,
            artifact_id,
            artifact_version_id,
        )
        .await
    }

    pub async fn gc_dry_run(
        &self,
        workspace_id: &str,
        now_unix_ms: i64,
    ) -> ArtifactResult<ArtifactGcPlan> {
        plan_gc_with_policy(
            self.store.as_ref(),
            Some(self.blob_store.as_ref()),
            workspace_id,
            now_unix_ms,
            self.gc_policy,
        )
        .await
    }

    pub async fn gc_execute(
        &self,
        workspace_id: &str,
        now_unix_ms: i64,
    ) -> ArtifactResult<ArtifactGcReport> {
        execute_gc_with_policy(
            self.store.as_ref(),
            self.blob_store.as_ref(),
            workspace_id,
            now_unix_ms,
            self.gc_policy,
        )
        .await
    }

    /// One existing maintenance quantum: at most one frozen page/preview group
    /// and sixteen physical blob candidates. No request runs a global GC plan.
    pub async fn html_preview_maintenance_quantum(
        &self,
        progress: &mut HtmlPreviewMaintenanceProgress,
    ) -> ArtifactResult<bool> {
        Ok(self.html_preview_maintenance_outcome(progress).await?
            != HtmlPreviewMaintenanceOutcome::Idle)
    }

    pub async fn html_preview_maintenance_deadline(
        &self,
        progress: &HtmlPreviewMaintenanceProgress,
    ) -> ArtifactResult<Option<i64>> {
        let store = self.store.with_maintenance_access();
        let grace =
            i64::try_from(self.gc_policy.grace_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
        let io = store.html_preview_io_deadline().await?;
        let cutoff = progress
            .gc_cutoff_ms
            .ok_or(ArtifactError::ContentInvariant {
                reason: "HTML GC discovery is incomplete",
            })?;
        let gc = store.html_preview_gc_deadline(grace, cutoff).await?;
        Ok(io.into_iter().chain(gc).min())
    }

    pub async fn html_preview_maintenance_outcome(
        &self,
        progress: &mut HtmlPreviewMaintenanceProgress,
    ) -> ArtifactResult<HtmlPreviewMaintenanceOutcome> {
        let result = self.html_preview_maintenance_pass_quantum(progress).await;
        let mut retry = false;
        for family in 0..2 {
            if progress.retry_debt[family] && progress.finished[family] {
                // Rewind only the failed family's completed keyset. Another
                // family's activity/read hold or IO backlog cannot postpone it.
                progress.invalidate_family(family);
                retry = true;
            }
        }
        let blocked_debt = matches!(&result, Ok(HtmlPreviewMaintenanceOutcome::Deferred))
            && progress.retry_debt.iter().any(|debt| *debt);
        if (retry || blocked_debt) && result.is_ok() {
            return Err(anyhow::anyhow!("HTML maintenance family requires retry").into());
        }
        result
    }

    async fn html_preview_maintenance_pass_quantum(
        &self,
        progress: &mut HtmlPreviewMaintenanceProgress,
    ) -> ArtifactResult<HtmlPreviewMaintenanceOutcome> {
        let store = self.store.with_maintenance_access();
        if progress.finished.iter().all(|done| *done) {
            progress.finished = [false; 2];
            progress.gc_cutoff_ms = None;
            progress.blob_upper = None;
        }
        let mut deferred = false;
        let preview_debt = progress.retry_debt[0];
        progress.retry_debt[0] = !progress.finished[0] || preview_debt;
        let preview_result = if progress.finished[0] {
            Ok(false)
        } else {
            match self.preview_activity.clone().try_write_owned() {
                Ok(_activity) => progress.previews.quantum(&store).await,
                Err(_) => {
                    deferred = true;
                    Ok(true)
                }
            }
        };
        if let Ok(more) = &preview_result {
            progress.retry_debt[0] = preview_debt;
            progress.finished[0] = !more;
        }
        let blob_debt = progress.retry_debt[1];
        progress.retry_debt[1] = !progress.finished[1] || blob_debt;
        let blob_result = async {
            let grace_ms =
                i64::try_from(self.gc_policy.grace_secs.saturating_mul(1000)).unwrap_or(i64::MAX);
            let (next, candidates) = if progress.finished[1] {
                (String::new(), Vec::new())
            } else {
                if progress.blob_upper.is_none() {
                    progress.blob_upper = Some(store.html_preview_blob_frontier().await?);
                }
                let cutoff = Utc::now().timestamp_millis().saturating_sub(grace_ms);
                progress.gc_cutoff_ms =
                    Some(progress.gc_cutoff_ms.map_or(cutoff, |old| old.min(cutoff)));
                store
                    .html_preview_gc_blob_page_through(
                        &progress.blobs,
                        cutoff,
                        progress.blob_upper.as_deref().expect("captured frontier"),
                    )
                    .await?
            };
            progress.finished[1] = next.is_empty();
            progress.blobs = next;
            let mut deletion_error = None;
            for (workspace, blob) in candidates {
                // Waiting and filesystem I/O are outside database admission. Every
                // producer of original/projection bytes holds the same local lock
                // until its metadata reference is durable.
                let result = async {
                    let guard = self.blob_store.acquire_mutation_guard(&workspace).await?;
                    if store
                        .artifact_storage_key_is_unreferenced(&workspace, &blob.storage_key)
                        .await?
                    {
                        self.blob_store
                            .delete_unreferenced_guarded(
                                &workspace,
                                &blob.storage_key,
                                guard.clone(),
                            )
                            .await?;
                        store
                            .delete_artifact_blob_row(&workspace, &blob.blob_id)
                            .await?;
                    }
                    Ok::<(), ArtifactError>(())
                }
                .await;
                if let Err(error) = result {
                    deletion_error = Some(error);
                }
            }
            if let Some(error) = deletion_error {
                return Err(error);
            }
            Ok::<(), ArtifactError>(())
        }
        .await;
        if blob_result.is_ok() {
            progress.retry_debt[1] = blob_debt;
        }
        blob_result?;
        preview_result?;
        let runnable = (!progress.finished[0] && !deferred) || !progress.finished[1];
        Ok(if runnable {
            HtmlPreviewMaintenanceOutcome::More
        } else if deferred {
            HtmlPreviewMaintenanceOutcome::Deferred
        } else {
            HtmlPreviewMaintenanceOutcome::Idle
        })
    }

    pub async fn cleanup_claimed_html_preview_copy(
        &self,
        claim: &pioneer_crud::HtmlPreviewIoClaim,
    ) -> ArtifactResult<()> {
        use pioneer_crud::{HtmlPreviewIoOutcome, HtmlPreviewIoSource};
        let store = self.store.with_maintenance_access();
        let outcome = match store.load_html_preview_io_copies(claim).await? {
            HtmlPreviewIoSource::Ready((workspace, previous)) => {
                match self
                    .prepare_html_preview_copy_cleanup(&workspace, &previous)
                    .await
                {
                    Ok(Some(prepared)) => {
                        if store
                            .finish_html_preview_copy_cleanup_claimed(claim, &previous, &prepared)
                            .await?
                        {
                            return Ok(());
                        }
                        HtmlPreviewIoOutcome::Retry
                    }
                    Err(ArtifactError::ContentInvariant { .. }) => HtmlPreviewIoOutcome::Quarantine,
                    Ok(None) | Err(_) => HtmlPreviewIoOutcome::Retry,
                }
            }
            HtmlPreviewIoSource::Retry => HtmlPreviewIoOutcome::Retry,
            HtmlPreviewIoSource::Obsolete => HtmlPreviewIoOutcome::Done,
            HtmlPreviewIoSource::Quarantine => HtmlPreviewIoOutcome::Quarantine,
        };
        let changed = store
            .defer_html_preview_io_work(claim, outcome, Utc::now().timestamp_millis())
            .await?;
        if !changed {
            return Err(anyhow::anyhow!("HTML IO claim fence lost").into());
        }
        Ok(())
    }

    /// Physical preparation only: caller owns source proof and conditional
    /// source+ticket commit. Partial deletion is retried idempotently.
    /// None means this storage backend has no local root, never success.
    pub async fn prepare_html_preview_copy_cleanup(
        &self,
        workspace: &str,
        previous: &str,
    ) -> ArtifactResult<Option<String>> {
        let Some(root) = self.blob_store.local_artifact_root() else {
            return Ok(None);
        };
        let mut metadata: serde_json::Value = serde_json::from_str(previous)
            .map_err(|_| content_invariant("invalid released preview metadata"))?;
        let paths = metadata["htmlTool"]["releasedCopies"]
            .as_array()
            .ok_or_else(|| content_invariant("invalid released preview copy list"))?;
        // Validate the entire list before beginning physical work.
        let paths = paths
            .iter()
            .map(|path| {
                path.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| content_invariant("invalid released preview copy path"))
            })
            .collect::<ArtifactResult<Vec<_>>>()?;
        for path in paths {
            crate::readable_copy::remove_released_preview_copy(&root, workspace, Path::new(&path))
                .await?;
        }
        metadata["htmlTool"]["releasedCopies"] = json!([]);
        serde_json::to_string(&metadata)
            .map(Some)
            .map_err(|_| content_invariant("invalid released preview metadata"))
    }

    pub async fn read_bounded_artifact(
        &self,
        params: ArtifactBoundedReadRequest,
        max_read_bytes: u64,
    ) -> ArtifactResult<ArtifactBoundedReadResult> {
        validate_workspace_id(&params.workspace_id)?;
        validate_non_empty("artifact_id", &params.artifact_id)?;
        let max_read_bytes = max_read_bytes.max(1);
        let summary = self
            .get_artifact(
                params.workspace_id.as_str(),
                params.artifact_id.as_str(),
                params.version_id.as_deref(),
            )
            .await?;
        if summary.artifact.status != ArtifactStatus::Ready {
            return Err(ArtifactError::InvalidRequest {
                message: format!(
                    "artifact `{}` is not ready for read: {:?}",
                    params.artifact_id, summary.artifact.status
                ),
            });
        }

        let blob = self
            .read_blob_descriptor(
                params.workspace_id.as_str(),
                params.artifact_id.as_str(),
                params.version_id.as_deref(),
                params.projection_kind,
            )
            .await?;
        let total_size_bytes = blob.size_bytes;
        let offset = params.offset.unwrap_or(0).min(total_size_bytes);
        let remaining = total_size_bytes.saturating_sub(offset);
        let requested = params.max_bytes.unwrap_or(max_read_bytes).max(1);
        let read_len = remaining.min(requested).min(max_read_bytes);

        let handle = self
            .blob_store
            .open_read(params.workspace_id.as_str(), blob.storage_key.as_str())
            .await?;
        let mut file = handle.into_inner();
        file.seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|source| ArtifactError::Io {
                message: format!("failed to seek artifact `{}`", params.artifact_id),
                source,
            })?;
        let mut bytes = Vec::with_capacity(usize::try_from(read_len).unwrap_or_default());
        file.take(read_len)
            .read_to_end(&mut bytes)
            .await
            .map_err(|source| ArtifactError::Io {
                message: format!("failed to read artifact `{}`", params.artifact_id),
                source,
            })?;
        let len = u64::try_from(bytes.len()).unwrap_or_default();

        Ok(ArtifactBoundedReadResult {
            artifact: summary.artifact,
            offset,
            len,
            total_size_bytes,
            sha256: blob.sha256,
            bytes,
            truncated: offset.saturating_add(len) < total_size_bytes,
        })
    }

    async fn read_blob_descriptor(
        &self,
        workspace_id: &str,
        artifact_id: &str,
        version_id: Option<&str>,
        projection_kind: Option<ArtifactProjectionKind>,
    ) -> ArtifactResult<ArtifactReadBlobDescriptor> {
        if let Some(projection_kind) = projection_kind {
            let blob = self
                .store
                .get_artifact_projection_blob(
                    workspace_id,
                    artifact_id,
                    version_id,
                    projection_kind,
                )
                .await?;
            return Ok(ArtifactReadBlobDescriptor {
                storage_key: blob.storage_key,
                size_bytes: blob.size_bytes,
                sha256: blob.sha256,
            });
        }

        let blob = self
            .store
            .get_artifact_version_blob(workspace_id, artifact_id, version_id)
            .await?;
        Ok(ArtifactReadBlobDescriptor {
            storage_key: blob.storage_key,
            size_bytes: blob.size_bytes,
            sha256: blob.sha256,
        })
    }

    async fn enforce_quota(&self, workspace_id: &str, incoming_bytes: u64) -> ArtifactResult<()> {
        self.quota_policy.check_file_size(incoming_bytes)?;
        let usage = self.workspace_usage(workspace_id).await?;
        self.quota_policy
            .check_workspace_headroom(&usage, incoming_bytes)
    }

    pub async fn exact_content_snapshot(
        &self,
        workspace_id: &str,
        artifact_id: &str,
        artifact_version_id: &str,
    ) -> ArtifactResult<ArtifactContentSnapshot> {
        validate_workspace_id(workspace_id)?;
        validate_non_empty("artifact_id", artifact_id)?;
        validate_non_empty("artifact_version_id", artifact_version_id)?;
        let summary = self
            .get_artifact(workspace_id, artifact_id, Some(artifact_version_id))
            .await?;
        require_ready_exact_artifact(
            &summary.artifact,
            workspace_id,
            artifact_id,
            artifact_version_id,
        )?;
        let blob = self
            .store
            .get_artifact_version_blob(workspace_id, artifact_id, Some(artifact_version_id))
            .await?;

        let snapshot = ArtifactContentSnapshot {
            artifact: summary.artifact.clone(),
            workspace_id: blob.workspace_id,
            artifact_id: blob.artifact_id,
            artifact_version_id: blob.artifact_version_id,
            content_kind: ArtifactContentKind::Original {
                blob_id: blob.blob_id,
            },
            storage_key: blob.storage_key,
            safe_display_name: display_name_with_mime_extension(
                sanitize_display_name(summary.artifact.display_name.as_str()),
                summary.artifact.mime_type.as_deref(),
            ),
            effective_mime_type: normalized_effective_mime(summary.artifact.mime_type.as_deref()),
            size_bytes: blob.size_bytes,
            sha256: blob.sha256,
        };
        validate_content_snapshot(&snapshot)?;
        Ok(snapshot)
    }

    pub async fn exact_projection_snapshot(
        &self,
        workspace_id: &str,
        artifact_id: &str,
        artifact_version_id: &str,
        projection_kind: ArtifactProjectionKind,
    ) -> ArtifactResult<ArtifactContentSnapshot> {
        validate_workspace_id(workspace_id)?;
        validate_non_empty("artifact_id", artifact_id)?;
        validate_non_empty("artifact_version_id", artifact_version_id)?;
        let summary = self
            .get_artifact(workspace_id, artifact_id, Some(artifact_version_id))
            .await?;
        require_ready_exact_artifact(
            &summary.artifact,
            workspace_id,
            artifact_id,
            artifact_version_id,
        )?;
        let blob = self
            .store
            .get_artifact_projection_blob(
                workspace_id,
                artifact_id,
                Some(artifact_version_id),
                projection_kind,
            )
            .await?;
        let effective_mime_type = normalized_effective_mime(blob.mime_type.as_deref());
        let projection_label = match projection_kind {
            ArtifactProjectionKind::PlainText => "plain-text",
            ArtifactProjectionKind::Thumbnail => "thumbnail",
            ArtifactProjectionKind::JsonSummary => "summary",
            ArtifactProjectionKind::PdfText => "pdf-text",
        };
        let safe_display_name = display_name_with_mime_extension(
            sanitize_display_name(
                format!("{}.{}", summary.artifact.display_name, projection_label).as_str(),
            ),
            Some(effective_mime_type.as_str()),
        );
        let snapshot = ArtifactContentSnapshot {
            artifact: summary.artifact,
            workspace_id: blob.workspace_id,
            artifact_id: blob.artifact_id,
            artifact_version_id: blob.artifact_version_id,
            content_kind: ArtifactContentKind::Projection {
                projection_id: blob.projection_id,
                projection_kind: blob.projection_kind,
                blob_id: blob.blob_id,
            },
            storage_key: blob.storage_key,
            safe_display_name,
            effective_mime_type,
            size_bytes: blob.size_bytes,
            sha256: blob.sha256,
        };
        validate_content_snapshot(&snapshot)?;
        Ok(snapshot)
    }

    pub async fn open_content(
        &self,
        snapshot: &ArtifactContentSnapshot,
    ) -> ArtifactResult<ArtifactReadHandle> {
        validate_content_snapshot(snapshot)?;
        let handle = self
            .blob_store
            .open_read(snapshot.workspace_id(), snapshot.storage_key.as_str())
            .await?;
        if handle.storage_key() != snapshot.storage_key
            || handle.size_bytes() != snapshot.size_bytes
        {
            return Err(content_invariant("opened blob metadata mismatch"));
        }
        Ok(handle)
    }

    pub async fn open_content_range(
        &self,
        snapshot: &ArtifactContentSnapshot,
        offset: u64,
        length: u64,
    ) -> ArtifactResult<ArtifactContentReader> {
        let end = offset
            .checked_add(length)
            .ok_or_else(|| content_invariant("content range overflow"))?;
        if offset > snapshot.size_bytes || end > snapshot.size_bytes {
            return Err(ArtifactError::InvalidRequest {
                message: "artifact content range is outside the immutable snapshot".to_owned(),
            });
        }
        let mut handle = self.open_content(snapshot).await?;
        handle
            .seek(std::io::SeekFrom::Start(offset))
            .await
            .map_err(|source| ArtifactError::Io {
                message: "failed to seek immutable artifact content".to_owned(),
                source,
            })?;
        Ok(ArtifactContentReader {
            reader: handle.take(length),
            offset,
            length,
        })
    }

    pub async fn delete_artifact(
        &self,
        workspace_id: &str,
        artifact_id: &str,
    ) -> ArtifactResult<ArtifactStatus> {
        validate_workspace_id(workspace_id)?;
        validate_non_empty("artifact_id", artifact_id)?;
        self.store
            .update_artifact_status(
                workspace_id,
                artifact_id,
                ArtifactStatus::Deleted,
                Some(Utc::now().fixed_offset()),
            )
            .await?;
        Ok(ArtifactStatus::Deleted)
    }

    pub async fn restore_artifact(
        &self,
        workspace_id: &str,
        artifact_id: &str,
    ) -> ArtifactResult<ArtifactStatus> {
        validate_workspace_id(workspace_id)?;
        validate_non_empty("artifact_id", artifact_id)?;
        let summary = self.get_artifact(workspace_id, artifact_id, None).await?;
        if summary.artifact.status != ArtifactStatus::Deleted {
            return Err(ArtifactError::InvalidRequest {
                message: format!(
                    "artifact `{artifact_id}` cannot be restored from {:?}",
                    summary.artifact.status
                ),
            });
        }
        self.store
            .get_artifact_version_blob(
                workspace_id,
                artifact_id,
                summary.artifact.version_id.as_deref(),
            )
            .await?;
        self.store
            .update_artifact_status(workspace_id, artifact_id, ArtifactStatus::Ready, None)
            .await?;
        Ok(ArtifactStatus::Ready)
    }
}

fn require_ready_exact_artifact(
    artifact: &ArtifactRef,
    workspace_id: &str,
    artifact_id: &str,
    artifact_version_id: &str,
) -> ArtifactResult<()> {
    if artifact.status != ArtifactStatus::Ready {
        return Err(ArtifactError::InvalidRequest {
            message: "artifact content is not ready".to_owned(),
        });
    }
    if workspace_id.trim().is_empty()
        || artifact.artifact_id != artifact_id
        || artifact.version_id.as_deref() != Some(artifact_version_id)
    {
        return Err(content_invariant("artifact identity mismatch"));
    }
    Ok(())
}

fn normalized_effective_mime(mime_type: Option<&str>) -> String {
    mime_type
        .map(normalize_mime_type)
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| OCTET_STREAM.to_owned())
}

fn validate_content_snapshot(snapshot: &ArtifactContentSnapshot) -> ArtifactResult<()> {
    if snapshot.workspace_id.trim().is_empty()
        || snapshot.artifact_id.trim().is_empty()
        || snapshot.artifact_version_id.trim().is_empty()
        || snapshot.storage_key.trim().is_empty()
        || snapshot.storage_key.chars().any(char::is_control)
    {
        return Err(content_invariant("content identity metadata is invalid"));
    }
    require_ready_exact_artifact(
        &snapshot.artifact,
        snapshot.workspace_id.as_str(),
        snapshot.artifact_id.as_str(),
        snapshot.artifact_version_id.as_str(),
    )?;
    if !is_lower_hex_sha256(snapshot.sha256.as_str())
        || snapshot.effective_mime_type.trim().is_empty()
        || !is_safe_visible_name(snapshot.safe_display_name.as_str())
    {
        return Err(content_invariant("immutable content metadata is invalid"));
    }
    match &snapshot.content_kind {
        ArtifactContentKind::Original { blob_id } => {
            if blob_id.trim().is_empty()
                || snapshot.artifact.size_bytes != Some(snapshot.size_bytes)
                || snapshot.artifact.sha256.as_deref() != Some(snapshot.sha256.as_str())
            {
                return Err(content_invariant("original content metadata mismatch"));
            }
        }
        ArtifactContentKind::Projection {
            projection_id,
            blob_id,
            ..
        } => {
            if projection_id.trim().is_empty() || blob_id.trim().is_empty() {
                return Err(content_invariant("projection content metadata mismatch"));
            }
        }
    }
    Ok(())
}

fn content_invariant(reason: &'static str) -> ArtifactError {
    ArtifactError::ContentInvariant { reason }
}

fn validate_ingest_request(request: &IngestArtifactBytesRequest) -> ArtifactResult<()> {
    validate_workspace_id(&request.workspace_id)?;
    validate_non_empty("display_name", &request.display_name)?;
    if request.bytes.len() > i64::MAX as usize {
        return Err(ArtifactError::InvalidRequest {
            message: "artifact bytes exceed i64 storage limit".to_owned(),
        });
    }
    Ok(())
}

fn normalize_ingest_mime(mut request: IngestArtifactBytesRequest) -> IngestArtifactBytesRequest {
    let declared_mime_type = request
        .mime_type
        .as_deref()
        .map(normalize_mime_type)
        .filter(|value| !value.is_empty());
    let detected_mime_type = detect_mime_from_bytes(
        request.bytes.as_slice(),
        Some(Path::new(request.display_name.as_str())),
    );
    let effective_mime_type =
        choose_effective_mime_type(declared_mime_type.as_deref(), detected_mime_type.as_str());

    record_mime_metadata(
        &mut request.metadata,
        declared_mime_type.as_deref(),
        detected_mime_type.as_str(),
        effective_mime_type.as_str(),
    );
    request.display_name =
        display_name_with_mime_extension(request.display_name, Some(effective_mime_type.as_str()));
    request.mime_type = Some(effective_mime_type);
    request
}

async fn detect_mime_from_temp_file(path: &Path) -> ArtifactResult<String> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|source| ArtifactError::Io {
            message: format!("failed to open temp artifact input {}", path.display()),
            source,
        })?;
    let mut bytes = Vec::with_capacity(MAX_MIME_SNIFF_BYTES);
    file.take(MAX_MIME_SNIFF_BYTES as u64)
        .read_to_end(&mut bytes)
        .await
        .map_err(|source| ArtifactError::Io {
            message: format!(
                "failed to read temp artifact input {} for MIME detection",
                path.display()
            ),
            source,
        })?;
    Ok(detect_mime_from_bytes(bytes.as_slice(), Some(path)))
}

async fn cleanup_stored_blob_after_failed_registration(
    blob_store: &dyn ArtifactBlobStore,
    workspace_id: &str,
    stored_blob: &crate::blob_store::StoredArtifactBlob,
    registration_error: &ArtifactError,
    mutation_guard: crate::ArtifactBlobMutationGuard,
) -> ArtifactResult<()> {
    if stored_blob.deduplicated {
        return Ok(());
    }

    blob_store
        .delete_unreferenced_guarded(
            workspace_id,
            stored_blob.storage_key.as_str(),
            mutation_guard,
        )
        .await
        .map_err(|cleanup_error| ArtifactError::BlobCleanupFailed {
            storage_key: stored_blob.storage_key.clone(),
            registration_error: registration_error.to_string(),
            cleanup_error: cleanup_error.to_string(),
        })
}

fn validate_workspace_id(workspace_id: &str) -> ArtifactResult<()> {
    validate_non_empty("workspace_id", workspace_id)
}

fn validate_non_empty(field: &str, value: &str) -> ArtifactResult<()> {
    if value.trim().is_empty() {
        return Err(ArtifactError::InvalidRequest {
            message: format!("{field} is required"),
        });
    }
    Ok(())
}

fn append_local_path_metadata(
    metadata: &mut BTreeMap<String, serde_json::Value>,
    local_file: &crate::security::ValidatedLocalFile,
) {
    metadata.insert("source_kind".to_owned(), json!("local_path"));
    metadata.insert(
        "source_file_name".to_owned(),
        json!(local_file.display_name),
    );
    if let Some(original_file_name) = &local_file.original_file_name {
        metadata.insert("original_file_name".to_owned(), json!(original_file_name));
    }
}

fn metadata_record_from_ingest(
    request: &IngestArtifactBytesRequest,
) -> IngestArtifactMetadataRecord {
    IngestArtifactMetadataRecord {
        workspace_id: request.workspace_id.clone(),
        primary_thread_id: request.primary_thread_id.clone(),
        display_name: request.display_name.clone(),
        kind: request.kind,
        mime_type: request.mime_type.clone(),
        created_by_kind: request.created_by_kind,
        created_by_actor_id: request.created_by_actor_id.clone(),
        metadata: request.metadata.clone(),
    }
}

fn binding_target_record_from_model(
    target: &crate::models::ArtifactBindingTarget,
) -> ArtifactBindingTargetRecord {
    ArtifactBindingTargetRecord {
        thread_id: target.thread_id.clone(),
        turn_id: target.turn_id.clone(),
        message_id: target.message_id.clone(),
        turn_item_id: target.turn_item_id.clone(),
        tool_call_id: target.tool_call_id.clone(),
        task_id: target.task_id.clone(),
        task_run_id: target.task_run_id.clone(),
        binding_kind: target.binding_kind,
        direction: target.direction,
        role: target.role,
        item_index: target.item_index,
    }
}

fn list_filter_record(filter: ArtifactListFilter) -> ArtifactListFilterRecord {
    ArtifactListFilterRecord {
        limit: filter.limit,
        cursor: filter.cursor,
        include_deleted: filter.include_deleted,
        kinds: filter.kinds,
        thread_id: filter.thread_id,
        thread_ids: filter.thread_ids,
        authorized_artifact_ids: filter.authorized_artifact_ids,
        created_by_actor_id: filter.created_by_actor_id,
        turn_id: filter.turn_id,
        message_id: filter.message_id,
        task_id: filter.task_id,
        task_run_id: filter.task_run_id,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Cursor;
    use std::io::ErrorKind;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Poll};

    use image::{DynamicImage, ImageFormat, Rgba, RgbaImage};
    use pioneer_crud::{
        ArtifactExternalRefKey, CrudStore, NewArtifactBlobRecord, UpsertArtifactExternalRefRequest,
    };
    use pioneer_postgres_test::{TestDatabase, with_database};
    use pioneer_protocol::{
        ArtifactBindingDirection, ArtifactBindingKind, ArtifactCreatedByKind, ArtifactKind,
        ArtifactProjectionKind, ArtifactProjectionStatus,
    };
    use pioneer_provider::{AttachmentDataSource, InputContentType};
    use sea_orm::ConnectionTrait;

    use super::*;
    use crate::blob_store::{ArtifactReadHandle, StoredArtifactBlob};
    use crate::error::ArtifactQuotaRejectionKind;
    use crate::ids::sha256_storage_key;
    use crate::local_blob_store::LocalArtifactBlobStore;
    use crate::models::{ArtifactBindingTarget, ArtifactListFilter};
    use crate::security::ArtifactLocalPathPolicy;
    use crate::source::{ArtifactSource, IngestArtifactSourceRequest};
    use sha2::{Digest, Sha256};

    async fn scoped_store(database: &TestDatabase) -> Arc<CrudStore> {
        Arc::new(CrudStore::new(
            pioneer_postgres_pools::PostgresDatabase::new(
                database.connect_read_only().await.unwrap(),
                database.connection().clone(),
            ),
        ))
    }

    struct TestHarness {
        service: ArtifactService,
        store: Arc<CrudStore>,
        _temp: tempfile::TempDir,
    }

    async fn setup(database: &TestDatabase) -> TestHarness {
        let db = database.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current) VALUES ('ws_a', 'A', true, false)",
        )
        .await
        .expect("insert workspace A");
        db.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current) VALUES ('ws_b', 'B', true, false)",
        )
        .await
        .expect("insert workspace B");

        let temp = tempfile::tempdir().expect("temp dir");
        let store = scoped_store(database).await;
        let blob_store = Arc::new(LocalArtifactBlobStore::new(temp.path()));
        let service = ArtifactService::new(store.clone(), blob_store);

        TestHarness {
            service,
            store,
            _temp: temp,
        }
    }

    async fn setup_with_quota(
        database: &TestDatabase,
        quota_policy: ArtifactQuotaPolicy,
    ) -> TestHarness {
        let db = database.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current) VALUES ('ws_a', 'A', true, false)",
        )
        .await
        .expect("insert workspace A");
        db.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current) VALUES ('ws_b', 'B', true, false)",
        )
        .await
        .expect("insert workspace B");

        let temp = tempfile::tempdir().expect("temp dir");
        let store = scoped_store(database).await;
        let blob_store = Arc::new(LocalArtifactBlobStore::new(temp.path()));
        let service = ArtifactService::new_with_quota(store.clone(), blob_store, quota_policy);

        TestHarness {
            service,
            store,
            _temp: temp,
        }
    }

    fn target(thread_id: &str, turn_id: &str) -> ArtifactBindingTarget {
        ArtifactBindingTarget {
            thread_id: Some(thread_id.to_owned()),
            turn_id: Some(turn_id.to_owned()),
            message_id: Some(format!("msg_{turn_id}")),
            turn_item_id: None,
            tool_call_id: None,
            task_id: None,
            task_run_id: None,
            binding_kind: ArtifactBindingKind::AgentOutput,
            direction: ArtifactBindingDirection::Output,
            role: None,
            item_index: Some(0),
        }
    }

    fn ingest_request(
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        bytes: &[u8],
        display_name: &str,
    ) -> IngestArtifactBytesRequest {
        IngestArtifactBytesRequest {
            workspace_id: workspace_id.to_owned(),
            primary_thread_id: Some(thread_id.to_owned()),
            bytes: bytes.to_vec(),
            display_name: display_name.to_owned(),
            kind: ArtifactKind::Text,
            mime_type: Some("text/plain".to_owned()),
            created_by_kind: ArtifactCreatedByKind::Agent,
            created_by_actor_id: Some("agent_a".to_owned()),
            binding: Some(target(thread_id, turn_id)),
            metadata: BTreeMap::new(),
        }
    }

    fn local_source_request(
        workspace_id: &str,
        thread_id: &str,
        turn_id: &str,
        path: std::path::PathBuf,
        policy: ArtifactLocalPathPolicy,
    ) -> IngestArtifactSourceRequest {
        IngestArtifactSourceRequest {
            workspace_id: workspace_id.to_owned(),
            primary_thread_id: Some(thread_id.to_owned()),
            source: ArtifactSource::LocalPath(path),
            display_name: None,
            kind: None,
            mime_type: None,
            created_by_kind: ArtifactCreatedByKind::User,
            created_by_actor_id: Some("user_a".to_owned()),
            binding: Some(target(thread_id, turn_id)),
            metadata: BTreeMap::new(),
            local_path_policy: Some(policy),
        }
    }

    #[tokio::test]
    async fn ingest_bytes_creates_blob_artifact_version_and_binding() {
        with_database(async |database| {
            let harness = setup(database).await;

            let summary = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello",
                    "hello.txt",
                ))
                .await
                .expect("ingest bytes");

            assert_eq!(summary.workspace_id, "ws_a");
            assert_eq!(summary.primary_thread_id.as_deref(), Some("thr_a"));
            assert_eq!(summary.artifact.display_name, "hello.txt");
            assert_eq!(summary.artifact.size_bytes, Some(5));
            assert_eq!(summary.bindings.len(), 1);
            assert_eq!(summary.bindings[0].thread_id.as_deref(), Some("thr_a"));

            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_versions(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_bindings(harness.store.as_ref(), "ws_a").await, 1);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn ingest_bytes_adds_mime_extension_to_extensionless_display_name() {
        with_database(async |database| {
            let harness = setup(database).await;
            let image_bytes = test_png_bytes(16, 16);
            let mut request = ingest_request(
                "ws_a",
                "thr_a",
                "turn_a",
                image_bytes.as_slice(),
                "auto.ru_screenshot",
            );
            request.kind = ArtifactKind::Image;
            request.mime_type = Some("image/png".to_owned());

            let summary = harness
                .service
                .ingest_bytes(request)
                .await
                .expect("ingest image");
            let snapshot = harness
                .service
                .exact_content_snapshot(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary
                        .artifact
                        .version_id
                        .as_deref()
                        .expect("exact version"),
                )
                .await
                .expect("content snapshot");

            assert_eq!(summary.artifact.display_name, "auto.ru_screenshot.png");
            assert_eq!(snapshot.safe_display_name(), "auto.ru_screenshot.png");
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn projection_created_for_small_text_artifact() {
        with_database(async |database| {
            let harness = setup(database).await;
            let summary = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello projection",
                    "projection.txt",
                ))
                .await
                .expect("ingest bytes");
            assert!(summary.artifact.preview.is_some());

            let projections = harness
                .service
                .list_projections(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref(),
                )
                .await
                .expect("list projections");

            assert_eq!(projections.len(), 1);
            assert_eq!(projections[0].status, ArtifactProjectionStatus::Ready);
            assert_eq!(
                projections[0].text_content.as_deref(),
                Some("hello projection")
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn projection_failure_does_not_fail_artifact_ingest() {
        with_database(async |database| {
            let harness = setup(database).await;
            let summary = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    &[0xff],
                    "invalid.txt",
                ))
                .await
                .expect("ingest should survive projection failure");

            let projections = harness
                .service
                .list_projections(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref(),
                )
                .await
                .expect("list projections");

            assert_eq!(projections.len(), 1);
            assert_eq!(projections[0].status, ArtifactProjectionStatus::Failed);
            assert_eq!(projections[0].text_content, None);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn projection_regeneration_replaces_existing_projection() {
        with_database(async |database| {
            let harness = setup(database).await;
            let summary = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"first",
                    "projection.txt",
                ))
                .await
                .expect("ingest bytes");
            let artifact_id = summary.artifact.artifact_id.as_str();
            let version_id = summary.artifact.version_id.as_deref().expect("version id");

            crate::projection::create_inline_projections(
                harness.store.as_ref(),
                harness.service.blob_store.as_ref(),
                "ws_a",
                artifact_id,
                version_id,
                ArtifactKind::Text,
                Some("text/plain"),
                b"second",
            )
            .await
            .expect("regenerate projection");
            let projections = harness
                .service
                .list_projections("ws_a", artifact_id, Some(version_id))
                .await
                .expect("list projections");

            assert_eq!(projections.len(), 1);
            assert_eq!(projections[0].text_content.as_deref(), Some("second"));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn thumbnail_projection_is_generated_for_image_artifact() {
        with_database(async |database| {
            let harness = setup(database).await;
            let image_bytes = test_png_bytes(800, 600);
            let mut request = ingest_request(
                "ws_a",
                "thr_a",
                "turn_a",
                image_bytes.as_slice(),
                "image.png",
            );
            request.kind = ArtifactKind::Image;
            request.mime_type = Some("image/png".to_owned());

            let summary = harness
                .service
                .ingest_bytes(request)
                .await
                .expect("ingest image");
            let projections = harness
                .service
                .list_projections(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref(),
                )
                .await
                .expect("list projections");

            assert_eq!(projections.len(), 1);
            assert_eq!(
                projections[0].projection_kind,
                ArtifactProjectionKind::Thumbnail
            );
            assert_eq!(projections[0].status, ArtifactProjectionStatus::Ready);
            assert!(projections[0].blob_id.is_some());
            assert_eq!(projections[0].text_content, None);
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 2);

            let projection_snapshot = harness
                .service
                .exact_projection_snapshot(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref().expect("version"),
                    ArtifactProjectionKind::Thumbnail,
                )
                .await
                .expect("exact projection snapshot");
            assert_eq!(projection_snapshot.effective_mime_type(), "image/png");
            assert!(matches!(
                projection_snapshot.content_kind(),
                ArtifactContentKind::Projection {
                    projection_kind: ArtifactProjectionKind::Thumbnail,
                    ..
                }
            ));
            let mut projection_reader = harness
                .service
                .open_content_range(&projection_snapshot, 0, projection_snapshot.size_bytes())
                .await
                .expect("open projection stream");
            let mut projection_bytes = Vec::new();
            projection_reader
                .read_to_end(&mut projection_bytes)
                .await
                .expect("stream projection");
            assert_eq!(
                projection_bytes.len() as u64,
                projection_snapshot.size_bytes()
            );

            let preview = summary.artifact.preview.expect("thumbnail preview");
            assert_eq!(preview.projection_kind, ArtifactProjectionKind::Thumbnail);
            assert_eq!(preview.status, ArtifactProjectionStatus::Ready);
            assert!(preview.blob_id.is_some());
            assert_eq!(preview.mime_type.as_deref(), Some("image/png"));
            assert!(preview.size_bytes.is_some_and(|size| size > 0));
            assert!(preview.sha256.is_some());

            let thumbnail_read = harness
                .service
                .read_bounded_artifact(
                    ArtifactBoundedReadRequest {
                        workspace_id: "ws_a".to_owned(),
                        artifact_id: summary.artifact.artifact_id.clone(),
                        version_id: summary.artifact.version_id.clone(),
                        projection_kind: Some(ArtifactProjectionKind::Thumbnail),
                        offset: Some(0),
                        max_bytes: Some(512 * 1024),
                    },
                    512 * 1024,
                )
                .await
                .expect("read thumbnail projection");
            assert_eq!(
                thumbnail_read.total_size_bytes,
                preview.size_bytes.expect("preview size")
            );
            assert_eq!(thumbnail_read.sha256, preview.sha256.expect("preview sha"));
            assert!(!thumbnail_read.bytes.is_empty());
            assert!(!thumbnail_read.truncated);

            let usage = harness
                .service
                .workspace_usage("ws_a")
                .await
                .expect("workspace usage");
            assert_eq!(usage.files, 2);

            let gc_plan = harness
                .service
                .gc_dry_run("ws_a", i64::MAX)
                .await
                .expect("gc dry run");
            assert!(gc_plan.orphan_blobs.is_empty());
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn failed_and_pending_thumbnail_projections_are_not_exposed_as_preview() {
        with_database(async |database| {
            let harness = setup(database).await;
            let mut request = ingest_request(
                "ws_a",
                "thr_a",
                "turn_a",
                b"\xff\x00not-a-real-png",
                "image.png",
            );
            request.kind = ArtifactKind::Image;
            request.mime_type = Some("image/png".to_owned());

            let summary = harness
                .service
                .ingest_bytes(request)
                .await
                .expect("ingest image");
            let projections = harness
                .service
                .list_projections(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref(),
                )
                .await
                .expect("list projections");

            assert_eq!(projections.len(), 1);
            assert_eq!(projections[0].status, ArtifactProjectionStatus::Failed);
            assert!(summary.artifact.preview.is_none());

            harness
                .store
                .replace_artifact_projection(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref().expect("version id"),
                    ArtifactProjectionKind::Thumbnail,
                    ArtifactProjectionStatus::Pending,
                    None,
                    std::collections::BTreeMap::new(),
                )
                .await
                .expect("insert pending projection");

            let refreshed = harness
                .service
                .get_artifact(
                    "ws_a",
                    summary.artifact.artifact_id.as_str(),
                    summary.artifact.version_id.as_deref(),
                )
                .await
                .expect("get refreshed artifact");
            assert!(refreshed.artifact.preview.is_none());
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn mime_detection_overrides_declared_mime_and_records_metadata() {
        with_database(async |database| {
            let harness = setup(database).await;
            let image_bytes = test_png_bytes(16, 16);
            let mut request = ingest_request(
                "ws_a",
                "thr_a",
                "turn_a",
                image_bytes.as_slice(),
                "mismatch.txt",
            );
            request.kind = ArtifactKind::Image;
            request.mime_type = Some("text/plain; charset=utf-8".to_owned());

            let summary = harness
                .service
                .ingest_bytes(request)
                .await
                .expect("ingest bytes");

            assert_eq!(summary.artifact.mime_type.as_deref(), Some("image/png"));
            assert_eq!(
                metadata_str(&summary, "declared_mime_type"),
                Some("text/plain")
            );
            assert_eq!(
                metadata_str(&summary, "detected_mime_type"),
                Some("image/png")
            );
            assert_eq!(
                metadata_str(&summary, "effective_mime_type"),
                Some("image/png")
            );
            assert_eq!(
                summary
                    .metadata
                    .get("declared_detected_mime_mismatch")
                    .and_then(|value| value.as_bool()),
                Some(true)
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    fn test_png_bytes(width: u32, height: u32) -> Vec<u8> {
        let image = RgbaImage::from_fn(width, height, |x, y| {
            Rgba([(x % 251) as u8, (y % 241) as u8, ((x + y) % 239) as u8, 255])
        });
        let mut cursor = Cursor::new(Vec::new());
        DynamicImage::ImageRgba8(image)
            .write_to(&mut cursor, ImageFormat::Png)
            .expect("encode test png");
        cursor.into_inner()
    }

    #[tokio::test]
    async fn quota_rejects_workspace_over_limit_per_workspace() {
        with_database(async |database| {
            let harness = setup_with_quota(
                database,
                ArtifactQuotaPolicy {
                    max_workspace_bytes: 8,
                    max_file_bytes: 8,
                    max_files_per_workspace: 10,
                    warn_at_percent: 80,
                },
            )
            .await;
            harness
                .service
                .ingest_bytes(ingest_request("ws_a", "thr_a", "turn_a", b"12345", "a.txt"))
                .await
                .expect("first ingest");

            let error = harness
                .service
                .ingest_bytes(ingest_request("ws_a", "thr_a", "turn_b", b"1234", "b.txt"))
                .await
                .expect_err("workspace quota should reject");

            assert!(matches!(
                error,
                ArtifactError::QuotaExceeded {
                    kind: ArtifactQuotaRejectionKind::WorkspaceBytesExceeded,
                    ..
                }
            ));
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_versions(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_bindings(harness.store.as_ref(), "ws_a").await, 1);
            harness
                .service
                .ingest_bytes(ingest_request("ws_b", "thr_b", "turn_b", b"1234", "b.txt"))
                .await
                .expect("other workspace has separate quota");
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn quota_rejects_file_over_limit_before_blob_write() {
        with_database(async |database| {
            let harness = setup_with_quota(
                database,
                ArtifactQuotaPolicy {
                    max_workspace_bytes: 64,
                    max_file_bytes: 3,
                    max_files_per_workspace: 10,
                    warn_at_percent: 80,
                },
            )
            .await;

            let error = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"1234",
                    "too-large.txt",
                ))
                .await
                .expect_err("file quota should reject");

            assert!(matches!(
                error,
                ArtifactError::QuotaExceeded {
                    kind: ArtifactQuotaRejectionKind::FileTooLarge,
                    ..
                }
            ));
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_versions(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_bindings(harness.store.as_ref(), "ws_a").await, 0);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn quota_rejects_temp_file_over_limit() {
        with_database(async |database| {
            let harness = setup_with_quota(
                database,
                ArtifactQuotaPolicy {
                    max_workspace_bytes: 64,
                    max_file_bytes: 3,
                    max_files_per_workspace: 10,
                    warn_at_percent: 80,
                },
            )
            .await;
            let path = harness._temp.path().join("too-large.txt");
            tokio::fs::write(&path, b"1234")
                .await
                .expect("write temp input");

            let error = harness
                .service
                .ingest_temp_file(IngestArtifactTempFileRequest {
                    workspace_id: "ws_a".to_owned(),
                    primary_thread_id: Some("thr_a".to_owned()),
                    temp_path: path,
                    display_name: "too-large.txt".to_owned(),
                    kind: ArtifactKind::Text,
                    mime_type: Some("text/plain".to_owned()),
                    created_by_kind: ArtifactCreatedByKind::User,
                    created_by_actor_id: Some("user_a".to_owned()),
                    binding: Some(target("thr_a", "turn_a")),
                    metadata: BTreeMap::new(),
                })
                .await
                .expect_err("temp file quota should reject");

            assert!(matches!(
                error,
                ArtifactError::QuotaExceeded {
                    kind: ArtifactQuotaRejectionKind::FileTooLarge,
                    ..
                }
            ));
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_versions(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_bindings(harness.store.as_ref(), "ws_a").await, 0);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn registration_blob_write_failure_leaves_no_db_rows() {
        with_database(async |database| {
        let db = database.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current) VALUES ('ws_a', 'A', true, false)",
        )
        .await
        .expect("insert workspace A");
        let store = scoped_store(database).await;
        let service = ArtifactService::new(store.clone(), Arc::new(FailingPutBlobStore));

        let error = service
            .ingest_bytes(ingest_request(
                "ws_a", "thr_a", "turn_a", b"fail", "fail.txt",
            ))
            .await
            .expect_err("blob store failure should fail registration");

        assert!(matches!(error, ArtifactError::Io { .. }));
        assert_eq!(count_blobs(store.as_ref(), "ws_a").await, 0);
        assert_eq!(count_artifacts(store.as_ref(), "ws_a").await, 0);
        assert_eq!(count_versions(store.as_ref(), "ws_a").await, 0);
        assert_eq!(count_bindings(store.as_ref(), "ws_a").await, 0);
            Ok(())
        }).await.unwrap();
    }

    #[tokio::test]
    async fn registration_cleanup_failure_reports_failure_without_visible_rows() {
        with_database(async |database| {
        let db = database.connection();
        db.execute_unprepared(
            "INSERT INTO workspace (id, name, is_active, is_current) VALUES ('ws_a', 'A', true, false)",
        )
        .await
        .expect("insert workspace A");
        db.execute_unprepared(
            "CREATE FUNCTION fail_artifact_blob_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced blob metadata failure'; END; $$; CREATE TRIGGER fail_artifact_blob_insert BEFORE INSERT ON artifact_blob FOR EACH ROW EXECUTE FUNCTION fail_artifact_blob_insert()",
        )
        .await
        .expect("create failure trigger");
        let store = scoped_store(database).await;
        let service = ArtifactService::new(
            store.clone(),
            Arc::new(CleanupFailingBlobStore {
                stored: stored_blob_for(b"cleanup fails"),
            }),
        );

        let error = service
            .ingest_bytes(ingest_request(
                "ws_a",
                "thr_a",
                "turn_a",
                b"cleanup fails",
                "cleanup-fails.txt",
            ))
            .await
            .expect_err("cleanup failure should fail registration");

        assert!(matches!(error, ArtifactError::BlobCleanupFailed { .. }));
        assert_eq!(count_blobs(store.as_ref(), "ws_a").await, 0);
        assert_eq!(count_artifacts(store.as_ref(), "ws_a").await, 0);
        assert_eq!(count_versions(store.as_ref(), "ws_a").await, 0);
        assert_eq!(count_bindings(store.as_ref(), "ws_a").await, 0);
            Ok(())
        }).await.unwrap();
    }

    #[tokio::test]
    async fn gc_dry_run_reports_orphan_and_execute_deletes_only_orphan() {
        with_database(async |database| {
            let harness = setup(database).await;
            let referenced = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"referenced",
                    "referenced.txt",
                ))
                .await
                .expect("referenced ingest");
            harness
                .store
                .upsert_artifact_external_ref(UpsertArtifactExternalRefRequest {
                    key: ArtifactExternalRefKey {
                        workspace_id: "ws_a".to_owned(),
                        artifact_id: referenced.artifact.artifact_id.clone(),
                        artifact_version_id: referenced.artifact.version_id.clone(),
                        provider: "openai".to_owned(),
                        model_family: Some("gpt-test".to_owned()),
                        transport_kind: "upload".to_owned(),
                    },
                    external_id: "file-expired".to_owned(),
                    external_uri: None,
                    expires_at_unix_ms: Some(500),
                    metadata: BTreeMap::new(),
                })
                .await
                .expect("insert expired external ref");
            let orphan_sha = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
            harness
                .store
                .insert_test_artifact_blob(
                    NewArtifactBlobRecord {
                        workspace_id: "ws_a".to_owned(),
                        sha256: orphan_sha.to_owned(),
                        size_bytes: 7,
                        mime_type: Some("text/plain".to_owned()),
                        storage_backend: "local".to_owned(),
                        storage_key: format!("sha256/01/23/{orphan_sha}"),
                        metadata: BTreeMap::new(),
                    },
                    0,
                    "orphan_blob".to_owned(),
                )
                .await
                .expect("insert orphan blob");

            let plan = harness
                .service
                .gc_dry_run("ws_a", 200_000_000)
                .await
                .expect("gc dry run");

            assert_eq!(plan.orphan_blobs.len(), 1);
            assert_eq!(plan.expired_external_refs, 1);
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 2);

            let report = harness
                .service
                .gc_execute("ws_a", 200_000_000)
                .await
                .expect("gc execute");

            assert_eq!(report.deleted_blobs, 1);
            assert_eq!(report.pruned_external_refs, 1);
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn gc_dry_run_keeps_orphan_inside_grace_period() {
        with_database(async |database| {
            let harness = setup(database).await;
            let orphan_sha = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
            harness
                .store
                .insert_test_artifact_blob(
                    NewArtifactBlobRecord {
                        workspace_id: "ws_a".to_owned(),
                        sha256: orphan_sha.to_owned(),
                        size_bytes: 7,
                        mime_type: Some("text/plain".to_owned()),
                        storage_backend: "local".to_owned(),
                        storage_key: format!("sha256/ab/cd/{orphan_sha}"),
                        metadata: BTreeMap::new(),
                    },
                    0,
                    "young_orphan_blob".to_owned(),
                )
                .await
                .expect("insert orphan blob");

            let plan = harness
                .service
                .gc_dry_run("ws_a", 1_000)
                .await
                .expect("gc dry run");

            assert!(plan.orphan_blobs.is_empty());
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn list_by_thread_returns_artifact_summary() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello",
                    "hello.txt",
                ))
                .await
                .expect("ingest bytes");

            let page = harness
                .service
                .list_thread_artifacts("ws_a", "thr_a", ArtifactListFilter::default())
                .await
                .expect("list artifacts");

            assert_eq!(page.items.len(), 1);
            assert_eq!(
                page.items[0].artifact.artifact_id,
                created.artifact.artifact_id
            );
            assert_eq!(page.next_cursor, None);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn list_thread_artifacts_paginates_with_cursor() {
        with_database(async |database| {
            let harness = setup(database).await;
            for index in 0..3 {
                harness
                    .service
                    .ingest_bytes(ingest_request(
                        "ws_a",
                        "thr_a",
                        format!("turn_{index}").as_str(),
                        format!("artifact {index}").as_bytes(),
                        format!("artifact-{index}.txt").as_str(),
                    ))
                    .await
                    .expect("ingest bytes");
            }

            let first_page = harness
                .service
                .list_thread_artifacts(
                    "ws_a",
                    "thr_a",
                    ArtifactListFilter {
                        limit: Some(2),
                        ..ArtifactListFilter::default()
                    },
                )
                .await
                .expect("list first page");
            let cursor = first_page.next_cursor.clone().expect("next cursor");
            let second_page = harness
                .service
                .list_thread_artifacts(
                    "ws_a",
                    "thr_a",
                    ArtifactListFilter {
                        limit: Some(2),
                        cursor: Some(cursor),
                        ..ArtifactListFilter::default()
                    },
                )
                .await
                .expect("list second page");

            assert_eq!(first_page.items.len(), 2);
            assert_eq!(second_page.items.len(), 1);
            assert_eq!(second_page.next_cursor, None);
            let first_ids = first_page
                .items
                .iter()
                .map(|summary| summary.artifact.artifact_id.as_str())
                .collect::<Vec<_>>();
            assert!(
                !first_ids.contains(&second_page.items[0].artifact.artifact_id.as_str()),
                "second page repeated an artifact from the first page"
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn same_bytes_same_workspace_reuse_artifact_blob() {
        with_database(async |database| {
            let harness = setup(database).await;

            harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a", "thr_a", "turn_a", b"same", "one.txt",
                ))
                .await
                .expect("first ingest");
            harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a", "thr_b", "turn_b", b"same", "two.txt",
                ))
                .await
                .expect("second ingest");

            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 2);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn same_bytes_different_workspace_create_separate_blobs() {
        with_database(async |database| {
            let harness = setup(database).await;

            harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a", "thr_a", "turn_a", b"same", "one.txt",
                ))
                .await
                .expect("first ingest");
            harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_b", "thr_b", "turn_b", b"same", "two.txt",
                ))
                .await
                .expect("second ingest");

            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_b").await, 1);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn get_artifact_with_wrong_workspace_is_not_found() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello",
                    "hello.txt",
                ))
                .await
                .expect("ingest bytes");

            let error = harness
                .service
                .get_artifact("ws_b", &created.artifact.artifact_id, None)
                .await
                .expect_err("wrong workspace should not resolve artifact");

            assert!(matches!(error, ArtifactError::NotFound { .. }));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn exact_content_snapshot_streams_a_bounded_range() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello download",
                    "download.txt",
                ))
                .await
                .expect("ingest bytes");

            let content = harness
                .service
                .exact_content_snapshot(
                    "ws_a",
                    created.artifact.artifact_id.as_str(),
                    created
                        .artifact
                        .version_id
                        .as_deref()
                        .expect("exact version"),
                )
                .await
                .expect("exact content snapshot");
            let mut reader = harness
                .service
                .open_content_range(&content, 6, "download".len() as u64)
                .await
                .expect("open bounded content range");
            let mut streamed = Vec::new();
            reader
                .read_to_end(&mut streamed)
                .await
                .expect("stream bounded range");
            assert_eq!(streamed, b"download");
            assert_eq!(reader.remaining(), 0);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn content_open_fails_closed_for_missing_mismatch_and_short_read() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"immutable bytes",
                    "immutable.txt",
                ))
                .await
                .expect("ingest bytes");
            let snapshot = harness
                .service
                .exact_content_snapshot(
                    "ws_a",
                    created.artifact.artifact_id.as_str(),
                    created.artifact.version_id.as_deref().expect("version"),
                )
                .await
                .expect("snapshot");

            let missing = ArtifactService::new(
                harness.store.clone(),
                Arc::new(FakeReadBlobStore {
                    storage_key: snapshot.storage_key.clone(),
                    mode: FakeReadMode::Missing,
                }),
            );
            assert!(matches!(
                missing.open_content(&snapshot).await,
                Err(ArtifactError::ReadMissingBlob { .. })
            ));

            let mismatched = ArtifactService::new(
                harness.store.clone(),
                Arc::new(FakeReadBlobStore {
                    storage_key: snapshot.storage_key.clone(),
                    mode: FakeReadMode::Bytes {
                        bytes: b"immutable bytes".to_vec(),
                        advertised_size: snapshot.size_bytes(),
                        storage_key_override: Some("opaque-mismatched-key".to_owned()),
                    },
                }),
            );
            assert!(matches!(
                mismatched.open_content(&snapshot).await,
                Err(ArtifactError::ContentInvariant { .. })
            ));

            let short = ArtifactService::new(
                harness.store.clone(),
                Arc::new(FakeReadBlobStore {
                    storage_key: snapshot.storage_key.clone(),
                    mode: FakeReadMode::Bytes {
                        bytes: b"short".to_vec(),
                        advertised_size: snapshot.size_bytes(),
                        storage_key_override: None,
                    },
                }),
            );
            let mut reader = short
                .open_content_range(&snapshot, 0, snapshot.size_bytes())
                .await
                .expect("metadata permits open");
            let mut bytes = Vec::new();
            let error = reader
                .read_to_end(&mut bytes)
                .await
                .expect_err("short immutable content must fail");
            assert_eq!(error.kind(), ErrorKind::UnexpectedEof);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn dropping_bounded_reader_cancels_backend_without_materializing_content() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"x",
                    "pending.txt",
                ))
                .await
                .expect("ingest bytes");
            let snapshot = harness
                .service
                .exact_content_snapshot(
                    "ws_a",
                    created.artifact.artifact_id.as_str(),
                    created.artifact.version_id.as_deref().expect("version"),
                )
                .await
                .expect("snapshot");
            let dropped = Arc::new(AtomicBool::new(false));
            let service = ArtifactService::new(
                harness.store.clone(),
                Arc::new(FakeReadBlobStore {
                    storage_key: snapshot.storage_key.clone(),
                    mode: FakeReadMode::Pending {
                        dropped: dropped.clone(),
                    },
                }),
            );

            let reader = service
                .open_content_range(&snapshot, 0, 1)
                .await
                .expect("open pending reader");
            assert!(!dropped.load(Ordering::SeqCst));
            drop(reader);
            assert!(dropped.load(Ordering::SeqCst));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn large_logical_content_range_has_constant_allocation() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"seed",
                    "large.bin",
                ))
                .await
                .expect("ingest seed");
            let mut snapshot = harness
                .service
                .exact_content_snapshot(
                    "ws_a",
                    created.artifact.artifact_id.as_str(),
                    created.artifact.version_id.as_deref().expect("version"),
                )
                .await
                .expect("snapshot");
            let logical_size = 8_u64 * 1024 * 1024 * 1024 * 1024;
            snapshot.size_bytes = logical_size;
            snapshot.artifact.size_bytes = Some(logical_size);
            let service = ArtifactService::new(
                harness.store.clone(),
                Arc::new(FakeReadBlobStore {
                    storage_key: snapshot.storage_key.clone(),
                    mode: FakeReadMode::LogicalZeros {
                        size_bytes: logical_size,
                    },
                }),
            );

            let mut reader = service
                .open_content_range(&snapshot, logical_size - 32, 32)
                .await
                .expect("open tail range");
            let mut bytes = Vec::new();
            reader
                .read_to_end(&mut bytes)
                .await
                .expect("read logical tail");
            assert_eq!(bytes, vec![0; 32]);
            assert_eq!(reader.length(), 32);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn resolve_provider_attachment_materializes_blob_path_with_metadata() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello provider",
                    "provider.txt",
                ))
                .await
                .expect("ingest bytes");

            let resolved = harness
                .service
                .resolve_provider_attachment(
                    "ws_a",
                    created.artifact.artifact_id.as_str(),
                    created.artifact.version_id.as_deref(),
                )
                .await
                .expect("resolve provider attachment");

            assert_eq!(resolved.content_type, InputContentType::File);
            assert_eq!(resolved.attachment.name.as_deref(), Some("provider.txt"));
            assert_eq!(resolved.attachment.mime_type, "text/plain");
            assert_eq!(resolved.attachment.size_bytes, Some(14));
            assert_eq!(resolved.attachment.sha256, created.artifact.sha256);
            let artifact_context = resolved
                .attachment
                .artifact
                .as_ref()
                .expect("artifact context should be attached");
            assert_eq!(artifact_context.workspace_id, "ws_a");
            assert_eq!(artifact_context.artifact_id, created.artifact.artifact_id);
            assert_eq!(
                artifact_context.artifact_version_id,
                created.artifact.version_id
            );
            let AttachmentDataSource::Path { path } = &resolved.attachment.source else {
                panic!("expected materialized path attachment");
            };
            assert_ne!(path, "provider.txt");
            assert_eq!(
                tokio::fs::read(path).await.expect("read materialized file"),
                b"hello provider"
            );
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn resolve_provider_attachment_missing_artifact_is_not_found() {
        with_database(async |database| {
            let harness = setup(database).await;

            let error = harness
                .service
                .resolve_provider_attachment("ws_a", "artifact_missing", None)
                .await
                .expect_err("missing artifact should not resolve");

            assert!(matches!(error, ArtifactError::NotFound { .. }));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn bind_existing_artifact_adds_binding_without_duplicating_blob() {
        with_database(async |database| {
            let harness = setup(database).await;
            let created = harness
                .service
                .ingest_bytes(ingest_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    b"hello",
                    "hello.txt",
                ))
                .await
                .expect("ingest bytes");

            let binding = harness
                .service
                .bind_artifact(BindArtifactRequest {
                    workspace_id: "ws_a".to_owned(),
                    artifact_id: created.artifact.artifact_id.clone(),
                    version_id: None,
                    target: target("thr_a", "turn_b"),
                    metadata: BTreeMap::new(),
                })
                .await
                .expect("bind artifact");

            assert_eq!(binding.turn_id.as_deref(), Some("turn_b"));
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_bindings(harness.store.as_ref(), "ws_a").await, 2);

            let summary = harness
                .service
                .get_artifact("ws_a", &created.artifact.artifact_id, None)
                .await
                .expect("get artifact");
            assert_eq!(summary.bindings.len(), 2);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_path_inside_allowed_root_ingests_successfully() {
        with_database(async |database| {
            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");
            let file = root.join("report.txt");
            tokio::fs::write(&file, b"local text")
                .await
                .expect("write local file");

            let summary = harness
                .service
                .ingest_source(local_source_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    file,
                    ArtifactLocalPathPolicy::new(vec![root]),
                ))
                .await
                .expect("ingest local path");

            assert_eq!(summary.artifact.display_name, "report.txt");
            assert_eq!(summary.artifact.kind, ArtifactKind::Text);
            assert_eq!(summary.artifact.mime_type.as_deref(), Some("text/plain"));
            assert_eq!(summary.bindings.len(), 1);
            assert_eq!(summary.bindings[0].turn_id.as_deref(), Some("turn_a"));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_path_outside_allowed_root_is_rejected() {
        with_database(async |database| {
            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");
            let outside = harness._temp.path().join("outside.txt");
            tokio::fs::write(&outside, b"outside")
                .await
                .expect("write outside file");

            let error = harness
                .service
                .ingest_source(local_source_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    outside,
                    ArtifactLocalPathPolicy::new(vec![root]),
                ))
                .await
                .expect_err("outside path should be rejected");

            assert!(matches!(error, ArtifactError::LocalPathRejected { .. }));
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 0);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_path_traversal_is_rejected() {
        with_database(async |database| {
            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");
            let outside = harness._temp.path().join("outside.txt");
            tokio::fs::write(&outside, b"outside")
                .await
                .expect("write outside file");
            let traversal = root.join("../outside.txt");

            let error = harness
                .service
                .ingest_source(local_source_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    traversal,
                    ArtifactLocalPathPolicy::new(vec![root]),
                ))
                .await
                .expect_err("traversal path should be rejected");

            assert!(matches!(error, ArtifactError::LocalPathRejected { .. }));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_path_symlink_inside_root_pointing_outside_is_rejected() {
        with_database(async |database| {
            use std::os::unix::fs::symlink;

            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");
            let outside = harness._temp.path().join("outside.txt");
            tokio::fs::write(&outside, b"outside")
                .await
                .expect("write outside file");
            let link = root.join("linked.txt");
            symlink(&outside, &link).expect("create symlink");

            let error = harness
                .service
                .ingest_source(local_source_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    link,
                    ArtifactLocalPathPolicy::new(vec![root]),
                ))
                .await
                .expect_err("symlink should be rejected");

            assert!(matches!(error, ArtifactError::LocalPathRejected { .. }));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_path_directory_is_rejected() {
        with_database(async |database| {
            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");

            let error = harness
                .service
                .ingest_source(local_source_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    root.clone(),
                    ArtifactLocalPathPolicy::new(vec![root]),
                ))
                .await
                .expect_err("directory should be rejected");

            assert!(matches!(error, ArtifactError::LocalPathRejected { .. }));
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_path_oversized_file_is_rejected_before_commit() {
        with_database(async |database| {
            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");
            let file = root.join("big.bin");
            tokio::fs::write(&file, b"12345")
                .await
                .expect("write local file");
            let mut policy = ArtifactLocalPathPolicy::new(vec![root]);
            policy.max_file_bytes = 4;

            let error = harness
                .service
                .ingest_source(local_source_request(
                    "ws_a", "thr_a", "turn_a", file, policy,
                ))
                .await
                .expect_err("oversized path should be rejected");

            assert!(matches!(error, ArtifactError::LocalPathRejected { .. }));
            assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 0);
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 0);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn local_path_same_file_in_two_workspaces_stays_workspace_scoped() {
        with_database(async |database| {
            let harness = setup(database).await;
            let root = harness._temp.path().join("allowed");
            tokio::fs::create_dir_all(&root).await.expect("create root");
            let file = root.join("shared.txt");
            tokio::fs::write(&file, b"shared")
                .await
                .expect("write local file");

            harness
                .service
                .ingest_source(local_source_request(
                    "ws_a",
                    "thr_a",
                    "turn_a",
                    file.clone(),
                    ArtifactLocalPathPolicy::new(vec![root.clone()]),
                ))
                .await
                .expect("ingest workspace A");
            harness
                .service
                .ingest_source(local_source_request(
                    "ws_b",
                    "thr_b",
                    "turn_b",
                    file,
                    ArtifactLocalPathPolicy::new(vec![root]),
                ))
                .await
                .expect("ingest workspace B");

            assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 1);
            assert_eq!(count_blobs(harness.store.as_ref(), "ws_b").await, 1);
            Ok(())
        })
        .await
        .unwrap();
    }

    async fn count_blobs(store: &CrudStore, workspace_id: &str) -> u64 {
        store
            .count_artifact_blobs_by_workspace(workspace_id)
            .await
            .expect("count blobs")
    }

    async fn count_artifacts(store: &CrudStore, workspace_id: &str) -> u64 {
        store
            .count_artifacts_by_workspace(workspace_id)
            .await
            .expect("count artifacts")
    }

    async fn count_versions(store: &CrudStore, workspace_id: &str) -> u64 {
        store
            .count_artifact_versions_by_workspace(workspace_id)
            .await
            .expect("count versions")
    }

    async fn count_bindings(store: &CrudStore, workspace_id: &str) -> u64 {
        store
            .count_artifact_bindings_by_workspace(workspace_id)
            .await
            .expect("count bindings")
    }

    fn metadata_str<'a>(summary: &'a ArtifactSummary, key: &str) -> Option<&'a str> {
        summary.metadata.get(key).and_then(|value| value.as_str())
    }

    fn stored_blob_for(bytes: &[u8]) -> StoredArtifactBlob {
        let sha256 = sha256_hex(bytes);
        StoredArtifactBlob {
            sha256: sha256.clone(),
            size_bytes: bytes.len() as u64,
            storage_backend: "local".to_owned(),
            storage_key: sha256_storage_key(sha256.as_str()),
            deduplicated: false,
        }
    }

    fn storage_key_for(bytes: &[u8]) -> String {
        sha256_storage_key(sha256_hex(bytes).as_str())
    }

    fn sha256_hex(bytes: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(bytes);
        hex::encode(hasher.finalize())
    }

    #[derive(Debug, Clone)]
    enum FakeReadMode {
        Bytes {
            bytes: Vec<u8>,
            advertised_size: u64,
            storage_key_override: Option<String>,
        },
        Missing,
        Pending {
            dropped: Arc<AtomicBool>,
        },
        LogicalZeros {
            size_bytes: u64,
        },
    }

    #[derive(Debug)]
    struct FakeReadBlobStore {
        storage_key: String,
        mode: FakeReadMode,
    }

    #[async_trait::async_trait]
    impl ArtifactBlobStore for FakeReadBlobStore {
        async fn put_bytes(
            &self,
            _workspace_id: &str,
            _input: ArtifactBlobInput,
        ) -> ArtifactResult<StoredArtifactBlob> {
            Err(ArtifactError::Io {
                message: "fake read store is read-only".to_owned(),
                source: ErrorKind::Unsupported.into(),
            })
        }

        async fn open_read(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
        ) -> ArtifactResult<ArtifactReadHandle> {
            match &self.mode {
                FakeReadMode::Bytes {
                    bytes,
                    advertised_size,
                    storage_key_override,
                } => Ok(ArtifactReadHandle::new(
                    MemoryReader::new(bytes.clone()),
                    storage_key_override
                        .clone()
                        .unwrap_or_else(|| self.storage_key.clone()),
                    *advertised_size,
                )),
                FakeReadMode::Missing => Err(ArtifactError::ReadMissingBlob {
                    storage_key: self.storage_key.clone(),
                }),
                FakeReadMode::Pending { dropped } => Ok(ArtifactReadHandle::new(
                    PendingReader {
                        dropped: dropped.clone(),
                    },
                    self.storage_key.clone(),
                    1,
                )),
                FakeReadMode::LogicalZeros { size_bytes } => Ok(ArtifactReadHandle::new(
                    LogicalZeroReader::new(*size_bytes),
                    self.storage_key.clone(),
                    *size_bytes,
                )),
            }
        }

        async fn delete_unreferenced(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
        ) -> ArtifactResult<()> {
            Ok(())
        }

        async fn materialize_readable_copy(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
            _safe_name: &str,
        ) -> ArtifactResult<std::path::PathBuf> {
            Err(ArtifactError::ReadMissingBlob {
                storage_key: self.storage_key.clone(),
            })
        }
    }

    #[derive(Debug)]
    struct MemoryReader {
        bytes: Vec<u8>,
        position: u64,
    }

    impl MemoryReader {
        fn new(bytes: Vec<u8>) -> Self {
            Self { bytes, position: 0 }
        }
    }

    impl AsyncRead for MemoryReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let start = usize::try_from(self.position).unwrap_or(usize::MAX);
            if start >= self.bytes.len() {
                return Poll::Ready(Ok(()));
            }
            let read = buffer.remaining().min(self.bytes.len() - start);
            buffer.put_slice(&self.bytes[start..start + read]);
            self.position = self.position.saturating_add(read as u64);
            Poll::Ready(Ok(()))
        }
    }

    impl tokio::io::AsyncSeek for MemoryReader {
        fn start_seek(
            mut self: Pin<&mut Self>,
            position: std::io::SeekFrom,
        ) -> std::io::Result<()> {
            self.position = resolve_fake_seek(self.bytes.len() as u64, self.position, position)?;
            Ok(())
        }

        fn poll_complete(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<u64>> {
            Poll::Ready(Ok(self.position))
        }
    }

    #[derive(Debug)]
    struct LogicalZeroReader {
        size_bytes: u64,
        position: u64,
    }

    impl LogicalZeroReader {
        fn new(size_bytes: u64) -> Self {
            Self {
                size_bytes,
                position: 0,
            }
        }
    }

    impl AsyncRead for LogicalZeroReader {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let remaining = self.size_bytes.saturating_sub(self.position);
            let read = buffer
                .remaining()
                .min(usize::try_from(remaining).unwrap_or(usize::MAX));
            if read > 0 {
                buffer.initialize_unfilled_to(read).fill(0);
                buffer.advance(read);
                self.position = self.position.saturating_add(read as u64);
            }
            Poll::Ready(Ok(()))
        }
    }

    impl tokio::io::AsyncSeek for LogicalZeroReader {
        fn start_seek(
            mut self: Pin<&mut Self>,
            position: std::io::SeekFrom,
        ) -> std::io::Result<()> {
            self.position = resolve_fake_seek(self.size_bytes, self.position, position)?;
            Ok(())
        }

        fn poll_complete(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<u64>> {
            Poll::Ready(Ok(self.position))
        }
    }

    #[derive(Debug)]
    struct PendingReader {
        dropped: Arc<AtomicBool>,
    }

    impl Drop for PendingReader {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl AsyncRead for PendingReader {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buffer: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            Poll::Pending
        }
    }

    impl tokio::io::AsyncSeek for PendingReader {
        fn start_seek(self: Pin<&mut Self>, _position: std::io::SeekFrom) -> std::io::Result<()> {
            Ok(())
        }

        fn poll_complete(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<u64>> {
            Poll::Ready(Ok(0))
        }
    }

    fn resolve_fake_seek(
        size_bytes: u64,
        current: u64,
        position: std::io::SeekFrom,
    ) -> std::io::Result<u64> {
        let target = match position {
            std::io::SeekFrom::Start(offset) => i128::from(offset),
            std::io::SeekFrom::Current(offset) => i128::from(current) + i128::from(offset),
            std::io::SeekFrom::End(offset) => i128::from(size_bytes) + i128::from(offset),
        };
        if !(0..=i128::from(u64::MAX)).contains(&target) {
            return Err(ErrorKind::InvalidInput.into());
        }
        Ok(target as u64)
    }

    #[derive(Debug)]
    struct FailingPutBlobStore;

    #[async_trait::async_trait]
    impl ArtifactBlobStore for FailingPutBlobStore {
        async fn put_bytes(
            &self,
            _workspace_id: &str,
            _input: ArtifactBlobInput,
        ) -> ArtifactResult<StoredArtifactBlob> {
            Err(ArtifactError::Io {
                message: "forced blob write failure".to_owned(),
                source: ErrorKind::Other.into(),
            })
        }

        async fn open_read(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
        ) -> ArtifactResult<ArtifactReadHandle> {
            Err(ArtifactError::ReadMissingBlob {
                storage_key: "missing".to_owned(),
            })
        }

        async fn delete_unreferenced(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
        ) -> ArtifactResult<()> {
            Ok(())
        }

        async fn materialize_readable_copy(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
            _safe_name: &str,
        ) -> ArtifactResult<std::path::PathBuf> {
            Err(ArtifactError::ReadMissingBlob {
                storage_key: "missing".to_owned(),
            })
        }
    }

    #[derive(Debug)]
    struct CleanupFailingBlobStore {
        stored: StoredArtifactBlob,
    }

    #[async_trait::async_trait]
    impl ArtifactBlobStore for CleanupFailingBlobStore {
        async fn put_bytes(
            &self,
            _workspace_id: &str,
            _input: ArtifactBlobInput,
        ) -> ArtifactResult<StoredArtifactBlob> {
            Ok(self.stored.clone())
        }

        async fn open_read(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
        ) -> ArtifactResult<ArtifactReadHandle> {
            Err(ArtifactError::ReadMissingBlob {
                storage_key: self.stored.storage_key.clone(),
            })
        }

        async fn delete_unreferenced(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
        ) -> ArtifactResult<()> {
            Err(ArtifactError::Io {
                message: "forced cleanup failure".to_owned(),
                source: ErrorKind::Other.into(),
            })
        }

        async fn materialize_readable_copy(
            &self,
            _workspace_id: &str,
            _storage_key: &str,
            _safe_name: &str,
        ) -> ArtifactResult<std::path::PathBuf> {
            Err(ArtifactError::ReadMissingBlob {
                storage_key: self.stored.storage_key.clone(),
            })
        }
    }

    include!("html_preview_retention_tests.rs");

    async fn update_artifact_status(store: &CrudStore, artifact_id: &str, status: &str) {
        store
            .update_test_artifact_status(artifact_id, status)
            .await
            .expect("update artifact status");
    }

    #[tokio::test]
    async fn resolve_provider_attachment_rejects_unavailable_artifact_states() {
        for (status, rejection_message) in [
            ("deleted", "deleted artifact should be rejected"),
            ("quarantined", "quarantined artifact should be rejected"),
        ] {
            with_database(async |database| {
                let harness = setup(database).await;
                let created = harness
                    .service
                    .ingest_bytes(ingest_request(
                        "ws_a",
                        "thr_a",
                        "turn_a",
                        b"hello provider",
                        "provider.txt",
                    ))
                    .await
                    .expect("ingest bytes");
                update_artifact_status(
                    harness.store.as_ref(),
                    &created.artifact.artifact_id,
                    status,
                )
                .await;

                let error = harness
                    .service
                    .resolve_provider_attachment(
                        "ws_a",
                        created.artifact.artifact_id.as_str(),
                        None,
                    )
                    .await
                    .expect_err(rejection_message);

                assert!(
                    matches!(error, ArtifactError::InvalidRequest { .. }),
                    "{status}: {error:?}"
                );
                Ok(())
            })
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn registration_database_faults_roll_back_graph_and_clean_blob() {
        for (trigger, bytes, display_name, registration_failure, cleanup_failure) in [
            (
                "CREATE FUNCTION fail_artifact_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced artifact failure'; END; $$; CREATE TRIGGER fail_artifact_insert BEFORE INSERT ON artifact FOR EACH ROW EXECUTE FUNCTION fail_artifact_insert()",
                b"blob already written".as_slice(),
                "cleanup.txt",
                "DB failure should fail registration",
                "blob should be cleaned up after DB failure",
            ),
            (
                "CREATE FUNCTION fail_artifact_binding_insert() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'forced binding failure'; END; $$; CREATE TRIGGER fail_artifact_binding_insert BEFORE INSERT ON artifact_binding FOR EACH ROW EXECUTE FUNCTION fail_artifact_binding_insert()",
                b"binding failure".as_slice(),
                "binding.txt",
                "binding failure should fail registration",
                "blob should be cleaned up after binding rollback",
            ),
        ] {
            with_database(async |database| {
                let harness = setup(database).await;
                harness
                    .store
                    .database_connection()
                    .execute_unprepared(trigger)
                    .await
                    .expect("create failure trigger");
                let request = ingest_request("ws_a", "thr_a", "turn_a", bytes, display_name);
                let storage_key = storage_key_for(bytes);
                let blob_path = LocalArtifactBlobStore::new(harness._temp.path())
                    .blob_path("ws_a", storage_key.as_str())
                    .expect("blob path");

                let error = harness
                    .service
                    .ingest_bytes(request)
                    .await
                    .expect_err(registration_failure);

                assert!(matches!(error, ArtifactError::Database { .. }));
                assert_eq!(count_blobs(harness.store.as_ref(), "ws_a").await, 0);
                assert_eq!(count_artifacts(harness.store.as_ref(), "ws_a").await, 0);
                assert_eq!(count_versions(harness.store.as_ref(), "ws_a").await, 0);
                assert_eq!(count_bindings(harness.store.as_ref(), "ws_a").await, 0);
                assert!(!blob_path.exists(), "{cleanup_failure}");
                Ok(())
            })
            .await
            .unwrap();
        }
    }
}
