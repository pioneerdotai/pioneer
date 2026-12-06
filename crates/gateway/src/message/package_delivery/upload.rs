use super::*;
use crate::message::skills::*;
use anyhow::{Context, Result, anyhow, bail};
use flate2::read::{GzDecoder, MultiGzDecoder};
use pioneer_app_contract::archive::{
    ArchivePaths, IMPLICIT_DIRECTORY_MODE, normalize_path, validate_mode,
};
use pioneer_crud::SkillUploadSessionRecord;
use pioneer_observability::app_startup::{TimedIo, measure, measure_bytes, profile};
use pioneer_protocol::{
    SkillArchiveFormat, SkillUploadPurpose, SkillsUploadAbortParams, SkillsUploadAbortResponse,
    SkillsUploadChunkAckNotification, SkillsUploadChunkHeader, SkillsUploadFinishParams,
    SkillsUploadFinishResponse, SkillsUploadStartParams, SkillsUploadStartResponse,
};
use ring::digest::{self, Context as Sha256};
use serde_json::json;
use std::collections::HashSet;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::time::UNIX_EPOCH;
use tar::Archive;

pub(in crate::message) const SKILL_UPLOAD_CHUNK_FRAME_MAGIC: &[u8; 4] = b"PSU1";
const UPLOAD_STATUS_RECEIVING: &str = "receiving";
const UPLOAD_STATUS_FINALIZED: &str = "finalized";
const UPLOAD_STATUS_CONSUMED: &str = "consumed";
const UPLOAD_STATUS_ABORTED: &str = "aborted";
const UPLOAD_STATUS_EXPIRED: &str = "expired";

type AppPreviewSlot = Arc<tokio::sync::Mutex<Option<crate::message::packages::PreparedAppUpload>>>;

pub(in crate::message) struct SkillUploadOwner {
    pub(in crate::message) owner: AuthenticatedTransferOwner,
    archive_space: Option<Arc<crate::message::apps::storage::DiskReservation>>,
    app_preview: AppPreviewSlot,
}

#[cfg(test)]
impl From<AuthenticatedTransferOwner> for SkillUploadOwner {
    fn from(owner: AuthenticatedTransferOwner) -> Self {
        Self {
            owner,
            archive_space: None,
            app_preview: Default::default(),
        }
    }
}

pub(crate) struct MaterializedSkillSource {
    pub source_dir: PathBuf,
    pub cleanup_root: PathBuf,
    pub upload: SkillUploadSessionRecord,
    pub(in crate::message) package_limits: pioneer_packages::Limits,
    pub(in crate::message) archive_snapshot: Option<pioneer_packages::Snapshot>,
    pub(in crate::message) indexed_archive: bool,
    _index_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    pub(in crate::message) cleanup: Arc<super::TemporaryDirectory>,
    pub(in crate::message) publication_space:
        Option<crate::message::apps::storage::DiskReservation>,
}

#[derive(Debug, Clone)]
pub(in crate::message) struct SkillPackMemberSource {
    pub pack_member_key: String,
    pub source_dir: PathBuf,
}

#[derive(Debug, Clone)]
pub(in crate::message) struct ValidatedSkillPackRoot {
    pub pack_name: String,
    pub members: Vec<SkillPackMemberSource>,
}

fn normalize_materialized_skill_frontmatter(source_dir: &Path) -> Result<()> {
    let skill_file = source_dir.join("SKILL.md");
    let raw = fs::read_to_string(skill_file.as_path())
        .with_context(|| format!("failed to read `{}`", skill_file.display()))?;
    let Some(normalized) =
        pioneer_skills::normalize_skill_markdown_plain_description(raw.as_str())?
    else {
        return Ok(());
    };
    fs::write(skill_file.as_path(), normalized)
        .with_context(|| format!("failed to normalize `{}`", skill_file.display()))?;
    Ok(())
}

impl MessageProcessor {
    pub(crate) async fn skills_upload_start(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: SkillsUploadStartParams,
    ) {
        let connection_id = request_context.connection_id();
        let authenticated_owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let workspace_id = match self
            .validate_skills_workspace(
                connection_id,
                request_id.clone(),
                params.workspace_id,
                methods::SKILLS_UPLOAD_START,
            )
            .await
        {
            Ok(workspace_id) => workspace_id,
            Err(error) => {
                self.send_error(connection_id, error).await;
                return;
            }
        };

        let mut context = self.package_delivery_context();
        if params.purpose == SkillUploadPurpose::App {
            context = context.for_package(pioneer_protocol::PackageKind::App);
        }
        self.cleanup_stale_skill_uploads(now_timestamp_secs()).await;

        if !matches!(params.archive_format, SkillArchiveFormat::TarGz) {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_UPLOAD_INVALID_REQUEST,
                    "unsupported skill archive format",
                    json!({"archive_format": params.archive_format.as_str()}),
                ),
            )
            .await;
            return;
        }

        if params.compressed_size_bytes == 0
            || params.compressed_size_bytes
                > u64::try_from(context.max_upload_compressed_bytes).unwrap_or(u64::MAX)
        {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_UPLOAD_SIZE_LIMIT,
                    "upload compressed size exceeds configured limit",
                    json!({
                        "compressed_size_bytes": params.compressed_size_bytes,
                        "max_compressed_size_bytes": context.max_upload_compressed_bytes,
                    }),
                ),
            )
            .await;
            return;
        }

        if let Some(uncompressed_hint) = params.uncompressed_size_hint_bytes
            && uncompressed_hint
                > u64::try_from(context.max_upload_uncompressed_bytes).unwrap_or(u64::MAX)
        {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_UPLOAD_SIZE_LIMIT,
                    "upload uncompressed size hint exceeds configured limit",
                    json!({
                        "uncompressed_size_hint_bytes": uncompressed_hint,
                        "max_uncompressed_size_bytes": context.max_upload_uncompressed_bytes,
                    }),
                ),
            )
            .await;
            return;
        }

        if !is_lower_hex_sha256(params.sha256.as_str()) {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_UPLOAD_INVALID_REQUEST,
                    "sha256 must be a lowercase hex SHA-256 digest",
                    json!({"sha256": params.sha256}),
                ),
            )
            .await;
            return;
        }

        let upload_id = pioneer_protocol::generate_id(21);
        let now = now_timestamp_secs();
        let expires_at = now.saturating_add(i64::try_from(context.upload_ttl_secs).unwrap_or(3600));
        let workspace_upload_dir = context
            .upload_root
            .join(sanitize_workspace_id_component(workspace_id.as_str()));
        let upload_dir = workspace_upload_dir.join(upload_id.as_str());
        let payload_path = upload_dir.join("payload.tar.gz");

        let deadline = (params.purpose == SkillUploadPurpose::App)
            .then(|| request_context.deadline_after(pioneer_protocol::SKILLS_UPLOAD_START_TIMEOUT));
        let reserved = async {
            let Some(deadline) = deadline else {
                return Ok::<_, anyhow::Error>((None, None));
            };
            use crate::message::apps::storage::wait_for_disk;
            let space = Arc::new(
                wait_for_disk(deadline, || {
                    let storage = self.app_storage.clone();
                    let path = upload_dir.clone();
                    let compressed = params.compressed_size_bytes;
                    async move {
                        super::prepare(move || storage.reserve_upload_archive(&path, compressed))
                            .await?
                    }
                })
                .await?,
            );
            let write = tokio::time::timeout_at(
                deadline,
                self.wait_archive_write(&space, &upload_dir, None),
            )
            .await
            .context("apps.install_busy")??;
            anyhow::ensure!(tokio::time::Instant::now() < deadline, "apps.install_busy");
            Ok((Some(space), Some(write)))
        }
        .await;
        let (archive_space, archive_write) = match reserved {
            Ok(reserved) => reserved,
            Err(error) => {
                self.send_error(
                    connection_id,
                    crate::message::packages::plugin_error(
                        &request_id,
                        crate::message::apps::storage::AppStorage::error_code(&error),
                    ),
                )
                .await;
                return;
            }
        };
        let control_signal = self
            .crud_store
            .database_connection()
            .work_signal("gateway.control");
        let staging = upload_dir.clone();
        let create_directory = super::prepare(move || -> Result<_> {
            let _write = archive_write;
            anyhow::ensure!(
                deadline.is_none_or(|deadline| tokio::time::Instant::now() < deadline),
                "apps.install_busy"
            );
            let mut cleanup = super::TemporaryDirectory::new()?;
            let change = control_signal
                .changing()
                .with_keys(&[pioneer_crud::GatewayControlWake::Skills.key()]);
            fs::create_dir_all(workspace_upload_dir)?;
            fs::create_dir(&staging)?;
            cleanup.remove_on_drop(staging);
            change.completed(true);
            Ok(cleanup)
        });
        let created = if let Some(deadline) = deadline {
            tokio::time::timeout_at(deadline, create_directory)
                .await
                .context("apps.install_busy")
                .and_then(|result| result)
        } else {
            create_directory.await
        }
        .and_then(|result| result)
        .and_then(|cleanup| {
            anyhow::ensure!(
                deadline.is_none_or(|deadline| tokio::time::Instant::now() < deadline),
                "apps.install_busy"
            );
            Ok(cleanup)
        });
        let mut cleanup = match created {
            Ok(cleanup) => cleanup,
            Err(error) => {
                if let Some(code) =
                    crate::message::apps::storage::AppStorage::capacity_error(&error.to_string())
                {
                    self.send_error(
                        connection_id,
                        crate::message::packages::plugin_error(&request_id, code),
                    )
                    .await;
                    return;
                }
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        "failed to create upload directory",
                        json!({"error": format!("{error:#}")}),
                    ),
                )
                .await;
                return;
            }
        };

        let record = SkillUploadSessionRecord {
            purpose: params.purpose.as_str().to_owned(),
            upload_id: upload_id.clone(),
            workspace_id: workspace_id.clone(),
            connection_id,
            status: UPLOAD_STATUS_RECEIVING.to_owned(),
            file_name: sanitize_file_name(params.file_name.as_str()),
            archive_format: params.archive_format.as_str().to_owned(),
            compressed_size_bytes: params.compressed_size_bytes,
            received_bytes: 0,
            sha256: params.sha256,
            payload_path: payload_path.display().to_string(),
            created_at_unix: now,
            expires_at_unix: expires_at,
            finalized_at_unix: None,
            consumed_at_unix: None,
            aborted_at_unix: None,
        };

        // An interrupted insert can still publish the row. From dispatch on,
        // control owns cleanup and checks for that row before removing the tree.
        cleanup.preserve();
        if let Err(error) = self.crud_store.insert_skill_upload_session(&record).await {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_INTERNAL,
                    "failed to persist upload session",
                    json!({"error": format!("{error:#}")}),
                ),
            )
            .await;
            return;
        }
        self.skill_upload_owners.lock().await.insert(
            upload_id.clone(),
            SkillUploadOwner {
                owner: authenticated_owner,
                archive_space,
                app_preview: Default::default(),
            },
        );

        let payload = SkillsUploadStartResponse {
            upload_id,
            recommended_chunk_size_bytes: u64::try_from(
                context
                    .upload_recommended_chunk_size_bytes
                    .min(context.upload_max_chunk_size_bytes),
            )
            .unwrap_or(u64::MAX),
            max_chunk_size_bytes: u64::try_from(context.upload_max_chunk_size_bytes)
                .unwrap_or(u64::MAX),
            max_compressed_size_bytes: u64::try_from(context.max_upload_compressed_bytes)
                .unwrap_or(u64::MAX),
            max_uncompressed_size_bytes: u64::try_from(context.max_upload_uncompressed_bytes)
                .unwrap_or(u64::MAX),
            expires_at_unix: expires_at,
        };

        self.send_result(connection_id, request_id, &payload, "skills/upload/start")
            .await;
    }

    pub(crate) async fn skills_upload_finish(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: SkillsUploadFinishParams,
    ) {
        let connection_id = request_context.connection_id();
        let authenticated_owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let workspace_id = match self
            .validate_skills_workspace(
                connection_id,
                request_id.clone(),
                params.workspace_id,
                methods::SKILLS_UPLOAD_FINISH,
            )
            .await
        {
            Ok(workspace_id) => workspace_id,
            Err(error) => {
                self.send_error(connection_id, error).await;
                return;
            }
        };

        let _guard = self
            .acquire_skill_upload_lock(params.upload_id.as_str())
            .await;
        let now = now_timestamp_secs();
        let Some(upload) = self
            .find_upload_for_connection(params.upload_id.as_str())
            .await
        else {
            self.send_upload_not_found(connection_id, request_id).await;
            return;
        };
        if !self
            .skill_upload_owner_matches(upload.upload_id.as_str(), &authenticated_owner)
            .await
        {
            self.send_upload_not_found(connection_id, request_id).await;
            return;
        }

        if let Err(error) =
            validate_upload_owner(&upload, workspace_id.as_str(), connection_id, now)
        {
            self.send_error(connection_id, error.with_request_id(request_id))
                .await;
            return;
        }

        if upload.status != UPLOAD_STATUS_RECEIVING {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_UPLOAD_INVALID_REQUEST,
                    "upload is not receiving chunks",
                    json!({"status": upload.status}),
                ),
            )
            .await;
            return;
        }

        if upload.received_bytes != upload.compressed_size_bytes {
            self.send_error(
                connection_id,
                skills_error(
                    Some(request_id),
                    INVALID_REQUEST_CODE,
                    SKILLS_ERROR_UPLOAD_SIZE_LIMIT,
                    "upload byte count is incomplete",
                    json!({
                        "received_bytes": upload.received_bytes,
                        "compressed_size_bytes": upload.compressed_size_bytes,
                    }),
                ),
            )
            .await;
            return;
        }

        let hold = std::sync::Arc::new(_guard);
        let worker_hold = hold.clone();
        let payload = PathBuf::from(&upload.payload_path);
        let app_upload = upload.purpose == "app";
        let parent = pioneer_observability::scenario::Correlation::capture();
        let digest = super::prepare_cancellable(move |cancellation| {
            let _hold = worker_hold;
            let verify = || sha256_file_cancellable(&payload, cancellation);
            if app_upload {
                parent.run(|| profile("upload.final_digest", verify))
            } else {
                verify()
            }
        })
        .await;
        match digest {
            Ok(actual) if actual == upload.sha256 => {}
            Ok(actual) => {
                if self
                    .crud_store
                    .transition_skill_upload_status(
                        upload.upload_id.as_str(),
                        &[UPLOAD_STATUS_RECEIVING],
                        UPLOAD_STATUS_ABORTED,
                        None,
                        None,
                        Some(now),
                        now,
                    )
                    .await
                    .ok()
                    .flatten()
                    .is_some()
                {
                    let _ = self.cleanup_upload_artifacts(&upload).await;
                    self.skill_upload_owners
                        .lock()
                        .await
                        .remove(upload.upload_id.as_str());
                }
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_UPLOAD_DIGEST_MISMATCH,
                        "upload digest mismatch",
                        json!({"expected": upload.sha256, "actual": actual}),
                    ),
                )
                .await;
                return;
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        "failed to hash upload payload",
                        json!({"error": format!("{error:#}")}),
                    ),
                )
                .await;
                return;
            }
        }

        let updated = match self
            .crud_store
            .transition_skill_upload_status(
                upload.upload_id.as_str(),
                &[UPLOAD_STATUS_RECEIVING],
                UPLOAD_STATUS_FINALIZED,
                Some(now),
                None,
                None,
                now,
            )
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => {
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_UPLOAD_INVALID_REQUEST,
                        "upload changed state before it could be finalized",
                        json!({"upload_id": upload.upload_id}),
                    ),
                )
                .await;
                return;
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        "failed to finalize upload",
                        json!({"error": format!("{error:#}")}),
                    ),
                )
                .await;
                return;
            }
        };

        if upload.purpose == "app"
            && let Some(owner) = self
                .skill_upload_owners
                .lock()
                .await
                .get_mut(&upload.upload_id)
        {
            owner.archive_space.take();
        }

        let payload = SkillsUploadFinishResponse {
            upload_id: updated.upload_id,
            status: updated.status,
            sha256: updated.sha256,
            compressed_size_bytes: updated.compressed_size_bytes,
        };
        self.send_result(connection_id, request_id, &payload, "skills/upload/finish")
            .await;
    }

    pub(crate) async fn skills_upload_abort(
        &self,
        request_context: &RequestContext,
        request_id: RequestId,
        params: SkillsUploadAbortParams,
    ) {
        let connection_id = request_context.connection_id();
        let authenticated_owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let workspace_id = match self
            .validate_skills_workspace(
                connection_id,
                request_id.clone(),
                params.workspace_id,
                methods::SKILLS_UPLOAD_ABORT,
            )
            .await
        {
            Ok(workspace_id) => workspace_id,
            Err(error) => {
                self.send_error(connection_id, error).await;
                return;
            }
        };

        let _guard = self
            .acquire_skill_upload_lock(params.upload_id.as_str())
            .await;
        let now = now_timestamp_secs();
        let Some(upload) = self
            .find_upload_for_connection(params.upload_id.as_str())
            .await
        else {
            self.send_upload_not_found(connection_id, request_id).await;
            return;
        };
        if !self
            .skill_upload_owner_matches(upload.upload_id.as_str(), &authenticated_owner)
            .await
        {
            self.send_upload_not_found(connection_id, request_id).await;
            return;
        }

        if let Err(error) =
            validate_upload_owner(&upload, workspace_id.as_str(), connection_id, now)
        {
            self.send_error(connection_id, error.with_request_id(request_id))
                .await;
            return;
        }

        let updated = match self
            .crud_store
            .transition_skill_upload_status(
                upload.upload_id.as_str(),
                &[UPLOAD_STATUS_RECEIVING, UPLOAD_STATUS_FINALIZED],
                UPLOAD_STATUS_ABORTED,
                None,
                None,
                Some(now),
                now,
            )
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => {
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_UPLOAD_INVALID_REQUEST,
                        "upload is already in a terminal state",
                        json!({"upload_id": upload.upload_id, "status": upload.status}),
                    ),
                )
                .await;
                return;
            }
            Err(error) => {
                self.send_error(
                    connection_id,
                    skills_error(
                        Some(request_id),
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        "failed to abort upload",
                        json!({"error": format!("{error:#}")}),
                    ),
                )
                .await;
                return;
            }
        };

        let payload = SkillsUploadAbortResponse {
            upload_id: updated.upload_id,
            status: updated.status,
        };
        let _ = self.cleanup_upload_artifacts(&upload).await;
        self.skill_upload_owners
            .lock()
            .await
            .remove(upload.upload_id.as_str());
        self.send_result(connection_id, request_id, &payload, "skills/upload/abort")
            .await;
    }

    pub(crate) async fn process_skill_upload_chunk_frame(
        &self,
        request_context: &RequestContext,
        frame: &[u8],
    ) {
        let connection_id = request_context.connection_id();
        let authenticated_owner = AuthenticatedTransferOwner::from_request_context(request_context);
        let (header, chunk) = match parse_upload_chunk_frame(frame) {
            Ok(value) => value,
            Err(error) => {
                warn!(connection_id, error = %format!("{error:#}"), "invalid skill upload chunk frame");
                return;
            }
        };

        // The client expects its original ACK within 30 seconds. Leave
        // time for the write, persistence and delivery once disk is admitted.
        let admission_deadline = request_context.deadline_after(std::time::Duration::from_secs(25));
        let mut waited_for_disk = false;
        let (upload_guard, upload, next_offset, payload_path, archive_write, now) = loop {
            let acquire = self.acquire_skill_upload_lock(header.upload_id.as_str());
            let guard = if waited_for_disk {
                let Ok(guard) = tokio::time::timeout_at(admission_deadline, acquire).await else {
                    return;
                };
                guard
            } else {
                acquire.await
            };
            let now = now_timestamp_secs();
            let Some(upload) = self
                .find_upload_for_connection(header.upload_id.as_str())
                .await
            else {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    "upload chunk referenced missing session"
                );
                return;
            };
            let archive_space = {
                let owners = self.skill_upload_owners.lock().await;
                let Some(owner) = owners
                    .get(&upload.upload_id)
                    .filter(|owner| owner.owner == authenticated_owner)
                else {
                    warn!(
                        connection_id,
                        upload_id = header.upload_id.as_str(),
                        "upload chunk referenced a foreign authenticated context"
                    );
                    return;
                };
                owner.archive_space.clone()
            };
            if upload.purpose == "app" && archive_space.is_none() {
                warn!(connection_id, "App upload has no disk reservation");
                return;
            }

            if let Err(error) =
                validate_upload_owner(&upload, header.workspace_id.as_str(), connection_id, now)
            {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    error = %error.message,
                    "upload chunk rejected"
                );
                return;
            }

            if upload.status != UPLOAD_STATUS_RECEIVING {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    status = upload.status.as_str(),
                    "upload chunk rejected for non-receiving upload"
                );
                return;
            }

            let context = self.package_delivery_context();

            if chunk.len() > context.upload_max_chunk_size_bytes {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    chunk_len = chunk.len(),
                    max_chunk_size_bytes = context.upload_max_chunk_size_bytes,
                    "upload chunk exceeds configured max chunk size"
                );
                return;
            }

            if header.offset != upload.received_bytes {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    expected_offset = upload.received_bytes,
                    actual_offset = header.offset,
                    "upload chunk offset mismatch"
                );
                return;
            }

            if header.len != u64::try_from(chunk.len()).unwrap_or(u64::MAX) {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    "upload chunk declared length mismatch"
                );
                return;
            }

            if let Some(expected) = header.chunk_sha256.as_deref() {
                let actual = sha256_bytes(chunk);
                if expected != actual {
                    self.invalidate_upload(upload.upload_id.as_str(), now, &upload)
                        .await;
                    warn!(
                        connection_id,
                        upload_id = header.upload_id.as_str(),
                        "upload chunk digest mismatch"
                    );
                    return;
                }
            }

            let next_offset = header.offset.saturating_add(header.len);
            if next_offset > upload.compressed_size_bytes {
                warn!(
                    connection_id,
                    upload_id = header.upload_id.as_str(),
                    "upload chunk exceeds declared compressed size"
                );
                return;
            }

            let payload_path = PathBuf::from(upload.payload_path.as_str());
            let archive_write = if let Some(space) = archive_space {
                use super::super::apps::storage::ArchiveWriteAdmission;

                let admission = tokio::time::timeout_at(
                    admission_deadline,
                    self.try_archive_write(space, &payload_path),
                )
                .await;
                match admission {
                    Ok(Ok(ArchiveWriteAdmission::Ready(write))) => Some(write),
                    Ok(Ok(ArchiveWriteAdmission::Pending(changed))) => {
                        // A client may abort while the volume is busy. Revalidate
                        // the session and offset after acquiring the upload again.
                        drop(guard);
                        if tokio::time::timeout_at(admission_deadline, changed)
                            .await
                            .is_err()
                        {
                            return;
                        }
                        waited_for_disk = true;
                        continue;
                    }
                    Ok(Err(error)) => {
                        warn!(connection_id, %error, "App upload chunk could not begin writing");
                        return;
                    }
                    Err(_) => return,
                }
            } else {
                None
            };
            let now = now_timestamp_secs();
            if (archive_write.is_some() && tokio::time::Instant::now() >= admission_deadline)
                || validate_upload_owner(&upload, header.workspace_id.as_str(), connection_id, now)
                    .is_err()
            {
                return;
            }
            break (guard, upload, next_offset, payload_path, archive_write, now);
        };
        let bytes = chunk.to_vec();
        let offset = header.offset;
        let hold = std::sync::Arc::new(upload_guard);
        let worker_hold = hold.clone();
        let app_upload = upload.purpose == "app";
        let written = super::prepare(move || {
            let _hold = worker_hold;
            let write = || {
                if let Some(parent) = payload_path.parent() {
                    measure("upload.mkdir", || fs::create_dir_all(parent))?;
                }
                append_chunk(&payload_path, &bytes, offset, archive_write.as_ref())
            };
            if app_upload {
                anyhow::ensure!(
                    tokio::time::Instant::now() < admission_deadline,
                    "apps.install_busy"
                );
                profile("upload.persist_chunk", write)
            } else {
                write()
            }
        })
        .await
        .and_then(|result| result);
        if let Err(error) = written {
            error!(connection_id, error = %format!("{error:#}"), "failed to write package upload chunk");
            return;
        }

        let updated = match self
            .crud_store
            .update_skill_upload_received_bytes(upload.upload_id.as_str(), next_offset, now)
            .await
        {
            Ok(Some(row)) => row,
            Ok(None) => {
                warn!(
                    connection_id,
                    upload_id = upload.upload_id.as_str(),
                    "upload vanished while writing chunk"
                );
                return;
            }
            Err(error) => {
                error!(connection_id, error = %format!("{error:#}"), "failed to update upload received bytes");
                return;
            }
        };

        let ack = SkillsUploadChunkAckNotification {
            upload_id: updated.upload_id,
            offset: header.offset,
            len: header.len,
            received_bytes: updated.received_bytes,
            next_offset: updated.received_bytes,
        };
        self.send_notification_to_connections(
            events::SKILLS_UPLOAD_CHUNK_ACK,
            &ack,
            vec![connection_id],
        )
        .await;
    }

    pub(in crate::message) async fn materialize_uploaded_skill_source(
        &self,
        owner: &AuthenticatedTransferOwner,
        workspace_id: &str,
        upload_id: &str,
        request_id: &RequestId,
    ) -> Result<MaterializedSkillSource, JsonRpcErrorResponse> {
        let materialized = self
            .materialize_uploaded_archive_source(
                owner,
                workspace_id,
                upload_id,
                &self.package_delivery_context(),
                request_id,
                "skill",
                None,
                None,
            )
            .await?;
        match validate_single_skill_root(materialized.source_dir.clone()).and_then(|source_dir| {
            normalize_materialized_skill_frontmatter(source_dir.as_path())?;
            Ok(source_dir)
        }) {
            Ok(source_dir) => {
                let mut materialized = materialized;
                materialized.source_dir = source_dir;
                Ok(materialized)
            }
            Err(error) => {
                self.abort_invalid_materialized_upload(owner, &materialized, request_id)
                    .await;
                Err(invalid_materialized_archive_error(request_id, error))
            }
        }
    }

    pub(in crate::message) async fn materialize_uploaded_skill_pack_source(
        &self,
        owner: &AuthenticatedTransferOwner,
        workspace_id: &str,
        upload_id: &str,
        request_id: &RequestId,
    ) -> Result<(MaterializedSkillSource, ValidatedSkillPackRoot), JsonRpcErrorResponse> {
        let materialized = self
            .materialize_uploaded_archive_source(
                owner,
                workspace_id,
                upload_id,
                &self.package_delivery_context(),
                request_id,
                "skill",
                None,
                None,
            )
            .await?;
        match validate_skill_pack_root(materialized.source_dir.clone()).and_then(|validated| {
            for member in &validated.members {
                normalize_materialized_skill_frontmatter(member.source_dir.as_path())?;
            }
            Ok(validated)
        }) {
            Ok(validated) => Ok((materialized, validated)),
            Err(error) => {
                self.abort_invalid_materialized_upload(owner, &materialized, request_id)
                    .await;
                Err(invalid_materialized_archive_error(request_id, error))
            }
        }
    }

    pub(crate) async fn materialize_uploaded_archive_source(
        &self,
        owner: &AuthenticatedTransferOwner,
        workspace_id: &str,
        upload_id: &str,
        context: &crate::message::package_delivery::PackageDeliveryContext,
        request_id: &RequestId,
        purpose: &str,
        app_publication: Option<&Path>,
        request_deadline: Option<tokio::time::Instant>,
    ) -> Result<MaterializedSkillSource, JsonRpcErrorResponse> {
        let upload = {
            let _guard = self.acquire_skill_upload_lock(upload_id).await;
            let upload = self
                .revalidate_finalized_upload_locked(owner, workspace_id, upload_id, request_id)
                .await?;
            if upload.purpose != purpose {
                return Err(invalid_materialized_archive_error(
                    request_id,
                    anyhow!("upload purpose mismatch"),
                ));
            }
            upload
        };

        let directory_change = self
            .crud_store
            .database_connection()
            .work_signal("gateway.control")
            .changing()
            .with_keys(&[pioneer_crud::GatewayControlWake::Skills.key()]);
        let cleanup_root = context
            .materialized_root
            .join(pioneer_protocol::generate_id(21));
        let mut limits = context.clone();
        if purpose == "app" {
            limits = limits.for_package(pioneer_protocol::PackageKind::App);
        }
        let package_limits = if purpose == "app" {
            pioneer_apps::PACKAGE_LIMITS
        } else {
            limits.plugin_limits()
        };
        let (extraction_space, publication_space) = if purpose == "app" {
            let publication = app_publication
                .context("missing App publication path")
                .map_err(|error| invalid_materialized_archive_error(request_id, error))?;
            let writes = self
                .app_storage
                .reserve_package(
                    Some((Path::new(&upload.payload_path), &cleanup_root)),
                    publication,
                    package_limits,
                    request_deadline
                        .unwrap_or_else(|| self.agent_manager.control_operation_deadline()),
                )
                .await
                .map_err(|error| {
                    crate::message::packages::plugin_error(
                        request_id,
                        crate::message::apps::storage::AppStorage::error_code(&error),
                    )
                })?;
            (Some(writes.extraction), Some(writes.publication))
        } else {
            (None, None)
        };
        let cleanup = super::TemporaryDirectory::new()
            .map_err(|error| invalid_materialized_archive_error(request_id, error))?;
        let extraction_parent = pioneer_observability::scenario::Correlation::capture();
        let prepared = crate::message::package_delivery::prepare_cancellable(move |cancellation| {
            let mut source = MaterializedSkillSource {
                source_dir: cleanup_root.clone(),
                cleanup_root,
                upload,
                package_limits,
                archive_snapshot: None,
                indexed_archive: false,
                _index_permit: None,
                cleanup: Arc::new(cleanup),
                publication_space,
            };
            let result = fs::create_dir_all(source.cleanup_root.parent().expect("scratch parent"))
                .and_then(|()| {
                    let mut directory = fs::DirBuilder::new();
                    #[cfg(unix)]
                    if source.upload.purpose == "app" {
                        use std::os::unix::fs::DirBuilderExt;
                        directory.mode(0o700);
                    }
                    directory.create(&source.cleanup_root)
                })
                .map_err(anyhow::Error::from)
                .and_then(|()| {
                    Arc::get_mut(&mut source.cleanup)
                        .expect("unpublished materialized directory")
                        .remove_on_drop(source.cleanup_root.clone());
                    let archive = PathBuf::from(&source.upload.payload_path);
                    let mut index = (source.upload.purpose == "app" && cfg!(unix))
                        .then(ArchiveIndex::try_acquire)
                        .flatten();
                    let path = extraction_parent.run(|| {
                        extract_archive_with_purpose_cancellable(
                            &archive,
                            &source.cleanup_root,
                            limits.max_upload_uncompressed_bytes,
                            limits.max_upload_archive_entries,
                            limits.max_file_bytes,
                            matches!(source.upload.purpose.as_str(), "plugin" | "app"),
                            (source.upload.purpose == "app").then_some(package_limits.depth),
                            cancellation,
                            &mut index,
                        )
                    })?;
                    if let Some(mut index) = index {
                        #[cfg(unix)]
                        {
                            use std::os::unix::fs::PermissionsExt;
                            index.root_mode = path.metadata()?.permissions().mode() & 0o777;
                        }
                        let (snapshot, permit) = index.finish(package_limits)?;
                        source.archive_snapshot = Some(snapshot);
                        source._index_permit = Some(permit);
                        source.indexed_archive = true;
                    }
                    Ok(path)
                });
            drop(extraction_space);
            match result {
                Ok(path) => {
                    source.source_dir = path;
                    Ok(Ok(source))
                }
                Err(error) => Ok(Err((source, error))),
            }
        })
        .await
        .map_err(|error| invalid_materialized_archive_error(request_id, error))?;
        let materialized = match prepared {
            Ok(source) => source,
            Err((source, error)) => {
                self.abort_invalid_materialized_upload(owner, &source, request_id)
                    .await;
                return Err(invalid_materialized_archive_error(request_id, error));
            }
        };

        directory_change.completed(true);
        Ok(materialized)
    }

    async fn abort_invalid_materialized_upload(
        &self,
        owner: &AuthenticatedTransferOwner,
        materialized: &MaterializedSkillSource,
        request_id: &RequestId,
    ) {
        let _guard = self
            .acquire_skill_upload_lock(materialized.upload.upload_id.as_str())
            .await;
        // A failed preparation is not authority to abort a different transfer.
        let Ok(current) = self
            .revalidate_finalized_upload_locked(
                owner,
                &materialized.upload.workspace_id,
                &materialized.upload.upload_id,
                request_id,
            )
            .await
        else {
            return;
        };
        if current.purpose != materialized.upload.purpose {
            return;
        }
        let now = now_timestamp_secs();
        match self
            .crud_store
            .transition_skill_upload_status(
                materialized.upload.upload_id.as_str(),
                &[UPLOAD_STATUS_FINALIZED],
                UPLOAD_STATUS_ABORTED,
                None,
                None,
                Some(now),
                now,
            )
            .await
        {
            Ok(Some(_)) => {
                let payload = materialized.upload.clone();
                let hold = std::sync::Arc::new(_guard);
                let worker_hold = hold.clone();
                let _ = super::prepare(move || {
                    let _hold = worker_hold;
                    remove_upload_payload(&payload)
                })
                .await;
                self.skill_upload_owners
                    .lock()
                    .await
                    .remove(materialized.upload.upload_id.as_str());
            }
            Ok(None) => {}
            Err(error) => {
                warn!(
                    upload_id = materialized.upload.upload_id.as_str(),
                    error = %format!("{error:#}"),
                    "failed to abort invalid materialized skill upload"
                );
            }
        }
    }

    pub(in crate::message) async fn revalidate_finalized_upload_locked(
        &self,
        owner: &AuthenticatedTransferOwner,
        workspace_id: &str,
        upload_id: &str,
        request_id: &RequestId,
    ) -> Result<SkillUploadSessionRecord, JsonRpcErrorResponse> {
        let now = now_timestamp_secs();
        let upload = self
            .find_upload_for_connection(upload_id)
            .await
            .ok_or_else(|| {
                skills_error(
                    Some(request_id.clone()),
                    INVALID_PARAMS_CODE,
                    SKILLS_ERROR_UPLOAD_NOT_FOUND,
                    "upload was not found",
                    json!({"upload_id": upload_id}),
                )
            })?;
        if !self
            .skill_upload_owner_matches(upload.upload_id.as_str(), owner)
            .await
        {
            return Err(skills_error(
                Some(request_id.clone()),
                INVALID_PARAMS_CODE,
                SKILLS_ERROR_UPLOAD_NOT_FOUND,
                "upload was not found",
                json!({}),
            ));
        }
        validate_upload_owner(&upload, workspace_id, owner.connection_id, now)
            .map_err(|error| error.with_request_id(request_id.clone()))?;
        if upload.status != UPLOAD_STATUS_FINALIZED || upload.consumed_at_unix.is_some() {
            return Err(skills_error(
                Some(request_id.clone()),
                INVALID_REQUEST_CODE,
                SKILLS_ERROR_UPLOAD_INVALID_REQUEST,
                "upload is no longer finalized and unconsumed",
                json!({"upload_id": upload_id, "status": upload.status}),
            ));
        }
        Ok(upload)
    }

    pub(in crate::message) async fn mark_upload_consumed(
        &self,
        upload_id: &str,
        now: i64,
    ) -> Result<()> {
        let updated = self
            .crud_store
            .transition_skill_upload_status(
                upload_id,
                &[UPLOAD_STATUS_FINALIZED],
                UPLOAD_STATUS_CONSUMED,
                None,
                Some(now),
                None,
                now,
            )
            .await?;
        if updated.is_none() {
            bail!("upload `{upload_id}` is no longer finalized and unconsumed");
        }
        self.skill_upload_owners.lock().await.remove(upload_id);
        Ok(())
    }

    pub(crate) async fn cleanup_upload_artifacts(
        &self,
        upload: &SkillUploadSessionRecord,
    ) -> Result<()> {
        // Scratch belongs to MaterializedSkillSource, including error/cancel.
        // Consumed payload cleanup is best effort; the existing control owner
        // retries remaining consumed/aborted session payloads after saturation.
        let upload = upload.clone();
        super::prepare(move || remove_upload_payload(&upload)).await?
    }

    async fn invalidate_upload(
        &self,
        upload_id: &str,
        now: i64,
        upload: &SkillUploadSessionRecord,
    ) {
        match self
            .crud_store
            .transition_skill_upload_status(
                upload_id,
                &[UPLOAD_STATUS_RECEIVING, UPLOAD_STATUS_FINALIZED],
                UPLOAD_STATUS_ABORTED,
                None,
                None,
                Some(now),
                now,
            )
            .await
        {
            Ok(Some(_)) => {
                let _ = self.cleanup_upload_artifacts(upload).await;
                self.skill_upload_owners.lock().await.remove(upload_id);
            }
            Ok(None) => {}
            Err(error) => {
                warn!(
                    upload_id,
                    error = %format!("{error:#}"),
                    "failed to mark invalid skill upload aborted"
                );
            }
        }
    }

    pub(crate) async fn cleanup_stale_skill_uploads(&self, now: i64) {
        let maintenance = self.scoped_with_database_class(PostgresWriteClass::Maintenance);
        if let Err(error) = maintenance
            .cleanup_stale_skill_uploads_for_control(now)
            .await
        {
            warn!(error = %format!("{error:#}"), "skill upload cleanup failed");
        }
    }

    /// The control owner retains a retry on failure; foreground callers keep
    /// their existing best-effort cleanup contract through the wrapper above.
    pub(crate) async fn cleanup_stale_skill_uploads_for_control(
        &self,
        now: i64,
    ) -> anyhow::Result<()> {
        let uploads = self
            .crud_store
            .list_stale_skill_upload_sessions(now)
            .await?;
        let mut failed = false;

        for upload in uploads {
            let _guard = self
                .acquire_skill_upload_lock(upload.upload_id.as_str())
                .await;
            let current = match self
                .crud_store
                .find_skill_upload_session(upload.upload_id.as_str())
                .await
            {
                Ok(Some(current)) => current,
                Ok(None) => continue,
                Err(error) => {
                    failed = true;
                    warn!(
                        upload_id = upload.upload_id.as_str(),
                        error = %format!("{error:#}"),
                        "failed to re-read stale skill upload"
                    );
                    continue;
                }
            };
            if current.expires_at_unix <= now
                && matches!(
                    current.status.as_str(),
                    UPLOAD_STATUS_RECEIVING | UPLOAD_STATUS_FINALIZED
                )
            {
                match self
                    .crud_store
                    .transition_skill_upload_status(
                        current.upload_id.as_str(),
                        &[UPLOAD_STATUS_RECEIVING, UPLOAD_STATUS_FINALIZED],
                        UPLOAD_STATUS_EXPIRED,
                        None,
                        None,
                        None,
                        now,
                    )
                    .await
                {
                    Ok(Some(_)) => {
                        failed |= self.cleanup_upload_artifacts(&current).await.is_err();
                        self.skill_upload_owners
                            .lock()
                            .await
                            .remove(current.upload_id.as_str());
                    }
                    Ok(None) => {}
                    Err(error) => {
                        failed = true;
                        warn!(
                            upload_id = current.upload_id.as_str(),
                            error = %format!("{error:#}"),
                            "failed to mark skill upload expired"
                        );
                    }
                }
            } else if matches!(
                current.status.as_str(),
                UPLOAD_STATUS_ABORTED | UPLOAD_STATUS_CONSUMED | UPLOAD_STATUS_EXPIRED
            ) {
                failed |= self.cleanup_upload_artifacts(&current).await.is_err();
                self.skill_upload_owners
                    .lock()
                    .await
                    .remove(current.upload_id.as_str());
            }
        }

        failed |= self.cleanup_orphaned_upload_dirs(now).await.is_err();
        failed |= self.cleanup_orphaned_materialized_dirs(now).await.is_err();
        anyhow::ensure!(!failed, "one or more stale skill upload transitions failed");
        Ok(())
    }

    /// Combine this filesystem head with next_gateway_control_deadline. Without
    /// it a directory left before session insertion (or before materialization
    /// completion) would never reach its existing mtime-based retention cutoff.
    pub(crate) async fn next_skill_cleanup_deadline(&self, now: i64) -> Result<Option<i64>> {
        let ttl = now.saturating_sub(skill_upload_stale_before(&self.tool_loop_config, now));
        let workspaces = self
            .workspace_manager
            .list_workspaces()
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        let delivery = self.package_delivery_context();
        let mut next = None;
        for (root, depth) in [(delivery.upload_root, 2), (delivery.materialized_root, 1)] {
            if let Some(at) = next_skill_directory_deadline(&root, depth, ttl, now)? {
                next = Some(next.map_or(at, |old: i64| old.min(at)));
            }
        }
        for workspace in workspaces
            .into_iter()
            .filter(|workspace| workspace.is_active)
        {
            let Ok(context) = self.skills_runtime_context(&workspace.id) else {
                continue;
            };
            for (root, depth) in [(context.upload_root, 2), (context.materialized_root, 1)] {
                if let Some(at) = next_skill_directory_deadline(&root, depth, ttl, now)? {
                    next = Some(next.map_or(at, |old: i64| old.min(at)));
                }
            }
        }
        Ok(next)
    }

    async fn cleanup_orphaned_upload_dirs(&self, now: i64) -> Result<()> {
        let contexts = self.active_skill_runtime_contexts().await;
        let stale_before = skill_upload_stale_before(&self.tool_loop_config, now);
        let mut roots = HashSet::new();
        roots.insert(self.package_delivery_context().upload_root);
        for context in contexts {
            roots.insert(context.upload_root);
        }

        for upload_root in roots {
            let workspace_dirs = match fs::read_dir(&upload_root) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            for workspace_dir in workspace_dirs {
                let workspace_dir = workspace_dir?;
                let workspace_path = workspace_dir.path();
                if !workspace_path.is_dir() {
                    continue;
                }
                let upload_dirs = fs::read_dir(&workspace_path)?;
                for upload_dir in upload_dirs {
                    let upload_dir = upload_dir?;
                    let upload_path = upload_dir.path();
                    if !upload_path.is_dir() {
                        continue;
                    }
                    let Some(upload_id) = upload_path.file_name().and_then(|value| value.to_str())
                    else {
                        continue;
                    };
                    let should_remove =
                        match self.crud_store.find_skill_upload_session(upload_id).await {
                            Ok(Some(upload)) => {
                                upload.expires_at_unix <= now
                                    || matches!(
                                        upload.status.as_str(),
                                        UPLOAD_STATUS_ABORTED
                                            | UPLOAD_STATUS_CONSUMED
                                            | UPLOAD_STATUS_EXPIRED
                                    )
                            }
                            Ok(None) => {
                                directory_modified_at_or_before(upload_path.as_path(), stale_before)
                            }
                            Err(error) => {
                                warn!(
                                    upload_id,
                                    error = %format!("{error:#}"),
                                    "failed to inspect skill upload session during orphan cleanup"
                                );
                                return Err(error);
                            }
                        };
                    if should_remove {
                        super::prepare(move || fs::remove_dir_all(upload_path)).await??;
                    }
                }
            }
        }
        Ok(())
    }

    async fn cleanup_orphaned_materialized_dirs(&self, now: i64) -> Result<()> {
        let contexts = self.active_skill_runtime_contexts().await;
        let mut roots = HashSet::new();
        roots.insert(self.package_delivery_context().materialized_root);
        for context in contexts {
            roots.insert(context.materialized_root);
        }

        let stale_before = skill_upload_stale_before(&self.tool_loop_config, now);
        // Discovery/recursive removal is FS-only; no database handle or capacity
        // crosses filesystem preparation.
        super::prepare(move || -> Result<()> {
            for root in roots {
                let entries = match fs::read_dir(&root) {
                    Ok(entries) => entries,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                for entry in entries {
                    let entry = entry?;
                    let path = entry.path();
                    if !path.is_dir() {
                        continue;
                    }
                    if directory_modified_at_or_before(path.as_path(), stale_before) {
                        fs::remove_dir_all(path)?;
                    }
                }
            }
            Ok(())
        })
        .await?
    }

    async fn active_skill_runtime_contexts(&self) -> Vec<SkillsRuntimeContext> {
        let workspaces = match self.workspace_manager.list_workspaces().await {
            Ok(workspaces) => workspaces,
            Err(error) => {
                warn!(
                    error = %error,
                    "failed to list workspaces for skill upload cleanup"
                );
                return Vec::new();
            }
        };

        workspaces
            .into_iter()
            .filter(|workspace| workspace.is_active)
            .filter_map(
                |workspace| match self.skills_runtime_context(workspace.id.as_str()) {
                    Ok(context) => Some(context),
                    Err(error) => {
                        warn!(
                            workspace_id = workspace.id.as_str(),
                            error = %format!("{error:#}"),
                            "failed to resolve skill upload cleanup context"
                        );
                        None
                    }
                },
            )
            .collect()
    }

    async fn find_upload_for_connection(
        &self,
        upload_id: &str,
    ) -> Option<SkillUploadSessionRecord> {
        match self.crud_store.find_skill_upload_session(upload_id).await {
            Ok(value) => value,
            Err(error) => {
                error!(upload_id, error = %format!("{error:#}"), "failed to load skill upload session");
                None
            }
        }
    }

    pub(in crate::message) async fn app_upload_preview_slot(
        &self,
        upload_id: &str,
        owner: &AuthenticatedTransferOwner,
    ) -> Option<tokio::sync::OwnedMutexGuard<Option<crate::message::packages::PreparedAppUpload>>>
    {
        let slot = self
            .skill_upload_owners
            .lock()
            .await
            .get(upload_id)
            .filter(|entry| &entry.owner == owner)?
            .app_preview
            .clone();
        Some(slot.lock_owned().await)
    }

    async fn skill_upload_owner_matches(
        &self,
        upload_id: &str,
        owner: &AuthenticatedTransferOwner,
    ) -> bool {
        self.skill_upload_owners
            .lock()
            .await
            .get(upload_id)
            .is_some_and(|expected| &expected.owner == owner)
    }

    async fn send_upload_not_found(&self, connection_id: ConnectionId, request_id: RequestId) {
        self.send_error(
            connection_id,
            skills_error(
                Some(request_id),
                INVALID_PARAMS_CODE,
                SKILLS_ERROR_UPLOAD_NOT_FOUND,
                "upload was not found",
                json!({}),
            ),
        )
        .await;
    }

    async fn send_result<T: serde::Serialize>(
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
                    skills_error(
                        None,
                        INVALID_REQUEST_CODE,
                        SKILLS_ERROR_INTERNAL,
                        format!("failed to encode {label} response"),
                        json!({"error": format!("{error:#}")}),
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
                "failed to send {label} response"
            );
        }
    }
}

fn invalid_materialized_archive_error(
    request_id: &RequestId,
    error: anyhow::Error,
) -> JsonRpcErrorResponse {
    skills_error(
        Some(request_id.clone()),
        INVALID_REQUEST_CODE,
        SKILLS_ERROR_UPLOAD_INVALID_ARCHIVE,
        "failed to materialize uploaded skill archive",
        json!({"error": format!("{error:#}")}),
    )
}

struct UploadValidationError {
    jsonrpc_code: i64,
    code: &'static str,
    message: String,
    details: serde_json::Value,
}

impl UploadValidationError {
    fn with_request_id(self, request_id: RequestId) -> JsonRpcErrorResponse {
        skills_error(
            Some(request_id),
            self.jsonrpc_code,
            self.code,
            self.message,
            self.details,
        )
    }
}

fn validate_upload_workspace(
    upload: &SkillUploadSessionRecord,
    workspace_id: &str,
) -> Result<(), UploadValidationError> {
    if upload.workspace_id != workspace_id {
        return Err(UploadValidationError {
            jsonrpc_code: INVALID_PARAMS_CODE,
            code: SKILLS_ERROR_UPLOAD_NOT_FOUND,
            message: "upload was not found for workspace".to_owned(),
            details: json!({"upload_id": upload.upload_id, "workspace_id": workspace_id}),
        });
    }
    Ok(())
}

fn validate_upload_owner(
    upload: &SkillUploadSessionRecord,
    workspace_id: &str,
    connection_id: ConnectionId,
    now: i64,
) -> Result<(), UploadValidationError> {
    validate_upload_workspace(upload, workspace_id)?;

    if upload.connection_id != connection_id {
        return Err(UploadValidationError {
            jsonrpc_code: INVALID_PARAMS_CODE,
            code: SKILLS_ERROR_UPLOAD_NOT_FOUND,
            message: "upload was not found for connection".to_owned(),
            details: json!({"upload_id": upload.upload_id}),
        });
    }

    if upload.expires_at_unix <= now {
        return Err(UploadValidationError {
            jsonrpc_code: INVALID_REQUEST_CODE,
            code: SKILLS_ERROR_UPLOAD_EXPIRED,
            message: "upload has expired".to_owned(),
            details: json!({"upload_id": upload.upload_id, "expires_at_unix": upload.expires_at_unix}),
        });
    }

    Ok(())
}

fn parse_upload_chunk_frame(frame: &[u8]) -> Result<(SkillsUploadChunkHeader, &[u8])> {
    if frame.len() < 8 {
        bail!("upload frame is too short");
    }
    if &frame[0..4] != SKILL_UPLOAD_CHUNK_FRAME_MAGIC {
        bail!("upload frame has invalid magic");
    }

    let header_len = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
    let header_start = 8usize;
    let header_end = header_start.saturating_add(header_len);
    if header_end > frame.len() {
        bail!("upload frame header length exceeds frame length");
    }

    let header =
        serde_json::from_slice::<SkillsUploadChunkHeader>(&frame[header_start..header_end])
            .context("failed to parse upload frame header")?;
    let chunk = &frame[header_end..];
    if header.len != u64::try_from(chunk.len()).unwrap_or(u64::MAX) {
        bail!("upload frame chunk length mismatch");
    }
    Ok((header, chunk))
}

fn append_chunk(
    path: &std::path::Path,
    chunk: &[u8],
    offset: u64,
    archive_write: Option<&super::super::apps::storage::ArchiveWrite>,
) -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};

    let mut file = measure("upload.open_file", || {
        fs::OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(path)
    })
    .with_context(|| format!("failed to open upload payload `{}`", path.display()))?;
    let metadata = measure("upload.stat_file", || file.metadata())
        .with_context(|| format!("failed to stat upload payload `{}`", path.display()))?;
    let written = (|| {
        if metadata.len() < offset {
            bail!(
                "payload length {} does not match chunk offset {}",
                metadata.len(),
                offset
            );
        }
        if metadata.len() > offset {
            if let Some(write) = archive_write {
                write.before_truncate();
            }
            file.set_len(offset).with_context(|| {
                format!(
                    "failed to truncate upload payload `{}` to authoritative offset {offset}",
                    path.display()
                )
            })?;
        }
        measure("upload.seek", || file.seek(SeekFrom::Start(offset)))
            .context("failed to seek upload payload")?;
        measure_bytes("upload.write", chunk.len(), || file.write_all(chunk))
            .context("failed to write upload payload chunk")?;
        measure("upload.sync_data", || file.sync_data())
            .context("failed to flush upload payload chunk")
    })();
    if let Some(write) = archive_write {
        write.record_file_allocation(&file);
    }
    written
}

fn sha256_bytes(bytes: &[u8]) -> String {
    hex::encode(digest::digest(&digest::SHA256, bytes).as_ref())
}

fn sha256_file_cancellable(
    path: &std::path::Path,
    cancellation: &tokio_util::sync::CancellationToken,
) -> Result<String> {
    use std::io::Read;

    let file =
        fs::File::open(path).with_context(|| format!("failed to open `{}`", path.display()))?;
    let mut file = TimedIo(
        super::preparation_reader(file, cancellation),
        "upload.read_for_digest",
    );
    let mut hasher = Sha256::new(&digest::SHA256);
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let read = file
            .read(&mut buffer)
            .with_context(|| format!("failed to hash `{}`", path.display()))?;
        if read == 0 {
            break;
        }
        measure_bytes("upload.sha256", read, || hasher.update(&buffer[..read]));
    }
    Ok(hex::encode(hasher.finish().as_ref()))
}

fn is_lower_hex_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn sanitize_file_name(value: &str) -> String {
    let name = value
        .trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_') {
                ch
            } else {
                '_'
            }
        })
        .collect::<String>();
    if name.is_empty() || name == "." || name == ".." {
        "skill.tar.gz".to_owned()
    } else {
        name
    }
}

pub(in crate::message) fn cleanup_consumed_payload(
    upload: &SkillUploadSessionRecord,
) -> Result<()> {
    remove_upload_payload(upload)
}

fn remove_upload_payload(upload: &SkillUploadSessionRecord) -> Result<()> {
    let payload = PathBuf::from(upload.payload_path.as_str());
    if let Some(parent) = payload.parent()
        && parent.exists()
    {
        fs::remove_dir_all(parent)
            .with_context(|| format!("failed to remove upload directory `{}`", parent.display()))?;
    }
    Ok(())
}

// Fixed-depth directory traversal: no DB snapshot/capacity is retained while
// reading metadata. Missing roots are Empty; other filesystem errors retain
// retry authority. Only existing directories create a deadline.
fn next_skill_directory_deadline(
    root: &Path,
    depth: usize,
    ttl: i64,
    now: i64,
) -> Result<Option<i64>> {
    let entries = match fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut next = None;
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let due = if depth > 1 {
            next_skill_directory_deadline(&entry.path(), depth - 1, ttl, now)?
        } else {
            let modified = entry.metadata()?.modified()?.duration_since(UNIX_EPOCH)?;
            let due = i64::try_from(modified.as_secs())
                .unwrap_or(i64::MAX)
                .saturating_add(ttl);
            (due > now).then_some(due)
        };
        if let Some(due) = due {
            next = Some(next.map_or(due, |old: i64| old.min(due)));
        }
    }
    Ok(next)
}

fn skill_upload_stale_before(tool_loop_config: &ToolLoopConfig, now: i64) -> i64 {
    let ttl_secs =
        i64::try_from(tool_loop_config.skills.security.upload_ttl_secs.max(60)).unwrap_or(3600);
    now.saturating_sub(ttl_secs)
}

fn directory_modified_at_or_before(path: &std::path::Path, stale_before: i64) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    let Ok(modified) = metadata.modified() else {
        return false;
    };
    let Ok(age) = modified.duration_since(UNIX_EPOCH) else {
        return false;
    };
    i64::try_from(age.as_secs()).unwrap_or(i64::MAX) <= stale_before
}

#[cfg(test)]
pub(in crate::message) fn extract_archive_secure(
    archive_path: &std::path::Path,
    cleanup_root: &std::path::Path,
    max_uncompressed_bytes: usize,
    max_entries: usize,
    max_file_bytes: usize,
) -> Result<PathBuf> {
    extract_archive_with_purpose(
        archive_path,
        cleanup_root,
        max_uncompressed_bytes,
        max_entries,
        max_file_bytes,
        false,
    )
}

#[cfg(test)]
fn extract_archive_with_purpose(
    archive_path: &Path,
    cleanup_root: &Path,
    max_uncompressed_bytes: usize,
    max_entries: usize,
    max_file_bytes: usize,
    plugin: bool,
) -> Result<PathBuf> {
    extract_archive_with_purpose_cancellable(
        archive_path,
        cleanup_root,
        max_uncompressed_bytes,
        max_entries,
        max_file_bytes,
        plugin,
        None,
        &tokio_util::sync::CancellationToken::new(),
        &mut None,
    )
}
// A hard decoded-stream limit includes hidden GNU/PAX extension bodies,
// padding and skips performed by tar before it returns logical entries.
struct DecodedBudget<'a, R> {
    inner: R,
    remaining: usize,
    header: &'a std::cell::Cell<Option<usize>>,
}
impl<R: io::Read> io::Read for DecodedBudget<'_, R> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            let mut probe = [0];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(io::Error::other(
                    "archive decoded size exceeds configured limit",
                )),
            };
        }
        let header = self.header.get();
        if header == Some(0) {
            return Err(io::Error::other(
                "App archive header exceeds the metadata limit",
            ));
        }
        let length = bytes
            .len()
            .min(self.remaining)
            .min(header.unwrap_or(usize::MAX));
        let read = self.inner.read(&mut bytes[..length])?;
        self.remaining -= read;
        self.header.set(header.map(|remaining| remaining - read));
        Ok(read)
    }
}
// Keep at most one materialized archive in memory across paused previews.
const ARCHIVE_INDEX_BYTES: usize = 192 * 1024 * 1024;

struct ArchiveIndex {
    entries: std::collections::BTreeMap<String, pioneer_packages::Entry>,
    bytes: usize,
    root_mode: u32,
    permit: tokio::sync::OwnedSemaphorePermit,
    #[cfg(unix)]
    directories: std::collections::HashMap<(u64, u64), PathBuf>,
}

impl ArchiveIndex {
    fn try_acquire() -> Option<Self> {
        static SLOT: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
        let permit = SLOT
            .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(1)))
            .clone()
            .try_acquire_owned()
            .ok()?;
        Some(Self {
            entries: Default::default(),
            bytes: 0,
            root_mode: 0o755,
            permit,
            #[cfg(unix)]
            directories: Default::default(),
        })
    }

    fn directory(&mut self, path: &Path, relative: &Path, mode: Option<u32>) -> Result<()> {
        use pioneer_packages::Entry;
        let key = relative.to_str().context("invalid_path")?;
        if mode.is_none() && (key.is_empty() || self.entries.contains_key(key)) {
            return Ok(());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let metadata = path.metadata()?;
            let previous = self
                .directories
                .entry((metadata.dev(), metadata.ino()))
                .or_insert_with(|| relative.to_owned());
            anyhow::ensure!(previous == relative, "ambiguous App archive directory");
        }
        let mode = mode.unwrap_or(IMPLICIT_DIRECTORY_MODE);
        if key.is_empty() {
            self.root_mode = mode;
        } else {
            self.entries
                .insert(key.to_owned(), Entry::Directory { mode });
        }
        Ok(())
    }

    fn finish(
        self,
        limits: pioneer_packages::Limits,
    ) -> Result<(
        pioneer_packages::Snapshot,
        tokio::sync::OwnedSemaphorePermit,
    )> {
        Ok((
            pioneer_packages::Snapshot::from_archive_entries(self.entries, limits, self.root_mode)?,
            self.permit,
        ))
    }
}

fn extract_archive_with_purpose_cancellable(
    archive_path: &Path,
    cleanup_root: &Path,
    max_uncompressed_bytes: usize,
    max_entries: usize,
    max_file_bytes: usize,
    plugin: bool,
    app_depth: Option<usize>,
    cancellation: &tokio_util::sync::CancellationToken,
    index: &mut Option<ArchiveIndex>,
) -> Result<PathBuf> {
    let mut extract = || {
        super::check_preparation(cancellation)?;
        let mut directory_modes = Vec::new();
        let mut created_directories = HashSet::new();
        let file = fs::File::open(archive_path).with_context(|| {
            format!("failed to open skill archive `{}`", archive_path.display())
        })?;
        let compressed =
            super::preparation_reader(TimedIo(file, "archive.read_compressed"), cancellation);
        // Registry interprets App members as one continuous TAR stream.
        // Keep the existing single-member framing for other upload purposes.
        let decoder: Box<dyn io::Read> = if app_depth.is_some() {
            Box::new(MultiGzDecoder::new(compressed))
        } else {
            Box::new(GzDecoder::new(compressed))
        };
        // Payload budget + 512-byte header/padding per admitted logical entry +
        // 1 MiB shared metadata/trailer allowance. Ordinary archives retain their
        // payload limits; pathological hidden extension bodies are bounded too.
        let decoded_budget = max_entries
            .checked_mul(1024)
            .and_then(|overhead| max_uncompressed_bytes.checked_add(overhead))
            .and_then(|bytes| bytes.checked_add(1024 * 1024))
            .context("archive decoded budget overflow")?;
        // tar reads and buffers GNU/PAX extension bodies while advancing its
        // iterator. Bound that read separately from the streamed file payloads.
        let header_budget = std::cell::Cell::new(None);
        let mut archive = Archive::new(super::preparation_reader(
            DecodedBudget {
                // TAR performs many small header and padding reads. Buffer
                // decoded bytes below the logical limits to batch inflater work.
                inner: io::BufReader::with_capacity(128 * 1024, TimedIo(decoder, "archive.gzip")),
                remaining: decoded_budget,
                header: &header_budget,
            },
            cancellation,
        ));
        let mut root_name: Option<std::ffi::OsString> = None;
        let mut seen_paths = HashSet::new();
        let mut app_paths = ArchivePaths::default();
        let mut saw_dot_root = false;
        let mut total_uncompressed = 0usize;
        let mut entry_count = 0usize;
        let cleanup_root = fs::canonicalize(cleanup_root).with_context(|| {
            format!(
                "failed to canonicalize materialization root `{}`",
                cleanup_root.display()
            )
        })?;

        let mut entries = archive.entries().context("failed to read skill archive")?;
        loop {
            super::check_preparation(cancellation)?;
            header_budget.set(app_depth.map(|_| 1024 * 1024));
            let next = measure("archive.tar_header", || entries.next());
            header_budget.set(None);
            let Some(entry) = next else {
                break;
            };
            let mut entry = entry.context("failed to read archive entry")?;
            entry_count = entry_count.saturating_add(1);
            if entry_count > max_entries {
                bail!("archive has more than {max_entries} entries");
            }

            let normalized = measure("archive.normalize_path", || {
                if app_depth.is_some() {
                    let path = normalize_path(&entry.path_bytes()).map_err(anyhow::Error::msg)?;
                    Ok(PathBuf::from(path))
                } else {
                    let path = entry.path().context("failed to read archive entry path")?;
                    normalize_archive_path(path.as_ref())
                }
            })?;
            if normalized.as_os_str().is_empty() {
                if app_depth.is_some() {
                    anyhow::ensure!(
                        entry.header().entry_type().is_dir() && !saw_dot_root,
                        "app archive root must be a single directory"
                    );
                    saw_dot_root = true;
                    io::copy(&mut entry, &mut io::sink())?;
                }
                continue;
            }
            let Some(first_component) = normalized.components().next() else {
                continue;
            };
            measure("archive.check_entry", || -> Result<()> {
                if let Some(depth) = app_depth {
                    anyhow::ensure!(
                        normalized.components().count() <= depth + 1
                            && normalized
                                .strip_prefix(Path::new(first_component.as_os_str()))?
                                .as_os_str()
                                .as_encoded_bytes()
                                .len()
                                <= 4096,
                        "App archive path exceeds the package limit"
                    );
                    // Count the wrapper separately from package entries.
                    app_paths
                        .record(
                            normalized.to_str().context("invalid_path")?,
                            max_entries + 1,
                        )
                        .map_err(anyhow::Error::msg)?;
                }
                let root_component = first_component.as_os_str().to_os_string();
                match root_name.as_ref() {
                    Some(existing) if existing != &root_component => {
                        bail!("archive contains multiple top-level roots");
                    }
                    None => root_name = Some(root_component),
                    _ => {}
                }

                if !seen_paths.insert(normalized.clone()) {
                    bail!("archive contains duplicate path `{}`", normalized.display());
                }

                let target_path = cleanup_root.join(normalized.as_path());
                if !target_path.starts_with(cleanup_root.as_path()) {
                    bail!("archive entry escapes materialization root");
                }

                Ok(())
            })?;
            let entry_type = entry.header().entry_type();
            let relative = normalized.strip_prefix(Path::new(first_component.as_os_str()))?;
            let target_path = cleanup_root.join(normalized.as_path());
            if app_depth.is_some() && relative.as_os_str().is_empty() {
                anyhow::ensure!(entry_type.is_dir(), "App archive root must be a directory");
            }
            if entry_type.is_dir() {
                if app_depth.is_some() {
                    io::copy(&mut entry, &mut io::sink())?;
                }
                let mode = entry.header().mode().unwrap_or(IMPLICIT_DIRECTORY_MODE) & 0o777;
                if app_depth.is_some() {
                    validate_mode(pioneer_app_contract::EntryKind::Directory, mode)
                        .map_err(anyhow::Error::msg)?;
                }
                if plugin {
                    directory_modes.push((target_path.clone(), mode));
                }
                create_archive_directory(
                    &target_path,
                    &cleanup_root,
                    &mut created_directories,
                    app_depth.is_some(),
                )?;
                if let Some(index) = index {
                    for parent in relative
                        .ancestors()
                        .skip(1)
                        .filter(|p| !p.as_os_str().is_empty())
                    {
                        index.directory(
                            &cleanup_root.join(first_component.as_os_str()).join(parent),
                            parent,
                            None,
                        )?;
                    }
                    index.directory(&target_path, relative, Some(mode))?;
                }
                continue;
            }

            if !entry_type.is_file() {
                bail!(
                    "archive contains unsupported entry `{}`",
                    normalized.display()
                );
            }

            let mode = entry.header().mode().unwrap_or(0o644) & 0o777;
            if app_depth.is_some() {
                validate_mode(pioneer_app_contract::EntryKind::File, mode)
                    .map_err(anyhow::Error::msg)?;
            }
            let file_size = usize::try_from(entry.size()).unwrap_or(usize::MAX);
            if file_size > max_file_bytes {
                bail!(
                    "archive file `{}` exceeds per-file limit",
                    normalized.display()
                );
            }
            total_uncompressed = total_uncompressed.saturating_add(file_size);
            if total_uncompressed > max_uncompressed_bytes {
                bail!("archive uncompressed size exceeds configured limit");
            }

            if let Some(parent) = target_path.parent() {
                create_archive_directory(
                    parent,
                    &cleanup_root,
                    &mut created_directories,
                    app_depth.is_some(),
                )?;
            }
            if index
                .as_ref()
                .is_some_and(|stage| stage.bytes.saturating_add(file_size) > ARCHIVE_INDEX_BYTES)
            {
                *index = None;
            }
            let output = measure("archive.create_file", || {
                if app_depth.is_some() {
                    fs::File::options()
                        .write(true)
                        .create_new(true)
                        .open(&target_path)
                } else {
                    fs::File::create(&target_path)
                }
            })
            .with_context(|| format!("failed to create `{}`", target_path.display()))?;
            let mut output = TimedIo(output, "archive.write_payload");
            measure("archive.copy_payload", || -> Result<u64> {
                let reader = super::preparation_reader(&mut entry, cancellation);
                if let Some(index) = index.as_mut() {
                    use io::{Read, Write};
                    anyhow::ensure!(
                        !relative.as_os_str().is_empty(),
                        "App archive root must be a directory"
                    );
                    for parent in relative
                        .ancestors()
                        .skip(1)
                        .filter(|p| !p.as_os_str().is_empty())
                    {
                        index.directory(
                            &cleanup_root.join(first_component.as_os_str()).join(parent),
                            parent,
                            None,
                        )?;
                    }
                    let mut bytes = Vec::with_capacity(file_size);
                    reader.take(file_size as u64).read_to_end(&mut bytes)?;
                    anyhow::ensure!(bytes.len() == file_size, "truncated archive entry");
                    output.write_all(&bytes)?;
                    index.bytes += file_size;
                    index.entries.insert(
                        relative.to_str().context("invalid_path")?.to_owned(),
                        pioneer_packages::Entry::File { mode, bytes },
                    );
                    Ok(file_size as u64)
                } else {
                    Ok(io::copy(&mut { reader }, &mut output)?)
                }
            })
            .with_context(|| format!("failed to extract `{}`", target_path.display()))?;

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = entry.header().mode().unwrap_or(0o644);
                let permissions = if plugin {
                    mode & 0o777
                } else if mode & 0o111 != 0 {
                    0o755
                } else {
                    0o644
                };
                let permissions_result = measure("archive.file_permissions", || {
                    output
                        .0
                        .set_permissions(fs::Permissions::from_mode(permissions))
                });
                if app_depth.is_some() {
                    permissions_result?;
                }
            }
            // App files are created exclusively inside verified directories in
            // the private staging tree. Other upload kinds still open by path.
            if app_depth.is_none() {
                measure("archive.check_containment", || {
                    ensure_materialized_path_contained(&cleanup_root, &target_path)
                })?;
            }
        }

        drop(entries);
        // TAR's zero terminator is not a successful artificial EOF at the budget.
        // Drain decoded padding/trailer through the same hard bound and checkpoint.
        measure("archive.tar_trailer", || {
            io::copy(&mut archive.into_inner(), &mut io::sink())
        })?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for (path, mode) in directory_modes.into_iter().rev() {
                super::check_preparation(cancellation)?;
                measure("archive.directory_permissions", || {
                    fs::set_permissions(path, fs::Permissions::from_mode(mode))
                })?;
            }
        }
        let root = root_name.ok_or_else(|| anyhow!("archive is empty"))?;
        let source_dir = cleanup_root.join(root);
        ensure_materialized_path_contained(cleanup_root.as_path(), source_dir.as_path())?;
        Ok(source_dir)
    };
    if app_depth.is_some() {
        profile("archive.extraction_work", extract)
    } else {
        extract()
    }
}

fn create_archive_directory(
    path: &Path,
    root: &Path,
    created: &mut HashSet<PathBuf>,
    app: bool,
) -> Result<()> {
    if path != root && !created.contains(path) {
        if app {
            let parent = path.parent().context("archive directory has no parent")?;
            create_archive_directory(parent, root, created, app)?;
        }
        measure("archive.mkdir", || {
            if app {
                fs::create_dir(path)?;
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(path, fs::Permissions::from_mode(IMPLICIT_DIRECTORY_MODE))?;
                }
                Ok(())
            } else {
                fs::create_dir_all(path)
            }
        })
        .with_context(|| format!("failed to create archive directory `{}`", path.display()))?;
        measure("archive.check_containment", || {
            ensure_materialized_path_contained(root, path)
        })?;
        created.insert(path.to_owned());
    }
    Ok(())
}

pub(in crate::message) fn validate_single_skill_root(source_dir: PathBuf) -> Result<PathBuf> {
    if !source_dir.join("SKILL.md").is_file() {
        bail!("archive root is missing SKILL.md");
    }
    Ok(source_dir)
}

pub(in crate::message) fn validate_skill_pack_root(
    source_dir: PathBuf,
) -> Result<ValidatedSkillPackRoot> {
    if !source_dir.is_dir() {
        bail!("pack root must be a directory");
    }
    let pack_name = exact_utf8_component(
        source_dir
            .file_name()
            .ok_or_else(|| anyhow!("pack root must have a name"))?,
        "pack root",
    )?;

    let mut members = Vec::new();
    for entry in fs::read_dir(source_dir.as_path())
        .with_context(|| format!("failed to read pack root `{}`", source_dir.display()))?
    {
        let entry = entry.context("failed to read pack root entry")?;
        let file_type = entry
            .file_type()
            .with_context(|| format!("failed to inspect `{}`", entry.path().display()))?;
        if !file_type.is_dir() {
            bail!(
                "pack root may contain only immediate child directories; found `{}`",
                entry.path().display()
            );
        }
        let member_name = entry.file_name();
        let pack_member_key = exact_utf8_component(member_name.as_os_str(), "pack member")?;
        let member_dir = entry.path();
        if !member_dir.join("SKILL.md").is_file() {
            bail!("pack member `{pack_member_key}` is missing direct SKILL.md");
        }
        members.push(SkillPackMemberSource {
            pack_member_key,
            source_dir: member_dir,
        });
    }

    if members.is_empty() {
        bail!("pack root must contain at least one immediate child directory");
    }
    members.sort_by(|left, right| left.pack_member_key.cmp(&right.pack_member_key));

    Ok(ValidatedSkillPackRoot { pack_name, members })
}

fn exact_utf8_component(name: &std::ffi::OsStr, label: &str) -> Result<String> {
    name.to_str()
        .map(str::to_owned)
        .ok_or_else(|| anyhow!("{label} name must be valid UTF-8"))
}

fn ensure_materialized_path_contained(
    cleanup_root: &std::path::Path,
    path: &std::path::Path,
) -> Result<()> {
    let canonical = fs::canonicalize(path)
        .with_context(|| format!("failed to canonicalize `{}`", path.display()))?;
    if !canonical.starts_with(cleanup_root) {
        bail!("archive entry escapes materialization root after canonicalization");
    }
    Ok(())
}

fn normalize_archive_path(path: &std::path::Path) -> Result<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(value) => normalized.push(value),
            Component::CurDir => {}
            Component::ParentDir => bail!("archive path contains parent traversal"),
            Component::RootDir | Component::Prefix(_) => bail!("archive path is absolute"),
        }
    }
    Ok(normalized)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, GzBuilder};
    use std::io::{self, Cursor};
    use std::time::{SystemTime, UNIX_EPOCH};
    use tar::{Builder, EntryType, Header};

    #[test]
    fn parse_upload_chunk_frame_accepts_valid_frame() {
        let header = SkillsUploadChunkHeader {
            workspace_id: "ws_000000000000000001".to_owned(),
            upload_id: "upl_000000000000001".to_owned(),
            offset: 7,
            len: 5,
            chunk_sha256: None,
        };
        let frame = upload_frame(&header, b"hello");

        let (parsed, chunk) = parse_upload_chunk_frame(frame.as_slice()).expect("valid frame");

        assert_eq!(parsed, header);
        assert_eq!(chunk, b"hello");
    }

    #[test]
    fn parse_upload_chunk_frame_rejects_bad_magic() {
        let header = SkillsUploadChunkHeader {
            workspace_id: "ws_000000000000000001".to_owned(),
            upload_id: "upl_000000000000001".to_owned(),
            offset: 0,
            len: 5,
            chunk_sha256: None,
        };
        let mut frame = upload_frame(&header, b"hello");
        frame[0..4].copy_from_slice(b"BAD!");

        let error = parse_upload_chunk_frame(frame.as_slice())
            .expect_err("bad magic should fail")
            .to_string();

        assert!(error.contains("magic"));
    }

    #[test]
    fn parse_upload_chunk_frame_rejects_malformed_header() {
        let mut frame = Vec::new();
        frame.extend_from_slice(SKILL_UPLOAD_CHUNK_FRAME_MAGIC);
        frame.extend_from_slice(&8u32.to_be_bytes());
        frame.extend_from_slice(b"not-json");
        frame.extend_from_slice(b"payload");

        let error = parse_upload_chunk_frame(frame.as_slice())
            .expect_err("malformed header should fail")
            .to_string();

        assert!(error.contains("header"));
    }

    #[test]
    fn append_chunk_enforces_authoritative_offset_and_truncates_stale_bytes() {
        let case = TempCase::new("append-offset");
        let payload = case.path.join("payload.tar.gz");

        append_chunk(payload.as_path(), b"hello", 0, None).expect("initial chunk");
        let gap = append_chunk(payload.as_path(), b"world", 6, None)
            .expect_err("gap should fail")
            .to_string();
        append_chunk(payload.as_path(), b"world", 4, None)
            .expect("stale extra byte should be truncated");
        let contents = fs::read(payload.as_path()).expect("payload should be readable");

        assert!(gap.contains("does not match chunk offset"));
        assert_eq!(contents, b"hellworld");
    }

    #[test]
    fn app_archive_reads_split_payload_and_checks_the_final_gzip_trailer() {
        use io::Write as _;

        let mut tar = Builder::new(Vec::new());
        let payload = br#"{"name":"App"}"#;
        append_test_entry(&mut tar, &TestEntry::file("package/app.json", payload));
        let tar = tar.into_inner().unwrap();
        // One 512-byte TAR header, then the payload. Split inside the payload.
        let (first, second) = tar.split_at(515);
        let mut gzip = Vec::new();
        for part in [first, second] {
            let mut member = GzBuilder::new()
                .mtime(0)
                .write(&mut gzip, Compression::fast());
            member.write_all(part).unwrap();
            member.finish().unwrap();
        }
        let extract = |case: &TempCase, bytes: &[u8]| {
            let path = case.path.join("app.tar.gz");
            fs::write(&path, bytes).unwrap();
            extract_archive_with_purpose_cancellable(
                &path,
                &case.materialized,
                4096,
                16,
                1024,
                true,
                Some(8),
                &tokio_util::sync::CancellationToken::new(),
                &mut None,
            )
        };

        let valid = TempCase::new("app-multi-gzip");
        let root = extract(&valid, &gzip).unwrap();
        assert_eq!(fs::read(root.join("app.json")).unwrap(), payload);

        let invalid = TempCase::new("app-multi-gzip-corrupt");
        let crc = gzip.len() - 8;
        gzip[crc] ^= 1;
        assert!(extract(&invalid, &gzip).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn package_archives_reject_links_for_both_purposes() {
        let case = TempCase::new("package-links");
        let archive = case.path.join("plugin.tar.gz");
        write_archive(
            &archive,
            &[
                TestEntry::dir("plugin"),
                TestEntry::file("plugin/plugin.json", br#"{"name":"mixed"}"#),
                TestEntry::file("plugin/bin/helper", b"data"),
                TestEntry::symlink("plugin/bin/contained", "helper"),
            ],
        );
        let error =
            extract_archive_with_purpose(&archive, &case.materialized, 4096, 16, 1024, true)
                .unwrap_err();
        assert!(error.to_string().contains("unsupported entry"));
        let native = TempCase::new("native-links");
        assert!(extract_archive_secure(&archive, &native.materialized, 4096, 16, 1024).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn plugin_symlink_cannot_redirect_later_archive_writes() {
        let case = TempCase::new("plugin-link-write");
        let archive = case.path.join("plugin.tar.gz");
        write_archive(
            &archive,
            &[
                TestEntry::dir("plugin"),
                TestEntry::symlink("plugin/assets", "../../escape"),
                TestEntry::file("plugin/assets/body", b"contained"),
            ],
        );
        assert!(
            extract_archive_with_purpose(&archive, &case.materialized, 4096, 16, 1024, true)
                .is_err()
        );
        assert!(!case.path.join("escape/body").exists());
    }

    #[cfg(unix)]
    #[test]
    fn plugin_nested_links_never_write_through_an_external_ancestor() {
        for nested in ["plugin/a/new-link", "plugin/a/new-dir/link"] {
            for ancestor_first in [true, false] {
                let case = TempCase::new("plugin-nested-link-write");
                let external = case.path.join("external");
                fs::create_dir(&external).unwrap();
                fs::write(external.join("sentinel"), b"unchanged").unwrap();
                let archive = case.path.join("plugin.tar.gz");
                let external_target = external.to_str().unwrap();
                let (first, second) = if ancestor_first {
                    (
                        TestEntry::symlink("plugin/a", external_target),
                        TestEntry::symlink(nested, "missing-target"),
                    )
                } else {
                    (
                        TestEntry::symlink(nested, "missing-target"),
                        TestEntry::symlink("plugin/a", external_target),
                    )
                };
                write_archive(
                    &archive,
                    &[
                        TestEntry::file("plugin/plugin.json", br#"{"name":"mixed"}"#),
                        first,
                        second,
                    ],
                );
                assert!(
                    extract_archive_with_purpose(
                        &archive,
                        &case.materialized,
                        4096,
                        16,
                        1024,
                        true
                    )
                    .is_err()
                );
                assert_eq!(fs::read(external.join("sentinel")).unwrap(), b"unchanged");
                assert_eq!(
                    fs::read_dir(&external).unwrap().count(),
                    1,
                    "no external directory or dangling link may be created"
                );
                assert!(
                    fs::symlink_metadata(case.materialized.join("plugin/a")).is_err(),
                    "reject the topology before creating even its first link"
                );
            }
        }
    }

    #[test]
    fn extract_skill_archive_materializes_valid_root() {
        let case = TempCase::new("valid");
        let archive = case.path.join("skill.tar.gz");
        write_archive(
            archive.as_path(),
            &[
                TestEntry::dir("valid-skill"),
                TestEntry::file("valid-skill/SKILL.md", b"---\nname: valid\n---\nbody"),
                TestEntry::file("valid-skill/scripts/run.sh", b"#!/bin/sh\n"),
            ],
        );

        let source_dir = extract_archive_secure(
            archive.as_path(),
            case.materialized.as_path(),
            1024,
            8,
            1024,
        )
        .and_then(validate_single_skill_root)
        .expect("valid archive should extract");

        assert_eq!(
            source_dir,
            fs::canonicalize(case.materialized.join("valid-skill")).expect("canonical source dir")
        );
        assert!(source_dir.join("SKILL.md").is_file());
    }

    #[test]
    fn secure_extraction_accepts_pack_shape_but_single_skill_validation_rejects_it() {
        let case = TempCase::new("missing-skill-md");
        let archive = case.path.join("skill.tar.gz");
        write_archive(
            archive.as_path(),
            &[
                TestEntry::file("pack/first/SKILL.md", b"---\nname: first\n---\n"),
                TestEntry::file("pack/second/SKILL.md", b"---\nname: second\n---\n"),
            ],
        );

        let source_dir = extract_archive_secure(
            archive.as_path(),
            case.materialized.as_path(),
            1024,
            8,
            1024,
        )
        .expect("safe pack-shaped archive should extract");
        assert!(source_dir.join("first/SKILL.md").is_file());
        assert!(source_dir.join("second/SKILL.md").is_file());

        let error = validate_single_skill_root(source_dir)
            .expect_err("single-skill validation must reject a pack-shaped archive")
            .to_string();

        assert!(error.contains("SKILL.md"));
    }

    #[test]
    fn extract_skill_archive_rejects_links_and_special_files() {
        for (name, entry) in [
            ("symlink", TestEntry::symlink("skill/link.md", "SKILL.md")),
            (
                "hardlink",
                TestEntry::hardlink("skill/hard.md", "skill/SKILL.md"),
            ),
            ("special", TestEntry::special("skill/device")),
        ] {
            let case = TempCase::new(name);
            let archive = case.path.join("skill.tar.gz");
            write_archive(
                archive.as_path(),
                &[
                    TestEntry::file("skill/SKILL.md", b"---\nname: skill\n---\n"),
                    entry,
                ],
            );

            let error = extract_archive_secure(
                archive.as_path(),
                case.materialized.as_path(),
                1024,
                8,
                1024,
            )
            .expect_err("unsafe entry should fail")
            .to_string();

            assert!(error.contains("unsupported entry"), "{name}: {error}");
        }
    }

    #[test]
    fn extract_skill_archive_rejects_duplicate_paths() {
        let case = TempCase::new("duplicate");
        let archive = case.path.join("skill.tar.gz");
        write_archive(
            archive.as_path(),
            &[
                TestEntry::file("skill/SKILL.md", b"---\nname: skill\n---\n"),
                TestEntry::file("skill/SKILL.md", b"duplicate"),
            ],
        );

        let error = extract_archive_secure(
            archive.as_path(),
            case.materialized.as_path(),
            1024,
            8,
            1024,
        )
        .expect_err("duplicate should fail")
        .to_string();

        assert!(error.contains("duplicate"));
    }

    #[test]
    fn extract_skill_archive_enforces_size_and_entry_limits() {
        let oversized = TempCase::new("oversized");
        let oversized_archive = oversized.path.join("skill.tar.gz");
        write_archive(
            oversized_archive.as_path(),
            &[TestEntry::file(
                "skill/SKILL.md",
                b"---\nname: skill\n---\nthis file is too large",
            )],
        );
        let oversized_error = extract_archive_secure(
            oversized_archive.as_path(),
            oversized.materialized.as_path(),
            1024,
            8,
            8,
        )
        .expect_err("oversized file should fail")
        .to_string();
        assert!(oversized_error.contains("per-file limit"));

        let too_many = TempCase::new("too-many");
        let too_many_archive = too_many.path.join("skill.tar.gz");
        write_archive(
            too_many_archive.as_path(),
            &[
                TestEntry::file("skill/SKILL.md", b"---\nname: skill\n---\n"),
                TestEntry::file("skill/a.txt", b"a"),
                TestEntry::file("skill/b.txt", b"b"),
            ],
        );
        let too_many_error = extract_archive_secure(
            too_many_archive.as_path(),
            too_many.materialized.as_path(),
            1024,
            2,
            1024,
        )
        .expect_err("entry limit should fail")
        .to_string();
        assert!(too_many_error.contains("entries"));

        // Raw TAR construction deliberately permits PAX effective size to
        // differ from the following regular header, as accepted by tar itself.
        let write_raw = |path: &Path, entries: &[(Header, Vec<u8>)]| {
            use std::io::Write;
            let mut gzip = GzBuilder::new()
                .mtime(0)
                .write(fs::File::create(path).unwrap(), Compression::default());
            for (header, body) in entries {
                gzip.write_all(header.as_bytes()).unwrap();
                gzip.write_all(body).unwrap();
                gzip.write_all(&vec![0; (512 - body.len() % 512) % 512])
                    .unwrap();
            }
            gzip.write_all(&[0; 1024]).unwrap();
            gzip.finish().unwrap();
        };
        let header = |path: &str, kind: u8, length: u64| {
            let mut h = if kind == b'L' {
                Header::new_gnu()
            } else {
                Header::new_ustar()
            };
            h.set_path(path).unwrap();
            h.set_entry_type(EntryType::new(kind));
            h.set_size(length);
            h.set_mode(0o644);
            h.set_cksum();
            h
        };
        let pax = TempCase::new("pax-effective-size");
        let path = pax.path.join("pax.tar.gz");
        write_raw(
            &path,
            &[
                (
                    header("PaxHeaders/data", b'x', 12),
                    b"12 size=128\n".to_vec(),
                ),
                (header("skill/data", b'0', 1), vec![b'x'; 128]),
            ],
        );
        let error = extract_archive_secure(&path, &pax.materialized, 1024, 8, 8).unwrap_err();
        assert!(format!("{error:#}").contains("per-file limit"));
        let valid = TempCase::new("pax-effective-positive");
        assert!(extract_archive_secure(&path, &valid.materialized, 1024, 8, 128).is_ok());
        assert_eq!(
            fs::read(valid.materialized.join("skill/data"))
                .unwrap()
                .len(),
            128
        );

        let extension = TempCase::new("hidden-extension");
        let path = extension.path.join("extension.tar.gz");
        let long_name = [b"skill/".as_slice(), &[b'a'; 100], &[0]].concat();
        write_raw(
            &path,
            &[
                (
                    header("././@LongLink", b'L', long_name.len() as u64),
                    long_name,
                ),
                (header("skill/data", b'0', 3), b"abc".to_vec()),
            ],
        );
        let positive = TempCase::new("extension-positive");
        assert!(extract_archive_secure(&path, &positive.materialized, 64, 4, 8).is_ok());
        let hidden = vec![b'a'; 2 * 1024 * 1024];
        write_raw(
            &path,
            &[(header("././@LongLink", b'L', hidden.len() as u64), hidden)],
        );
        let error = extract_archive_secure(&path, &extension.materialized, 64, 4, 8).unwrap_err();
        assert!(format!("{error:#}").contains("decoded size exceeds"));
    }

    #[test]
    fn secure_extraction_rejects_empty_and_multiple_roots() {
        let empty = TempCase::new("empty-archive");
        let empty_archive = empty.path.join("skill.tar.gz");
        write_archive(empty_archive.as_path(), &[]);
        let empty_error = extract_archive_secure(
            empty_archive.as_path(),
            empty.materialized.as_path(),
            1024,
            8,
            1024,
        )
        .expect_err("empty archive should fail")
        .to_string();
        assert!(empty_error.contains("empty"));

        let multiple = TempCase::new("multiple-roots");
        let multiple_archive = multiple.path.join("skill.tar.gz");
        write_archive(
            multiple_archive.as_path(),
            &[
                TestEntry::file("first/SKILL.md", b"first"),
                TestEntry::file("second/SKILL.md", b"second"),
            ],
        );
        let multiple_error = extract_archive_secure(
            multiple_archive.as_path(),
            multiple.materialized.as_path(),
            1024,
            8,
            1024,
        )
        .expect_err("multiple roots should fail")
        .to_string();
        assert!(multiple_error.contains("multiple top-level roots"));
    }

    #[test]
    fn pack_shape_preserves_exact_names_orders_members_and_ignores_nested_directories() {
        let case = TempCase::new("pack-shape-valid");
        let root = case.materialized.join("Exact Pack Name");
        fs::create_dir_all(root.join("z-member/assets/nested")).expect("create z member");
        fs::create_dir_all(root.join("a-member")).expect("create a member");
        fs::write(root.join("z-member/SKILL.md"), b"z").expect("write z skill");
        fs::write(root.join("a-member/SKILL.md"), b"a").expect("write a skill");
        fs::write(root.join("z-member/assets/nested/SKILL.md"), b"nested")
            .expect("write nested asset");

        let validated = validate_skill_pack_root(root).expect("valid pack shape");

        assert_eq!(validated.pack_name, "Exact Pack Name");
        assert_eq!(
            validated
                .members
                .iter()
                .map(|member| member.pack_member_key.as_str())
                .collect::<Vec<_>>(),
            vec!["a-member", "z-member"]
        );
    }

    #[test]
    fn pack_shape_accepts_one_member() {
        let case = TempCase::new("pack-shape-one");
        let root = case.materialized.join("pack");
        fs::create_dir_all(root.join("only")).expect("create member");
        fs::write(root.join("only/SKILL.md"), b"skill").expect("write skill");

        let validated = validate_skill_pack_root(root).expect("valid one-member pack");

        assert_eq!(validated.members.len(), 1);
        assert_eq!(validated.members[0].pack_member_key, "only");
    }

    #[test]
    fn materialized_preflight_normalizes_plain_description_without_touching_other_content() {
        let case = TempCase::new("normalize-description");
        let skill_dir = case.materialized.join("aso-router");
        fs::create_dir_all(skill_dir.as_path()).expect("create skill directory");
        fs::write(
            skill_dir.join("SKILL.md"),
            b"---\nname: aso-router\ndescription: Routes requests. Triggers: /aso\nmetadata:\n  version: 1.0.0\n---\nInstructions\n",
        )
        .expect("write malformed skill");

        normalize_materialized_skill_frontmatter(skill_dir.as_path())
            .expect("materialized preflight should normalize description");

        let normalized = fs::read_to_string(skill_dir.join("SKILL.md"))
            .expect("read normalized materialized skill");
        assert!(normalized.contains("description: >-\n  Routes requests. Triggers: /aso\n"));
        assert!(normalized.ends_with("---\nInstructions\n"));
        normalize_materialized_skill_frontmatter(skill_dir.as_path())
            .expect("normalization should be idempotent");
        assert_eq!(
            fs::read_to_string(skill_dir.join("SKILL.md"))
                .expect("read normalized materialized skill again"),
            normalized
        );
    }

    #[test]
    fn pack_shape_rejects_non_directory_empty_root_files_and_missing_member_skill() {
        let non_directory = TempCase::new("pack-root-file");
        let root_file = non_directory.materialized.join("pack");
        fs::write(root_file.as_path(), b"not a directory").expect("write root file");
        assert!(
            validate_skill_pack_root(root_file)
                .expect_err("file root should fail")
                .to_string()
                .contains("must be a directory")
        );

        let empty = TempCase::new("pack-root-empty");
        let empty_root = empty.materialized.join("pack");
        fs::create_dir_all(empty_root.as_path()).expect("create empty root");
        assert!(
            validate_skill_pack_root(empty_root)
                .expect_err("empty root should fail")
                .to_string()
                .contains("at least one")
        );

        for file_name in ["SKILL.md", "README.md", "LICENSE", ".DS_Store"] {
            let case = TempCase::new(file_name);
            let root = case.materialized.join("pack");
            fs::create_dir_all(root.join("member")).expect("create member");
            fs::write(root.join("member/SKILL.md"), b"skill").expect("write member skill");
            fs::write(root.join(file_name), b"root file").expect("write root file");
            let error = validate_skill_pack_root(root)
                .expect_err("root regular file should fail")
                .to_string();
            assert!(error.contains("only immediate child directories"));
        }

        let missing = TempCase::new("pack-member-missing-skill");
        let missing_root = missing.materialized.join("pack");
        fs::create_dir_all(missing_root.join("member/nested")).expect("create nested member");
        fs::write(missing_root.join("member/nested/SKILL.md"), b"nested")
            .expect("write nested skill");
        let error = validate_skill_pack_root(missing_root)
            .expect_err("member without direct SKILL.md should fail")
            .to_string();
        assert!(error.contains("member") && error.contains("direct SKILL.md"));
    }

    #[cfg(unix)]
    #[test]
    fn pack_shape_rejects_non_utf8_root_and_member_names() {
        use std::os::unix::ffi::OsStringExt;

        let invalid = std::ffi::OsString::from_vec(vec![b'n', 0xff]);
        let root_error = exact_utf8_component(invalid.as_os_str(), "pack root")
            .expect_err("non-UTF-8 root should fail")
            .to_string();
        let member_error = exact_utf8_component(invalid.as_os_str(), "pack member")
            .expect_err("non-UTF-8 member should fail")
            .to_string();

        assert!(root_error.contains("pack root name must be valid UTF-8"));
        assert!(member_error.contains("pack member name must be valid UTF-8"));
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_archive_names_are_rejected_without_lossy_persistence() {
        let invalid_root = TempCase::new("non-utf8-root-archive");
        let invalid_root_archive = invalid_root.path.join("pack.tar.gz");
        write_raw_archive(
            invalid_root_archive.as_path(),
            &[(b"\xff/member/SKILL.md", b"skill")],
        );
        let root_result = extract_archive_secure(
            invalid_root_archive.as_path(),
            invalid_root.materialized.as_path(),
            1024,
            8,
            1024,
        );
        if let Ok(invalid_root_source) = root_result {
            let root_error = validate_skill_pack_root(invalid_root_source)
                .expect_err("pack endpoint should reject a non-UTF-8 root")
                .to_string();
            assert!(root_error.contains("pack root name must be valid UTF-8"));
        }
        assert!(!invalid_root.materialized.join("\u{fffd}").exists());

        let invalid_member = TempCase::new("non-utf8-member-archive");
        let invalid_member_archive = invalid_member.path.join("pack.tar.gz");
        write_raw_archive(
            invalid_member_archive.as_path(),
            &[(b"pack/\xff/SKILL.md", b"skill")],
        );
        let member_result = extract_archive_secure(
            invalid_member_archive.as_path(),
            invalid_member.materialized.as_path(),
            1024,
            8,
            1024,
        );
        if let Ok(invalid_member_source) = member_result {
            let member_error = validate_skill_pack_root(invalid_member_source)
                .expect_err("pack endpoint should reject a non-UTF-8 member")
                .to_string();
            assert!(member_error.contains("pack member name must be valid UTF-8"));
        }
        assert!(!invalid_member.materialized.join("pack/\u{fffd}").exists());
    }

    #[cfg(unix)]
    #[test]
    fn extraction_does_not_collapse_distinct_roots_through_lossy_text() {
        let case = TempCase::new("lossy-root-collision");
        let archive = case.path.join("pack.tar.gz");
        write_raw_archive(
            archive.as_path(),
            &[
                (b"\xef\xbf\xbd/SKILL.md", b"skill"),
                (b"\xff/ignored.txt", b"ignored"),
            ],
        );

        let error = extract_archive_secure(
            archive.as_path(),
            case.materialized.as_path(),
            1024,
            8,
            1024,
        )
        .expect_err("byte-distinct top-level roots must remain distinct")
        .to_string();

        assert!(error.contains("multiple top-level roots"));
    }

    fn upload_frame(header: &SkillsUploadChunkHeader, chunk: &[u8]) -> Vec<u8> {
        let header_bytes = serde_json::to_vec(header).expect("encode header");
        let mut frame = Vec::with_capacity(8 + header_bytes.len() + chunk.len());
        frame.extend_from_slice(SKILL_UPLOAD_CHUNK_FRAME_MAGIC);
        frame.extend_from_slice(
            &u32::try_from(header_bytes.len())
                .expect("header length")
                .to_be_bytes(),
        );
        frame.extend_from_slice(header_bytes.as_slice());
        frame.extend_from_slice(chunk);
        frame
    }

    struct TempCase {
        path: PathBuf,
        materialized: PathBuf,
    }

    impl TempCase {
        fn new(name: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos();
            let path = std::env::temp_dir().join(format!("pioneer-upload-extract-{name}-{nanos}"));
            let materialized = path.join("materialized");
            fs::create_dir_all(materialized.as_path()).expect("create temp dirs");
            Self { path, materialized }
        }
    }

    impl Drop for TempCase {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(self.path.as_path());
        }
    }

    #[derive(Clone)]
    struct TestEntry {
        path: &'static str,
        kind: TestEntryKind,
    }

    #[derive(Clone)]
    enum TestEntryKind {
        Dir,
        File(&'static [u8]),
        Symlink(String),
        Hardlink(&'static str),
        Special,
    }

    impl TestEntry {
        fn dir(path: &'static str) -> Self {
            Self {
                path,
                kind: TestEntryKind::Dir,
            }
        }

        fn file(path: &'static str, contents: &'static [u8]) -> Self {
            Self {
                path,
                kind: TestEntryKind::File(contents),
            }
        }

        fn symlink(path: &'static str, target: &str) -> Self {
            Self {
                path,
                kind: TestEntryKind::Symlink(target.to_owned()),
            }
        }

        fn hardlink(path: &'static str, target: &'static str) -> Self {
            Self {
                path,
                kind: TestEntryKind::Hardlink(target),
            }
        }

        fn special(path: &'static str) -> Self {
            Self {
                path,
                kind: TestEntryKind::Special,
            }
        }
    }

    fn write_archive(path: &std::path::Path, entries: &[TestEntry]) {
        let file = fs::File::create(path).expect("create archive");
        let encoder = GzBuilder::new()
            .mtime(0)
            .write(file, Compression::default());
        let mut builder = Builder::new(encoder);
        for entry in entries {
            append_test_entry(&mut builder, entry);
        }
        builder
            .into_inner()
            .expect("finish tar")
            .finish()
            .expect("finish gzip");
    }

    #[cfg(unix)]
    fn write_raw_archive(path: &std::path::Path, entries: &[(&[u8], &[u8])]) {
        let file = fs::File::create(path).expect("create archive");
        let encoder = GzBuilder::new()
            .mtime(0)
            .write(file, Compression::default());
        let mut builder = Builder::new(encoder);
        for (entry_path, contents) in entries {
            let mut header = Header::new_gnu();
            set_test_header_path_bytes(&mut header, entry_path);
            header.set_entry_type(EntryType::Regular);
            header.set_size(u64::try_from(contents.len()).expect("content len"));
            header.set_uid(0);
            header.set_gid(0);
            header.set_mtime(0);
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append(&header, Cursor::new(*contents))
                .expect("append raw-path file");
        }
        builder
            .into_inner()
            .expect("finish tar")
            .finish()
            .expect("finish gzip");
    }

    fn append_test_entry<W: io::Write>(builder: &mut Builder<W>, entry: &TestEntry) {
        let mut header = Header::new_gnu();
        set_test_header_path(&mut header, entry.path);
        header.set_uid(0);
        header.set_gid(0);
        header.set_mtime(0);
        header.set_mode(0o644);

        match &entry.kind {
            TestEntryKind::Dir => {
                header.set_entry_type(EntryType::Directory);
                header.set_size(0);
                header.set_mode(0o755);
                header.set_cksum();
                builder
                    .append(&header, Cursor::new(Vec::<u8>::new()))
                    .expect("append dir");
            }
            TestEntryKind::File(contents) => {
                header.set_entry_type(EntryType::Regular);
                header.set_size(u64::try_from(contents.len()).expect("content len"));
                header.set_cksum();
                builder
                    .append(&header, Cursor::new(*contents))
                    .expect("append file");
            }
            TestEntryKind::Symlink(target) => {
                header.set_entry_type(EntryType::Symlink);
                header.set_size(0);
                if header.set_link_name(target).is_err() {
                    // macOS temporary roots can exceed GNU's fixed link field.
                    // Let the builder encode the long-link extension for them.
                    builder
                        .append_link(&mut header, entry.path, target)
                        .expect("append long symlink");
                } else {
                    header.set_cksum();
                    builder
                        .append(&header, Cursor::new(Vec::<u8>::new()))
                        .expect("append symlink");
                }
            }
            TestEntryKind::Hardlink(target) => {
                header.set_entry_type(EntryType::Link);
                header.set_size(0);
                header.set_link_name(target).expect("set hardlink target");
                header.set_cksum();
                builder
                    .append(&header, Cursor::new(Vec::<u8>::new()))
                    .expect("append hardlink");
            }
            TestEntryKind::Special => {
                header.set_entry_type(EntryType::Char);
                header.set_device_major(1).expect("set major");
                header.set_device_minor(3).expect("set minor");
                header.set_size(0);
                header.set_cksum();
                builder
                    .append(&header, Cursor::new(Vec::<u8>::new()))
                    .expect("append special");
            }
        }
    }

    fn set_test_header_path(header: &mut Header, path: &str) {
        if header.set_path(path).is_ok() {
            return;
        }

        let raw = path.as_bytes();
        assert!(raw.len() <= 100, "test path must fit tar name field");
        let bytes = header.as_mut_bytes();
        bytes[0..100].fill(0);
        bytes[0..raw.len()].copy_from_slice(raw);
    }

    #[cfg(unix)]
    fn set_test_header_path_bytes(header: &mut Header, path: &[u8]) {
        assert!(path.len() <= 100, "test path must fit tar name field");
        let bytes = header.as_mut_bytes();
        bytes[0..100].fill(0);
        bytes[0..path.len()].copy_from_slice(path);
    }

    #[test]
    fn extract_skill_archive_rejects_unsafe_path_entries() {
        for (name, path, failure, path_error) in [
            (
                "traversal",
                "../evil.txt",
                "traversal should fail",
                "parent traversal",
            ),
            (
                "absolute",
                "/tmp/evil.txt",
                "absolute path should fail",
                "absolute",
            ),
        ] {
            let case = TempCase::new(name);
            let archive = case.path.join("skill.tar.gz");
            write_archive(
                archive.as_path(),
                &[
                    TestEntry::file("skill/SKILL.md", b"---\nname: skill\n---\n"),
                    TestEntry::file(path, b"evil"),
                ],
            );
            let error = extract_archive_secure(
                archive.as_path(),
                case.materialized.as_path(),
                1024,
                8,
                1024,
            )
            .expect_err(failure)
            .to_string();
            assert!(error.contains(path_error) || error.contains("multiple top-level"));
        }
    }
}

impl MessageProcessor {
    async fn try_archive_write(
        &self,
        allowance: Arc<super::super::apps::storage::DiskReservation>,
        path: &Path,
    ) -> Result<super::super::apps::storage::ArchiveWriteAdmission> {
        let storage = self.app_storage.clone();
        let path = path.to_owned();
        super::prepare(move || storage.begin_archive_write(allowance, &path)).await?
    }

    /// Wait for admission within the caller's existing deadline, before any write.
    async fn wait_archive_write(
        &self,
        space: &Arc<super::super::apps::storage::DiskReservation>,
        path: &Path,
        mut waiting_for_admission: Option<&mut bool>,
    ) -> Result<super::super::apps::storage::ArchiveWrite> {
        use super::super::apps::storage::ArchiveWriteAdmission;

        loop {
            match self.try_archive_write(space.clone(), path).await? {
                ArchiveWriteAdmission::Pending(changed) => {
                    if let Some(waiting) = waiting_for_admission.as_deref_mut() {
                        *waiting = true;
                    }
                    changed.await;
                }
                ArchiveWriteAdmission::Ready(write) => {
                    if let Some(waiting) = waiting_for_admission.as_deref_mut() {
                        *waiting = false;
                    }
                    return Ok(write);
                }
            }
        }
    }

    /// Register a finalized delivery session after checking the entire bounded byte stream.
    pub(in crate::message) async fn stage_registry_upload(
        &self,
        context: &RequestContext,
        request: &RequestId,
        workspace: &str,
        mut response: reqwest::Response,
        deadline: tokio::time::Instant,
        size: u64,
        expected: &str,
    ) -> std::result::Result<SkillUploadSessionRecord, JsonRpcErrorResponse> {
        use crate::message::{
            apps::storage::{AppStorage, wait_for_disk},
            packages::plugin_error,
        };
        use std::io::Write;

        let invalid = || plugin_error(request, "apps.registry_verification_failed");
        let delivery = self.package_delivery_context();
        let upload_id = pioneer_protocol::generate_id(21);
        let directory = delivery
            .upload_root
            .join(sanitize_workspace_id_component(workspace))
            .join(&upload_id);
        let payload = directory.join("payload.tar.gz");
        let storage_error =
            |error: anyhow::Error| plugin_error(request, AppStorage::error_code(&error));
        let space = Arc::new(
            wait_for_disk(deadline, || {
                let storage = self.app_storage.clone();
                let staged = directory.clone();
                async move {
                    super::prepare(move || storage.reserve_upload_archive(&staged, size)).await?
                }
            })
            .await
            .map_err(storage_error)?,
        );
        let mut waiting_for_admission = false;
        let download = async {
            let staged = directory.clone();
            let write = self
                .wait_archive_write(&space, &directory, Some(&mut waiting_for_admission))
                .await
                .map_err(storage_error)?;
            let mut writer = super::prepare(move || -> Result<_> {
                let _write = write;
                let mut cleanup = super::TemporaryDirectory::new()?;
                fs::create_dir_all(staged.parent().context("upload parent missing")?)?;
                fs::create_dir(&staged)?;
                cleanup.remove_on_drop(staged.clone());
                let file = fs::File::create(staged.join("payload.tar.gz"))?;
                Ok((file, cleanup))
            })
            .await
            .and_then(|result| result)
            .map_err(storage_error)?;

            let mut total = 0;
            let mut digest = Sha256::new(&digest::SHA256);
            // The archive remains reserved between chunks, when there is no
            // writer to exclude an SDK launch on the same pool.
            while let Some(chunk) = response.chunk().await.map_err(|_| invalid())? {
                let bytes = chunk.len() as u64;
                if bytes > size - total {
                    return Err(invalid());
                }
                digest.update(&chunk);
                let write = self
                    .wait_archive_write(&space, &payload, Some(&mut waiting_for_admission))
                    .await
                    .map_err(storage_error)?;
                // The worker retains both the write admission (including its
                // reservation) and the scratch owner if the request times out.
                writer = super::prepare(move || {
                    writer.0.write_all(&chunk)?;
                    write.record_file_allocation(&writer.0);
                    Ok::<_, std::io::Error>(writer)
                })
                .await
                .and_then(|result| result.map_err(Into::into))
                .map_err(|_| invalid())?;
                total += bytes;
            }
            if total != size || hex::encode(digest.finish()) != expected {
                return Err(invalid());
            }
            let write = self
                .wait_archive_write(&space, &payload, Some(&mut waiting_for_admission))
                .await
                .map_err(storage_error)?;
            super::prepare(move || {
                let (file, cleanup) = writer;
                file.sync_all()?;
                write.record_file_allocation(&file);
                drop(file);
                Ok::<_, std::io::Error>(cleanup)
            })
            .await
            .and_then(|result| result.map_err(Into::into))
            .map_err(|_| invalid())
        };
        let completed = tokio::time::timeout_at(deadline, download).await;
        let mut cleanup = completed.map_err(|_| {
            if waiting_for_admission {
                plugin_error(request, "apps.install_busy")
            } else {
                invalid()
            }
        })??;

        let now = now_timestamp_secs();
        let record = SkillUploadSessionRecord {
            purpose: SkillUploadPurpose::App.as_str().into(),
            upload_id,
            workspace_id: workspace.into(),
            connection_id: context.connection_id(),
            status: UPLOAD_STATUS_FINALIZED.into(),
            file_name: "registry.tar.gz".into(),
            archive_format: SkillArchiveFormat::TarGz.as_str().into(),
            compressed_size_bytes: size,
            received_bytes: size,
            sha256: expected.into(),
            payload_path: payload.to_string_lossy().into(),
            created_at_unix: now,
            expires_at_unix: now
                .saturating_add(i64::try_from(delivery.upload_ttl_secs).unwrap_or(3600)),
            finalized_at_unix: Some(now),
            consumed_at_unix: None,
            aborted_at_unix: None,
        };
        // Once dispatch begins, control reconciliation owns orphan cleanup.
        cleanup.preserve();
        self.crud_store
            .insert_skill_upload_session(&record)
            .await
            .map_err(|_| plugin_error(request, "plugins.install_failed"))?;
        self.skill_upload_owners.lock().await.insert(
            record.upload_id.clone(),
            SkillUploadOwner {
                owner: AuthenticatedTransferOwner::from_request_context(context),
                archive_space: None,
                app_preview: Default::default(),
            },
        );
        Ok(record)
    }

    pub(in crate::message) async fn discard_registry_upload(
        &self,
        upload: &SkillUploadSessionRecord,
    ) {
        let _lock = self.acquire_skill_upload_lock(&upload.upload_id).await;
        self.invalidate_upload(&upload.upload_id, now_timestamp_secs(), upload)
            .await;
        self.skill_upload_owners
            .lock()
            .await
            .remove(&upload.upload_id);
    }
}
