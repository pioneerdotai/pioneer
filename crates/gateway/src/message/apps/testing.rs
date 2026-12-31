//! A test is a private, expiring release. Only the active slot is visible to
//! App View. The backend can authenticate while a candidate is starting.
//! No test is published to workspace package, component or release catalogs.
use super::MessageProcessor;
use crate::message::now_timestamp_secs as now;
use anyhow::{Context, Result, ensure};
use pioneer_crud::PackageRecord;
use pioneer_protocol::PackageKind;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{fs, io::AsyncWriteExt};

pub(super) const TTL: i64 = 24 * 3600;
pub(super) const LIMIT: usize = 8;

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Debug)]
pub(super) enum Slot {
    Original,
    A,
    B,
}
impl Slot {
    fn key(self) -> &'static str {
        match self {
            Self::Original => "original",
            Self::A => "a",
            Self::B => "b",
        }
    }
    pub fn next(self) -> Self {
        if self == Self::A { Self::B } else { Self::A }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Release {
    pub slot: Slot,
    pub package: Value,
    pub fingerprint: String,
    pub manifest: Value,
    pub components: Vec<Value>,
    pub diagnostics: Vec<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Test {
    pub id: String,
    pub workspace: String,
    pub owner: String,
    pub request_key: String,
    pub request_hash: String,
    pub source: Option<(String, i64)>,
    pub expires: i64,
    pub revision: i64,
    pub original: Option<Release>,
    pub active: Option<Release>,
    pub candidate: Option<Release>,
    pub deleting: bool,
    pub failure: Option<String>,
}

pub(super) fn valid(id: &str) -> bool {
    id.len() == 21 && id.starts_with("Tst") && id.bytes().all(|b| b.is_ascii_alphanumeric())
}

pub(in crate::message) fn is_test(p: &PackageRecord) -> bool {
    valid(&p.id) && p.source_upload_id.starts_with("test:")
}

impl Test {
    pub fn available(&self) -> bool {
        !self.deleting && self.expires > now()
    }
    fn tenant(&self, slot: Slot) -> String {
        format!("test:{}:{}", self.id, slot.key())
    }
    pub fn dir(&self, mp: &MessageProcessor, slot: Slot) -> PathBuf {
        mp.tests_home().join(&self.id).join(slot.key())
    }

    pub fn parent(&self, mp: &MessageProcessor, r: &Release) -> Result<PackageRecord> {
        let dir = self.dir(mp, r.slot);
        let time = chrono::Utc::now().fixed_offset();
        let name = r.manifest["slug"]
            .as_str()
            .context("apps.invalid_manifest")?
            .to_owned();
        Ok(PackageRecord {
            kind: PackageKind::App,
            id: self.id.clone(),
            workspace_id: self.workspace.clone(),
            name,
            version: r.manifest["version"].as_str().map(str::to_owned),
            app_manifest_json: Some(r.manifest.to_string()),
            app_registry_origin_json: None,
            app_localizations_json: None,
            source_upload_id: self.tenant(r.slot),
            package_path: dir.join("package").to_string_lossy().into_owned(),
            data_path: dir.join("data").to_string_lossy().into_owned(),
            package_fingerprint: r.fingerprint.clone(),
            enabled: true,
            allow_implicit_invocation: false,
            state: "installed".into(),
            revision: self.revision
                + i64::from(self.active.as_ref().is_none_or(|a| a.slot != r.slot)),
            pending_json: None,
            last_error: None,
            operation_error_json: None,
            created_at: time,
            updated_at: time,
            display_name: None,
            short_description: None,
            description: None,
            long_description: None,
            developer_name: None,
            author_name: None,
            author_email: None,
            author_url: None,
            homepage: None,
            repository: None,
            documentation_url: None,
            support_url: None,
            privacy_policy_url: None,
            terms_of_service_url: None,
            license: None,
            category: None,
            brand_color: None,
            logo_path: None,
            logo_revision: None,
            composer_icon_path: None,
            composer_icon_revision: None,
        })
    }

    pub async fn save(&self, mp: &MessageProcessor) -> Result<()> {
        let root = mp.tests_home().join(&self.id);
        let (file, tmp) = tempfile::NamedTempFile::new_in(&root)?.into_parts();
        let mut f = fs::File::from_std(file);
        f.write_all(&serde_json::to_vec(self)?).await?;
        f.sync_all().await?;
        drop(f);
        tmp.persist(root.join("state.json"))?;
        #[cfg(unix)]
        fs::File::open(&root).await?.sync_all().await?;
        Ok(())
    }

    pub async fn clear(&self, mp: &MessageProcessor, slot: Slot) -> Result<()> {
        let path = self.dir(mp, slot);
        if fs::try_exists(&path).await? {
            mp.app_resources
                .purge_test(&self.workspace, &self.tenant(slot))
                .await?;
            crate::message::package_delivery::prepare_cancellable(move |_| {
                pioneer_skills::remove_owned_package_tree(&path)?;
                Ok(())
            })
            .await?;
        }
        Ok(())
    }
    pub async fn remove(&mut self, mp: &MessageProcessor) -> Result<()> {
        self.deleting = true;
        self.save(mp).await?;
        mp.stop_app_runtime(&self.id).await?;
        for slot in [Slot::A, Slot::B, Slot::Original] {
            self.clear(mp, slot).await?;
        }
        fs::remove_dir_all(mp.tests_home().join(&self.id)).await?;
        Ok(())
    }
}

pub(super) async fn private_dir(path: &Path) -> Result<()> {
    let mut dir = fs::DirBuilder::new();
    #[cfg(unix)]
    dir.mode(0o700);
    dir.recursive(true).create(path).await?;
    ensure!(
        fs::symlink_metadata(path).await?.is_dir(),
        "apps.invalid_test"
    );
    Ok(())
}

impl MessageProcessor {
    pub(super) fn tests_home(&self) -> PathBuf {
        self.artifact_runtime_home.join("app-tests")
    }

    pub(super) async fn read_test(&self, id: &str) -> Result<Option<Test>> {
        if !valid(id) {
            return Ok(None);
        }
        let dir = self.tests_home().join(id);
        if !fs::try_exists(&dir).await? {
            return Ok(None);
        }
        ensure!(
            fs::symlink_metadata(&dir).await?.is_dir(),
            "apps.invalid_test"
        );
        let file = dir.join("state.json");
        if !fs::try_exists(&file).await? {
            return Ok(None);
        }
        ensure!(
            fs::symlink_metadata(&file).await?.is_file(),
            "apps.invalid_test"
        );
        let test: Test = serde_json::from_slice(&fs::read(file).await?)?;
        ensure!(test.id == id, "apps.invalid_test");
        Ok(Some(test))
    }

    pub(super) async fn test_ids(&self) -> Result<Vec<String>> {
        let mut ids = Vec::new();
        let root = self.tests_home();
        if fs::try_exists(&root).await? {
            ensure!(
                fs::symlink_metadata(&root).await?.is_dir(),
                "apps.invalid_test"
            );
            let mut files = fs::read_dir(root).await?;
            while let Some(entry) = files.next_entry().await? {
                if let Ok(id) = entry.file_name().into_string()
                    && valid(&id)
                    && entry.file_type().await?.is_dir()
                {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();
        Ok(ids)
    }

    /// Backend callers have already presented the execution credential.
    /// A view always supplies the authenticated principal.
    pub(super) async fn app_execution_parent(
        &self,
        id: &str,
        viewer: Option<&crate::auth::AuthenticatedSessionPrincipal>,
    ) -> Result<Option<PackageRecord>> {
        if let Some(parent) = self.crud_store.find_package_installation(id).await? {
            return Ok(Some(parent));
        }
        let Some(t) = self.read_test(id).await? else {
            return Ok(None);
        };
        ensure!(t.available(), "apps.unavailable");
        if let Some(principal) = viewer {
            ensure!(
                principal.kind == pioneer_protocol::PrincipalKind::Superuser
                    && principal.principal_id.as_str() == t.owner
                    && t.candidate.is_none(),
                "apps.unavailable"
            );
            self.admit_app_management(principal, &t.workspace).await?;
        }
        t.candidate
            .as_ref()
            .or(t.active.as_ref())
            .map(|r| t.parent(self, r))
            .transpose()
    }

    #[cfg(not(all(target_os = "macos", target_arch = "x86_64")))]
    pub(in crate::message) async fn sweep_app_tests(&self) -> Duration {
        let mut due = TTL;
        let Ok(ids) = self.test_ids().await else {
            return Duration::from_secs(60);
        };
        for id in ids {
            let Ok(_guard) = self.plugin_mutation_lock(&id).await.try_lock_owned() else {
                due = due.min(10);
                continue;
            };
            let result: Result<()> = async {
                let Some(mut t) = self.read_test(&id).await? else {
                    // No resources can be allocated before initial state publication.
                    fs::remove_dir_all(self.tests_home().join(&id)).await?;
                    return Ok(());
                };
                let workspace = pioneer_crud::resolve_workspace_authorization_scope(
                    &self.crud_store.database_connection(),
                    &t.workspace,
                )
                .await?;
                if !t.available() || t.active.is_none() || workspace.is_none() {
                    return t.remove(self).await;
                }
                if !workspace.is_some_and(|w| w.is_active) {
                    self.stop_app_runtime(&id).await?;
                }
                if t.candidate.take().is_some() {
                    self.stop_app_runtime(&id).await?;
                    t.failure = Some("apps.test_interrupted".into());
                    t.save(self).await?;
                }
                let retired = t.active.as_ref().context("apps.invalid_test")?.slot.next();
                t.clear(self, retired).await?;
                due = due.min(t.expires - now());
                Ok(())
            }
            .await;
            if result.is_err() {
                due = due.min(30);
                tracing::warn!(test_id=%id,"App test cleanup pending");
            }
        }
        Duration::from_secs(due.max(1) as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_names_are_single_components_and_active_slots_exclude_the_baseline() {
        assert!(valid("Tst0123456789abcdef01"));
        for id in [
            "Tst",
            "Tst../outside",
            "../Tst0123456789abcdef01",
            "Tst0123456789abcde/01",
        ] {
            assert!(!valid(id));
        }
        assert_eq!(Slot::Original.next(), Slot::A);
        assert_eq!(Slot::A.next(), Slot::B);
        assert_eq!(Slot::B.next(), Slot::A);
    }
}
