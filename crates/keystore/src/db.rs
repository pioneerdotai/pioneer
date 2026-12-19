use std::{collections::HashMap, path::PathBuf, sync::Arc};

use db_keystore::{DbKeyStore as RawDbKeyStore, DbKeyStoreConfig as RawDbKeyStoreConfig};
use keyring_core::api::CredentialStoreApi;
use serde::{Deserialize, Serialize};

use crate::{
    KeystoreError, Result, SecretEntryMeta, SecretFilter, SecretId, SecretKind, SecretMeta,
    SecretStore, ensure_keystore_sqlite_files, ensure_private_runtime_dir, id::filter_matches,
};

const METADATA_SCHEMA: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbKeyStoreConfig {
    pub path: PathBuf,
}

impl DbKeyStoreConfig {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn for_runtime_home(runtime_home: impl Into<PathBuf>) -> Self {
        Self {
            path: runtime_home.into().join("keystore.db"),
        }
    }
}

#[derive(Clone)]
pub struct DbKeyStore {
    db: Arc<RawDbKeyStore>,
}

impl DbKeyStore {
    pub fn open(config: DbKeyStoreConfig) -> Result<Self> {
        if let Some(parent) = config
            .path
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
        {
            ensure_private_runtime_dir(parent)?;
        }

        let db = open_raw_store(&config)?;

        ensure_keystore_sqlite_files(&config.path)?;

        Ok(Self { db })
    }

    fn raw_store(&self) -> &Arc<RawDbKeyStore> {
        &self.db
    }

    fn read_entry(&self, db: &RawDbKeyStore, id: &SecretId) -> Result<keyring_core::Entry> {
        db.build(id.service(), id.user(), None)
            .map_err(|err| KeystoreError::ReadFailed(err.to_string()))
    }
}

fn open_raw_store(config: &DbKeyStoreConfig) -> Result<Arc<RawDbKeyStore>> {
    RawDbKeyStore::new(RawDbKeyStoreConfig {
        path: config.path.clone(),
        encryption_opts: None,
        allow_ambiguity: false,
        vfs: None,
        index_always: false,
    })
    .map_err(|err| KeystoreError::OpenFailed(err.to_string()))
}

fn mutation_failure(
    error: keyring_core::Error,
    failure: fn(String) -> KeystoreError,
) -> KeystoreError {
    use std::{error::Error as _, io};
    let mut cause = error.source();
    while let Some(source) = cause {
        if source
            .downcast_ref::<io::Error>()
            .is_some_and(|io| io.kind() == io::ErrorKind::StorageFull)
            || matches!(
                source.downcast_ref::<turso::Error>(),
                Some(
                    turso::Error::DatabaseFull(_)
                        | turso::Error::IoError(io::ErrorKind::StorageFull, _)
                )
            )
        {
            return KeystoreError::StorageFull;
        }
        cause = source.source();
    }
    failure(error.to_string())
}

impl SecretStore for DbKeyStore {
    fn get_string(&self, id: &SecretId) -> Result<Option<String>> {
        let db = self.raw_store();
        let entry = self.read_entry(db, id)?;
        match entry.get_password() {
            Ok(value) => Ok(Some(value)),
            Err(err) if is_not_found(&err) => Ok(None),
            Err(err) => Err(KeystoreError::ReadFailed(err.to_string())),
        }
    }

    fn put_string(&self, id: &SecretId, value: &str, meta: SecretMeta) -> Result<()> {
        let db = self.raw_store();
        let comment = encode_meta(&meta)?;
        let entry = db
            .build(id.service(), id.user(), None)
            .map_err(|error| mutation_failure(error, KeystoreError::WriteFailed))?;

        entry
            .set_password(value)
            .map_err(|error| mutation_failure(error, KeystoreError::WriteFailed))?;

        let attrs = HashMap::from([("comment", comment.as_str())]);
        entry
            .update_attributes(&attrs)
            .map_err(|error| mutation_failure(error, KeystoreError::WriteFailed))
    }

    fn delete(&self, id: &SecretId) -> Result<bool> {
        let db = self.raw_store();
        let entry = db
            .build(id.service(), id.user(), None)
            .map_err(|error| mutation_failure(error, KeystoreError::DeleteFailed))?;

        match entry.delete_credential() {
            Ok(()) => Ok(true),
            Err(err) if is_not_found(&err) => Ok(false),
            Err(error) => Err(mutation_failure(error, KeystoreError::DeleteFailed)),
        }
    }

    fn exists(&self, id: &SecretId) -> Result<bool> {
        let db = self.raw_store();
        let entry = self.read_entry(db, id)?;
        match entry.get_attributes() {
            Ok(_) => Ok(true),
            Err(err) if is_not_found(&err) => Ok(false),
            Err(err) => Err(KeystoreError::ReadFailed(err.to_string())),
        }
    }

    fn user_secret_meta(&self, id: &SecretId) -> Result<Option<crate::UserSecretMeta>> {
        let entry = self.read_entry(self.raw_store(), id)?;
        let attrs = match entry.get_attributes() {
            Ok(attrs) => attrs,
            Err(err) if is_not_found(&err) => return Ok(None),
            Err(err) => return Err(KeystoreError::ReadFailed(err.to_string())),
        };
        Ok(decode_meta(attrs.get("comment").map(String::as_str))?
            .filter(|m| m.kind == SecretKind::UserSecret)
            .and_then(|m| m.user_secret))
    }

    fn list(&self, filter: SecretFilter) -> Result<Vec<SecretEntryMeta>> {
        let db = self.raw_store();
        let entries = db
            .search(&HashMap::new())
            .map_err(|err| KeystoreError::ListFailed(err.to_string()))?;

        let mut metas = Vec::new();
        for entry in entries {
            let Some((service, user)) = entry.get_specifiers() else {
                continue;
            };
            let id = SecretId::from_service_user(service, user)
                .map_err(|err| KeystoreError::ListFailed(err.to_string()))?;
            let attrs = entry
                .get_attributes()
                .map_err(|err| KeystoreError::ListFailed(err.to_string()))?;
            let meta = decode_meta(attrs.get("comment").map(String::as_str))?;
            let kind = meta
                .as_ref()
                .map(|meta| meta.kind)
                .or_else(|| SecretKind::from_service(id.service()));

            if !filter_matches(&id, kind, &filter) {
                continue;
            }

            metas.push(match meta {
                Some(meta) => SecretEntryMeta::from_meta(id, meta),
                None => SecretEntryMeta {
                    user_secret: None,
                    id,
                    kind,
                    label: None,
                    created_at_unix: None,
                    updated_at_unix: None,
                },
            });
        }

        metas.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(metas)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct StoredSecretMeta {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    user_secret: Option<crate::UserSecretMeta>,
    schema: u8,
    kind: SecretKind,
    label: Option<String>,
    created_at_unix: i64,
    updated_at_unix: i64,
}

#[derive(Debug, Deserialize)]
struct StoredSecretMetaWire {
    user_secret: Option<crate::UserSecretMeta>,
    schema: u8,
    kind: String,
    label: Option<String>,
    created_at_unix: i64,
    updated_at_unix: i64,
}

impl From<SecretMeta> for StoredSecretMeta {
    fn from(value: SecretMeta) -> Self {
        Self {
            schema: METADATA_SCHEMA,
            user_secret: value.user_secret,
            kind: value.kind,
            label: value.label,
            created_at_unix: value.created_at_unix,
            updated_at_unix: value.updated_at_unix,
        }
    }
}

fn encode_meta(meta: &SecretMeta) -> Result<String> {
    serde_json::to_string(&StoredSecretMeta::from(meta.clone()))
        .map_err(|err| KeystoreError::MetadataDecodeFailed(err.to_string()))
}

fn decode_meta(comment: Option<&str>) -> Result<Option<SecretMeta>> {
    let Some(comment) = comment.filter(|comment| !comment.is_empty()) else {
        return Ok(None);
    };

    let meta = serde_json::from_str::<StoredSecretMetaWire>(comment)
        .map_err(|err| KeystoreError::MetadataDecodeFailed(err.to_string()))?;
    if meta.schema != METADATA_SCHEMA {
        return Err(KeystoreError::MetadataDecodeFailed(format!(
            "unsupported metadata schema {}",
            meta.schema
        )));
    }

    let Ok(kind) = serde_json::from_value::<SecretKind>(serde_json::Value::String(meta.kind))
    else {
        // Secret kinds can be retired while their credential entries still
        // exist in an older runtime home. Keep service-based enumeration
        // available so the owning upgrade path can delete those entries.
        return Ok(None);
    };

    Ok(Some(SecretMeta {
        user_secret: meta.user_secret,
        kind,
        label: meta.label,
        created_at_unix: meta.created_at_unix,
        updated_at_unix: meta.updated_at_unix,
    }))
}

fn is_not_found(err: &keyring_core::Error) -> bool {
    matches!(err, keyring_core::Error::NoEntry)
}

#[cfg(test)]
mod tests {
    use crate::{SecretKind, SecretStore};

    use super::*;

    fn meta(kind: SecretKind, label: &str, created_at: i64, updated_at: i64) -> SecretMeta {
        SecretMeta {
            user_secret: None,
            kind,
            label: Some(label.to_owned()),
            created_at_unix: created_at,
            updated_at_unix: updated_at,
        }
    }

    fn open_temp_store() -> (tempfile::TempDir, DbKeyStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store =
            DbKeyStore::open(DbKeyStoreConfig::for_runtime_home(dir.path())).expect("open store");
        (dir, store)
    }

    #[test]
    fn user_metadata_coexists_with_unlabelled_legacy_entries() {
        let legacy =
            r#"{"schema":1,"kind":"provider_api_key","created_at_unix":1,"updated_at_unix":2}"#;
        let provider = decode_meta(Some(legacy)).unwrap().unwrap();
        assert!(provider.label.is_none());
        assert!(provider.user_secret.is_none());
        assert!(!encode_meta(&provider).unwrap().contains("user_secret"));
        assert_eq!(decode_meta(None).unwrap(), None);

        let (_dir, store) = open_temp_store();
        let provider_id =
            SecretId::from_service_user(SecretKind::ProviderApiKey.service(), "legacy").unwrap();
        store
            .put_string(&provider_id, "old", provider.clone())
            .unwrap();
        let id = SecretId::user_secret("ws", "account", "report").unwrap();
        let mut meta = SecretMeta::new(SecretKind::UserSecret, None, 3);
        meta.user_secret = Some(crate::UserSecretMeta {
            name: "report".into(),
            description: "Read reports".into(),
            origin: Some("https://api.example.org".into()),
            account: None,
            environment: None,
            header: None,
            method: None,
            path: None,
        });
        store.put_string(&id, "private", meta.clone()).unwrap();
        store.put_string(&provider_id, "rotated", provider).unwrap();
        assert_eq!(
            store.get_string(&provider_id).unwrap().as_deref(),
            Some("rotated")
        );
        assert_eq!(
            store
                .list(SecretFilter::Kind(SecretKind::UserSecret))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(store.user_secret_meta(&id).unwrap(), meta.user_secret);
        assert_eq!(store.user_secret_meta(&provider_id).unwrap(), None);
        assert!(store.delete(&id).unwrap());
        assert!(store.exists(&provider_id).unwrap());
    }

    #[test]
    fn delete_failure_preserves_the_structured_disk_full_error() {
        let full = keyring_core::Error::PlatformFailure(Box::new(turso::Error::DatabaseFull(
            "fixture delete".into(),
        )));
        assert_eq!(
            mutation_failure(full, KeystoreError::DeleteFailed),
            KeystoreError::StorageFull
        );
        let denied = keyring_core::Error::PlatformFailure(Box::new(std::io::Error::from(
            std::io::ErrorKind::PermissionDenied,
        )));
        assert!(matches!(
            mutation_failure(denied, KeystoreError::DeleteFailed),
            KeystoreError::DeleteFailed(_)
        ));
    }

    #[test]
    fn retired_secret_metadata_remains_listable_and_deletable_by_service() {
        let (_dir, store) = open_temp_store();
        let raw = store.raw_store();
        for (service, user, kind) in [
            (
                "pioneer.desktop.gateway_auth_token",
                "remote-123",
                "desktop_gateway_auth_token",
            ),
            (
                "pioneer.gateway.superuser_jwt_token",
                "superuser",
                "superuser_jwt_token",
            ),
        ] {
            let entry = raw.build(service, user, None).expect("build retired entry");
            entry
                .set_password("retired-secret")
                .expect("write retired entry");
            let comment = format!(
                r#"{{"schema":1,"kind":"{kind}","label":"Legacy Gateway","created_at_unix":1,"updated_at_unix":2}}"#
            );
            entry
                .update_attributes(&HashMap::from([("comment", comment.as_str())]))
                .expect("write retired metadata");

            let entries = store
                .list(SecretFilter::Service(service.to_owned()))
                .expect("list retired service");
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].id.service(), service);
            assert_eq!(entries[0].id.user(), user);
            assert_eq!(entries[0].kind, None);
            assert!(store.delete(&entries[0].id).expect("delete retired entry"));
            assert!(
                store
                    .list(SecretFilter::Service(service.to_owned()))
                    .expect("list deleted retired service")
                    .is_empty()
            );
        }
    }

    #[test]
    fn open_temp_keystore_db() {
        let (dir, _store) = open_temp_store();

        assert!(dir.path().join("keystore.db").exists());
    }

    #[test]
    fn clones_reuse_backend_across_operations() {
        let (_dir, store) = open_temp_store();
        let backend = Arc::clone(store.raw_store());
        let cloned = store.clone();
        let id = SecretId::provider_api_key("openrouter").expect("id");

        for handle in [&store, &cloned, &store, &cloned] {
            assert!(Arc::ptr_eq(&backend, handle.raw_store()));
            assert_eq!(handle.get_string(&id).expect("read missing"), None);
            assert!(Arc::ptr_eq(&backend, handle.raw_store()));
        }
    }

    #[test]
    fn open_rejects_invalid_runtime_directory_and_backend() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file_as_parent = dir.path().join("not-a-directory");
        std::fs::write(&file_as_parent, b"blocked").expect("create blocked parent");

        assert!(matches!(
            DbKeyStore::open(DbKeyStoreConfig::for_runtime_home(&file_as_parent)),
            Err(KeystoreError::PermissionFailed(_))
        ));

        let directory_as_db = dir.path().join("keystore.db");
        std::fs::create_dir(&directory_as_db).expect("create invalid backend path");
        assert!(matches!(
            DbKeyStore::open(DbKeyStoreConfig::new(directory_as_db)),
            Err(KeystoreError::OpenFailed(_))
        ));
    }

    #[test]
    fn open_requires_sqlite_file_permissions_before_returning_store() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = DbKeyStoreConfig::for_runtime_home(dir.path());
        let invalid_sidecar = dir.path().join("keystore.db-shm");
        // The file backend does not use SQLite's -shm file. Its constructor
        // succeeds, but our subsequent permission check must reject this path.
        std::fs::create_dir(&invalid_sidecar).expect("create invalid sidecar");
        drop(open_raw_store(&config).expect("backend opens with invalid sidecar"));

        assert!(matches!(
            DbKeyStore::open(config.clone()),
            Err(KeystoreError::PermissionFailed(_))
        ));

        std::fs::remove_dir(&invalid_sidecar).expect("remove invalid sidecar");
        let store = DbKeyStore::open(config).expect("open after permission failure");
        let id = SecretId::provider_api_key("openrouter").expect("id");
        assert_eq!(store.get_string(&id).expect("read missing"), None);
    }

    #[test]
    fn live_handles_do_not_hold_the_keystore_file_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = DbKeyStoreConfig::for_runtime_home(dir.path());
        let first = DbKeyStore::open(config.clone()).expect("open first");
        let second = DbKeyStore::open(config).expect("open second");
        let second_clone = second.clone();
        let id = SecretId::provider_api_key("openrouter").expect("id");

        assert_eq!(second_clone.get_string(&id).expect("read missing"), None);
        first
            .put_string(
                &id,
                "shared-secret",
                meta(SecretKind::ProviderApiKey, "openrouter", 1, 1),
            )
            .expect("write through first handle");

        assert_eq!(
            second.get_string(&id).expect("read through second handle"),
            Some("shared-secret".to_owned())
        );
        assert_eq!(
            second_clone.get_string(&id).expect("read through clone"),
            Some("shared-secret".to_owned())
        );
        let entries = first
            .list(SecretFilter::All)
            .expect("list before overwrite");
        assert_eq!(entries[0].label.as_deref(), Some("openrouter"));

        second_clone
            .put_string(
                &id,
                "updated-secret",
                meta(SecretKind::ProviderApiKey, "updated", 1, 2),
            )
            .expect("overwrite through clone");
        assert_eq!(
            first.get_string(&id).expect("read external overwrite"),
            Some("updated-secret".to_owned())
        );
        let entries = first.list(SecretFilter::All).expect("list after overwrite");
        assert_eq!(entries[0].label.as_deref(), Some("updated"));

        assert!(first.delete(&id).expect("delete through first handle"));
        assert_eq!(second.get_string(&id).expect("read external delete"), None);
        assert!(!second_clone.exists(&id).expect("deleted exists via clone"));
        assert!(
            second_clone
                .list(SecretFilter::All)
                .expect("list external delete")
                .is_empty()
        );
    }

    #[test]
    fn put_get_overwrite_and_exists() {
        let (_dir, store) = open_temp_store();
        let id = SecretId::provider_api_key("openrouter").expect("id");

        assert_eq!(store.get_string(&id).expect("read missing"), None);
        assert!(!store.exists(&id).expect("missing exists"));

        store
            .put_string(
                &id,
                "first-secret",
                meta(SecretKind::ProviderApiKey, "first", 1, 1),
            )
            .expect("put first");
        assert_eq!(
            store.get_string(&id).expect("read first"),
            Some("first-secret".to_owned())
        );
        assert!(store.exists(&id).expect("exists"));

        store
            .put_string(
                &id,
                "second-secret",
                meta(SecretKind::ProviderApiKey, "second", 1, 2),
            )
            .expect("put second");
        assert_eq!(
            store.get_string(&id).expect("read second"),
            Some("second-secret".to_owned())
        );

        let entries = store.list(SecretFilter::All).expect("list");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].label.as_deref(), Some("second"));
        assert_eq!(entries[0].updated_at_unix, Some(2));
    }

    #[test]
    fn delete_existing_and_missing() {
        let (_dir, store) = open_temp_store();
        let id = SecretId::gateway_access_jwt_signing_key();

        assert!(!store.delete(&id).expect("delete missing"));

        store
            .put_string(
                &id,
                "access-jwt-secret",
                meta(
                    SecretKind::GatewayAccessJwtSigningKey,
                    "Gateway access JWT",
                    1,
                    1,
                ),
            )
            .expect("put");

        assert!(store.delete(&id).expect("delete existing"));
        assert!(!store.delete(&id).expect("delete missing again"));
        assert_eq!(store.get_string(&id).expect("read deleted"), None);
    }

    #[test]
    fn list_round_trips_metadata_without_values() {
        let (_dir, store) = open_temp_store();
        let provider_id = SecretId::provider_api_key("openrouter").expect("provider id");
        let mcp_id = SecretId::mcp_secret("gateway_settings:mcp:server:token").expect("mcp id");

        store
            .put_string(
                &provider_id,
                "provider-secret-value",
                meta(SecretKind::ProviderApiKey, "openrouter", 10, 11),
            )
            .expect("put provider");
        store
            .put_string(
                &mcp_id,
                "mcp-secret-value",
                meta(SecretKind::McpSecret, "mcp token", 20, 21),
            )
            .expect("put mcp");

        let all = store.list(SecretFilter::All).expect("list all");
        assert_eq!(all.len(), 2);
        assert!(!format!("{all:?}").contains("provider-secret-value"));
        assert!(!format!("{all:?}").contains("mcp-secret-value"));

        let provider = store
            .list(SecretFilter::Kind(SecretKind::ProviderApiKey))
            .expect("list provider");
        assert_eq!(provider.len(), 1);
        assert_eq!(provider[0].id, provider_id);
        assert_eq!(provider[0].kind, Some(SecretKind::ProviderApiKey));
        assert_eq!(provider[0].label.as_deref(), Some("openrouter"));
        assert_eq!(provider[0].created_at_unix, Some(10));
        assert_eq!(provider[0].updated_at_unix, Some(11));

        let mcp = store
            .list(SecretFilter::Service(
                "pioneer.gateway.mcp_secret".to_owned(),
            ))
            .expect("list mcp service");
        assert_eq!(mcp.len(), 1);
        assert_eq!(mcp[0].id, mcp_id);
    }

    #[test]
    fn reopening_db_preserves_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = DbKeyStoreConfig::for_runtime_home(dir.path());
        let id = SecretId::desktop_gateway_session("endpoint").expect("id");

        {
            let store = DbKeyStore::open(config.clone()).expect("open first");
            store
                .put_string(
                    &id,
                    "desktop-session",
                    meta(SecretKind::DesktopGatewaySession, "endpoint", 30, 30),
                )
                .expect("put");
        }

        let reopened = DbKeyStore::open(config).expect("open second");
        assert_eq!(
            reopened.get_string(&id).expect("read reopened"),
            Some("desktop-session".to_owned())
        );
        let entries = reopened.list(SecretFilter::All).expect("list reopened");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].kind, Some(SecretKind::DesktopGatewaySession));
    }

    #[test]
    fn metadata_json_schema_round_trips() {
        let meta = meta(SecretKind::ProviderApiKey, "openrouter", 1, 2);
        let comment = encode_meta(&meta).expect("encode");

        assert!(comment.contains("\"schema\":1"));
        assert_eq!(decode_meta(Some(&comment)).expect("decode"), Some(meta));
    }
}
