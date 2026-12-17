mod db;
mod error;
mod id;
mod memory;
mod permissions;

pub use crate::db::{DbKeyStore, DbKeyStoreConfig};
pub use crate::error::{KeystoreError, Result};
pub use crate::id::{
    SecretEntryMeta, SecretFilter, SecretId, SecretKind, SecretMeta, UserSecretMeta,
};
pub use crate::memory::MemorySecretStore;
pub use crate::permissions::{
    SecretPermissionHealthReport, SecretPermissionHealthStatus, ensure_keystore_sqlite_files,
    ensure_private_file, ensure_private_runtime_dir, inspect_keystore_sqlite_files,
    inspect_private_file, inspect_private_runtime_dir,
};

pub trait SecretStore: Send + Sync {
    fn get_string(&self, id: &SecretId) -> Result<Option<String>>;
    fn put_string(&self, id: &SecretId, value: &str, meta: SecretMeta) -> Result<()>;
    fn delete(&self, id: &SecretId) -> Result<bool>;
    fn exists(&self, id: &SecretId) -> Result<bool>;
    fn list(&self, filter: SecretFilter) -> Result<Vec<SecretEntryMeta>>;
    /// Read the grant without retrieving the credential. Database stores
    /// override this to avoid a full scan for every authenticated request.
    fn user_secret_meta(&self, id: &SecretId) -> Result<Option<UserSecretMeta>> {
        Ok(self
            .list(SecretFilter::Kind(SecretKind::UserSecret))?
            .into_iter()
            .find(|e| &e.id == id)
            .and_then(|e| e.user_secret))
    }
}
