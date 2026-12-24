use crate::CrudStore;
use anyhow::Result;
use pioneer_crud_access::link_access;
use pioneer_protocol::gateway_links::{Grant, Space};
impl CrudStore {
    pub async fn link_spaces(&self) -> Result<Vec<Space>> {
        link_access::spaces(&self.connection).await
    }
    pub async fn consuming_pairs(&self, local: &str) -> Result<std::collections::HashSet<String>> {
        link_access::consuming_pairs(&self.connection, local).await
    }
    pub async fn link_grants(&self, pairing: &str, local: Option<&str>) -> Result<Vec<Grant>> {
        link_access::list(&self.connection, pairing, local).await
    }
    pub async fn change_link_grant(
        &self,
        pairing: &str,
        workspace: &str,
        remote: Option<&str>,
        expected: Option<&str>,
        new_id: &str,
    ) -> Result<bool> {
        link_access::change(
            &self.connection,
            pairing,
            workspace,
            remote,
            expected,
            new_id,
        )
        .await
    }
    pub async fn forget_link_grants(&self, pairing: &str) -> Result<()> {
        link_access::forget(&self.connection, pairing).await
    }
}
