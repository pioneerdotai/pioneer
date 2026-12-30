use crate::{CrudStore, PayloadDictionaries, PayloadDictionaryPass};
use anyhow::Result;

pub const PAYLOAD_DICTIONARY_WORK: &str = "maintenance.payload_dictionaries";

impl CrudStore {
    pub async fn load_payload_dictionaries(&self) -> Result<PayloadDictionaries> {
        let store = self.with_maintenance_access();
        let signal = store.connection.work_signal(PAYLOAD_DICTIONARY_WORK);
        pioneer_crud_payloads::maintenance::load(&store.connection, move || signal.notify()).await
    }

    pub async fn payload_conversion_pending(&self) -> Result<bool> {
        use pioneer_entity::portable_payload_dictionary as entry;
        use sea_orm::{ColumnTrait, EntityTrait, PaginatorTrait, QueryFilter};
        let store = self.with_maintenance_access();
        Ok(entry::Entity::find()
            .filter(entry::Column::Complete.eq(false))
            .count(&store.connection)
            .await?
            != 0)
    }

    pub async fn maintain_payloads(&self, pass: &mut PayloadDictionaryPass) -> Result<bool> {
        pass.step(&self.with_maintenance_access().connection).await
    }
}
