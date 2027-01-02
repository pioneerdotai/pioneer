pub use sea_orm_migration::prelude::*;

mod m20261119_000001_identity;
mod m20261119_000002_packages;
mod m20261119_000003_payloads;
mod m20261119_000004_conversations;
mod m20261119_000005_execution;
mod m20261119_000006_tasks;
mod m20261119_000007_history_storage;
mod m20261119_000008_memory;
mod m20261119_000009_relations;
mod m20261119_000010_database_rules;
mod m20261122_000011_history_epoch_lock_order;
mod m20261122_000012_package_component_lock_order;
mod m20261125_000013_compact_observation_turn_cleanup;
mod m20261125_000014_thread_calls;
mod m20261201_000015_task_subscriptions;
mod m20261201_000015_thread_activity_sections;
mod m20261203_000016_app_marketplace_origin;
mod m20261204_000017_marketplace_component_capacity;
mod m20261212_000018_history_delivery_order;
mod m20261212_000019_pioneer_thread;
mod m20261214_000020_shared_summary;
mod m20261215_000020_image_turns;
mod m20261215_000021_workflows;
mod m20261219_000022_compaction_input_priority;
mod m20261220_000023_history_resume;
mod m20261220_000024_pioneer_root_compaction;
mod m20261221_000025_resume_message_publication;
mod m20261224_000026_link_workspace_access;
mod m20261224_000027_linked_tasks;
mod m20261225_000028_attached_links;
mod m20261227_000029_linked_turn;
mod m20261227_000029_payload_dictionaries;
mod m20261227_000030_linked_turn_author;
mod m20261229_000031_task_push;
mod m20261230_000032_push_source_guards;
mod m20261231_000033_app_projects;
mod m20261231_000034_app_package_delivery;
mod m20261231_000035_app_release;
mod m20261231_000036_app_release_history;
mod m20261231_000037_app_update;
mod m20270101_000038_app_environment;

pub struct Migrator;

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![
            Box::new(m20261119_000001_identity::Migration),
            Box::new(m20261119_000002_packages::Migration),
            Box::new(m20261119_000003_payloads::Migration),
            Box::new(m20261119_000004_conversations::Migration),
            Box::new(m20261119_000005_execution::Migration),
            Box::new(m20261119_000006_tasks::Migration),
            Box::new(m20261119_000007_history_storage::Migration),
            Box::new(m20261119_000008_memory::Migration),
            Box::new(m20261119_000009_relations::Migration),
            Box::new(m20261119_000010_database_rules::Migration),
            Box::new(m20261122_000011_history_epoch_lock_order::Migration),
            Box::new(m20261122_000012_package_component_lock_order::Migration),
            Box::new(m20261125_000013_compact_observation_turn_cleanup::Migration),
            Box::new(m20261125_000014_thread_calls::Migration),
            Box::new(m20261201_000015_task_subscriptions::Migration),
            Box::new(m20261201_000015_thread_activity_sections::Migration),
            Box::new(m20261203_000016_app_marketplace_origin::Migration),
            Box::new(m20261204_000017_marketplace_component_capacity::Migration),
            Box::new(m20261212_000018_history_delivery_order::Migration),
            Box::new(m20261212_000019_pioneer_thread::Migration),
            Box::new(m20261214_000020_shared_summary::Migration),
            Box::new(m20261215_000020_image_turns::Migration),
            Box::new(m20261215_000021_workflows::Migration),
            Box::new(m20261219_000022_compaction_input_priority::Migration),
            Box::new(m20261220_000023_history_resume::Migration),
            Box::new(m20261220_000024_pioneer_root_compaction::Migration),
            Box::new(m20261221_000025_resume_message_publication::Migration),
            Box::new(m20261224_000026_link_workspace_access::Migration),
            Box::new(m20261224_000027_linked_tasks::Migration),
            Box::new(m20261225_000028_attached_links::Migration),
            Box::new(m20261227_000029_linked_turn::Migration),
            Box::new(m20261227_000029_payload_dictionaries::Migration),
            Box::new(m20261227_000030_linked_turn_author::Migration),
            Box::new(m20261229_000031_task_push::Migration),
            Box::new(m20261230_000032_push_source_guards::Migration),
            Box::new(m20261231_000033_app_projects::Migration),
            Box::new(m20261231_000034_app_package_delivery::Migration),
            Box::new(m20261231_000035_app_release::Migration),
            Box::new(m20261231_000036_app_release_history::Migration),
            Box::new(m20261231_000037_app_update::Migration),
            Box::new(m20270101_000038_app_environment::Migration),
        ]
    }
}

async fn drop_tables(manager: &SchemaManager<'_>, names: &[&str]) -> Result<(), DbErr> {
    for &name in names {
        manager
            .drop_table(Table::drop().table(Alias::new(name)).to_owned())
            .await?;
    }
    Ok(())
}
