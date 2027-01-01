//! Cluster administration for a dedicated Pioneer cluster (bundled or OS-managed).
//! CREATE DATABASE cannot run inside a transaction or bind identifiers. These
//! operations never read or write Gateway tables. Package admission serializes mutations per installation.
mod databases;
mod extensions;
mod roles;
mod snapshots;
mod usage;
use super::*;
use databases::{configure, exists};
use roles::{has_role, revoke};
use sea_orm::sqlx::{
    self, ConnectOptions as _, Connection, PgConnection, postgres::PgConnectOptions,
};

pub struct AppDatabases {
    port: u16,
    secret: String,
    reserve: u32,
    admission: tokio::sync::Mutex<()>,
}

impl BundledPostgres {
    pub fn app_databases(&self, gateway_pool_size: u32, index_maintenance: bool) -> AppDatabases {
        AppDatabases {
            port: self.port,
            admission: tokio::sync::Mutex::new(()),
            secret: self.cluster.password.clone(),
            // Two application pools, six operational slots, one optional maintenance slot.
            reserve: gateway_pool_size
                .max(4)
                .saturating_mul(2)
                .saturating_add(6 + u32::from(index_maintenance)),
        }
    }
}

fn validate(id: &str) -> Result<()> {
    ensure!(
        id.len() == 35
            && id.starts_with("pa_")
            && id[3..]
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "invalid app database identity"
    );
    Ok(())
}

pub const APP_CONNECTIONS: u32 = 8;

impl AppDatabases {
    /// Never infer this from DATABASE_URL. Recovery owns cluster-wide roles and CONNECT grants.
    pub fn dedicated_system_cluster(
        port: u16,
        secret: String,
        pool_size: u32,
        maintenance: bool,
    ) -> Self {
        Self {
            port,
            secret,
            admission: tokio::sync::Mutex::new(()),
            reserve: pool_size
                .max(4)
                .saturating_mul(2)
                .saturating_add(6 + u32::from(maintenance)),
        }
    }

    async fn connect(&self, name: &str) -> Result<PgConnection> {
        let options = PgConnectOptions::new_without_pgpass()
            .disable_statement_logging()
            .host("127.0.0.1")
            .hostaddr(Ipv4Addr::LOCALHOST)
            .port(self.port)
            .username(ROLE)
            .password(&self.secret)
            .database(name)
            .ssl_mode(sqlx::postgres::PgSslMode::Disable)
            .options([("search_path", "pg_catalog"), ("lock_timeout", "5s")]);
        tokio::time::timeout(Duration::from_secs(5), PgConnection::connect_with(&options))
            .await?
            .map_err(|_| anyhow!("connect to bundled database administrator"))
    }
    pub fn port(&self) -> u16 {
        self.port
    }
}

async fn execute(c: &mut PgConnection, sql: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(c)
        .await
        .map_err(|_| anyhow!("app database administration failed"))?;
    Ok(())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_gateway_derived_identifiers_are_valid() {
        assert!(validate(&format!("pa_{}", "a1".repeat(16))).is_ok());
        for input in [
            "postgres",
            "pioneer",
            "pa_",
            "pa_1234; DROP DATABASE pioneer",
            "pa_ffffffffffffffffffffffffffffffff_snapshot",
        ] {
            assert!(validate(input).is_err());
        }
    }
}

#[cfg(test)]
mod bundled_tests {
    use super::*;

    // An isolated temporary postmaster is essential here. Cluster-level SET
    // ROLE / REVOKE / DROP DATABASE must never target a developer's server.
    #[tokio::test]
    #[ignore = "requires PIONEER_TEST_POSTGRES_RUNTIME pointing at the PostgreSQL runtime directory"]
    async fn bundled_app_roles_rotation_and_rollback() -> Result<()> {
        let home = tempfile::tempdir()?;
        let root = PathBuf::from(
            std::env::var_os("PIONEER_TEST_POSTGRES_RUNTIME")
                .context("missing PostgreSQL runtime")?,
        );
        let runtime = Runtime { root };
        let cluster = Cluster::open(home.path(), &runtime, true).await?;
        let server = BundledPostgres::launch(runtime, cluster).await?;
        let result = async {
            server.prepare().await?;
            let apps = server.app_databases(4, true);
            let extensions = apps.available_extensions().await?;
            assert!(extensions.iter().all(|name| {
                pioneer_app_contract::resources::supported_postgres_extension(name)
            }));
            assert!(extensions.iter().any(|name| name == "unaccent"));
            assert!(extensions.iter().any(|name| name == "vector"));
            assert_eq!(apps.reserve, 15);
            assert_eq!(server.app_databases(4, false).reserve, 14);
            apps.recover().await?;
            let a = format!("pa_{}", "a".repeat(32));
            let b = format!("pa_{}", "b".repeat(32));
            let pass = "1".repeat(64);
            let options = |name: &str| {
                PgConnectOptions::new_without_pgpass()
                    .host("127.0.0.1")
                    .hostaddr(Ipv4Addr::LOCALHOST)
                    .port(apps.port())
                    .database(name)
                    .username(&a)
                    .password(&pass)
                    .ssl_mode(sqlx::postgres::PgSslMode::Disable)
            };
            apps.provision(&a, &["unaccent".into(), "vector".into()])
                .await?;
            apps.provision(&b, &[]).await?;
            apps.login(&a, &pass).await?;
            for other in [DATABASE, "postgres", "template1", b.as_str()] {
                assert!(PgConnection::connect_with(&options(other)).await.is_err());
            }
            let mut first = PgConnection::connect_with(&options(&a)).await?;
            execute(&mut first, "CREATE SCHEMA records").await?;
            execute(&mut first, "CREATE TABLE records.data (id int)").await?;
            execute(
                &mut first,
                "CREATE EXTENSION IF NOT EXISTS unaccent WITH SCHEMA public",
            )
            .await?;
            assert!(
                execute(&mut first, "CREATE EXTENSION hstore")
                    .await
                    .is_err()
            );
            execute(&mut first, "INSERT INTO records.data VALUES (1)").await?;
            apps.revoke(&a).await?;
            assert!(first.ping().await.is_err());
            assert!(apps.clone_for_test(&a, &a).await.is_err());
            apps.clone_for_test(&a, &b).await?;
            let copy_pass = "3".repeat(64);
            apps.login(&b, &copy_pass).await?;
            let mut copy =
                PgConnection::connect_with(&options(&b).username(&b).password(&copy_pass)).await?;
            assert_eq!(
                sqlx::query_scalar::<_, i32>("SELECT id FROM records.data")
                    .fetch_one(&mut copy)
                    .await?,
                1
            );
            execute(
                &mut copy,
                "ALTER TABLE records.data ADD COLUMN copied boolean",
            )
            .await?;
            execute(&mut copy, "DELETE FROM records.data").await?;
            assert!(
                PgConnection::connect_with(&options(&a).username(&b).password(&copy_pass))
                    .await
                    .is_err()
            );
            apps.revoke(&b).await?;
            apps.checkpoint(&a).await?;
            apps.upgrade(&a, &["pg_trgm".into()]).await?;
            let rotated = "2".repeat(64);
            apps.login(&a, &rotated).await?;
            assert!(PgConnection::connect_with(&options(&a)).await.is_err());
            let mut next = PgConnection::connect_with(&options(&a).password(&rotated)).await?;
            execute(&mut next, "DELETE FROM records.data").await?;
            apps.restore(&a).await?;
            apps.restore(&a).await?;
            apps.login(&a, &rotated).await?;
            let mut restored = PgConnection::connect_with(&options(&a).password(&rotated)).await?;
            assert_eq!(
                sqlx::query_scalar::<_, i32>("SELECT id FROM records.data")
                    .fetch_one(&mut restored)
                    .await?,
                1
            );
            apps.recover().await?;
            assert!(restored.ping().await.is_err());
            apps.purge(&a).await?;
            assert!(apps.login(&a, &pass).await.is_err());
            assert!(apps.upgrade(&a, &[]).await.is_err());
            assert!(!apps.owns_resources(&a).await?);
            apps.purge(&a).await?;
            apps.purge(&b).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        server.stop().await?;
        result
    }
}

#[cfg(test)]
#[test]
fn os_contract_dedicated_cluster_reserves_gateway_capacity() {
    let cluster = AppDatabases::dedicated_system_cluster(5432, "a".repeat(64), 4, true);
    assert_eq!(cluster.port(), 5432);
    assert_eq!(cluster.reserve, 15);
}
