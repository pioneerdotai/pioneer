//! Cluster administration for the private, bundled postmaster only.
//! CREATE DATABASE cannot run inside a transaction or bind identifiers. These
//! operations never read or write Gateway tables. Serialize them in Gateway.
use super::*;
use sea_orm::sqlx::{
    self, ConnectOptions as _, Connection, PgConnection, postgres::PgConnectOptions,
};

pub struct AppDatabases {
    port: u16,
    secret: String,
    reserve: u32,
}

impl BundledPostgres {
    pub fn app_databases(&self, gateway_pool_size: u32) -> AppDatabases {
        AppDatabases {
            port: self.port,
            secret: self.cluster.password.clone(),
            reserve: gateway_pool_size.max(4).saturating_mul(2).saturating_add(6),
        }
    }

    pub fn companion_bin(&self) -> PathBuf {
        self.runtime.root.join("bin")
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

    // Roles survive crashes. Invalidate every prior lease before App recovery.
    pub async fn recover(&self) -> Result<()> {
        let mut admin = self.connect("postgres").await?;
        for database in ["pioneer", "postgres", "template1", "template0"] {
            execute(
                &mut admin,
                &format!("REVOKE CONNECT ON DATABASE {database} FROM PUBLIC"),
            )
            .await?;
        }
        execute(
            &mut admin,
            "GRANT CONNECT ON DATABASE pioneer TO pioneer_reader",
        )
        .await?;
        let roles: Vec<String> = sqlx::query_scalar(
            "SELECT rolname::text FROM pg_roles
             WHERE rolcanlogin AND rolname ~ '^pa_[0-9a-f]{32}$'",
        )
        .fetch_all(&mut admin)
        .await?;
        for role in roles {
            revoke(&mut admin, &role).await?;
        }
        Ok(())
    }

    pub async fn prepare(&self, id: &str, extensions: &[String]) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        if !has_role(&mut admin, id).await? {
            execute(
                &mut admin,
                &format!(
                    "CREATE ROLE {id} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                 NOREPLICATION NOBYPASSRLS CONNECTION LIMIT {APP_CONNECTIONS}"
                ),
            )
            .await?;
        }
        revoke(&mut admin, id).await?;
        if !exists(&mut admin, id).await? {
            execute(
                &mut admin,
                &format!("CREATE DATABASE {id} TEMPLATE template0 ALLOW_CONNECTIONS false"),
            )
            .await?;
        }
        configure(&mut admin, id).await?;
        drop(admin);
        let mut database = self.connect(id).await?;
        // A tenant needs CREATE for its own schemas. PostgreSQL also grants
        // installation of trusted extensions with CREATE. Keep extensions
        // under platform ownership, including on an upgraded database.
        let mut tx = database.begin().await?;
        execute(
            &mut tx,
            "CREATE SCHEMA IF NOT EXISTS pioneer_services AUTHORIZATION pioneer",
        )
        .await?;
        let safe_schema: bool = sqlx::query_scalar(
            "SELECT nspowner=current_user::regrole FROM pg_namespace
             WHERE nspname='pioneer_services'",
        )
        .fetch_one(&mut *tx)
        .await?;
        ensure!(safe_schema, "invalid extension schema");
        execute(&mut tx, "REVOKE ALL ON SCHEMA pioneer_services FROM PUBLIC").await?;
        execute(
            &mut tx,
            r#"CREATE OR REPLACE FUNCTION pioneer_services.guard_extension()
            RETURNS event_trigger LANGUAGE plpgsql SET search_path = pg_catalog AS $body$
            BEGIN
                IF current_user <> 'pioneer' AND EXISTS (
                    SELECT FROM pg_extension WHERE extowner <> 'pioneer'::regrole
                ) THEN
                    RAISE EXCEPTION 'Extensions are managed by Pioneer';
                END IF;
            END;
            $body$"#,
        )
        .await?;
        execute(
            &mut tx,
            "DROP EVENT TRIGGER IF EXISTS pioneer_extension_guard",
        )
        .await?;
        execute(
            &mut tx,
            "CREATE EVENT TRIGGER pioneer_extension_guard ON ddl_command_end
             WHEN TAG IN ('CREATE EXTENSION')
             EXECUTE FUNCTION pioneer_services.guard_extension()",
        )
        .await?;
        // Execute extension scripts only in the locked schema. Move their
        // objects to public after installation for standard client lookup.
        for extension in extensions {
            ensure!(
                matches!(
                    extension.as_str(),
                    "vector" | "unaccent" | "pg_trgm" | "ltree" | "citext" | "hstore"
                ),
                "unsupported app extension"
            );
            if !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM pg_extension WHERE extname=$1)",
            )
            .bind(extension)
            .fetch_one(&mut *tx)
            .await?
            {
                execute(
                    &mut tx,
                    &format!(r#"CREATE EXTENSION "{extension}" WITH SCHEMA pioneer_services"#),
                )
                .await?;
                execute(
                    &mut tx,
                    &format!(r#"ALTER EXTENSION "{extension}" SET SCHEMA public"#),
                )
                .await?;
            }
        }
        execute(
            &mut tx,
            &format!("GRANT USAGE, CREATE ON SCHEMA public TO {id}"),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn login(&self, id: &str, password: &str) -> Result<()> {
        validate(id)?;
        ensure!(
            password.len() == 64 && password.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid generated password"
        );
        let mut admin = self.connect("postgres").await?;
        let (limit, allocated): (i64, i64) = sqlx::query_as(
            "SELECT current_setting('max_connections')::bigint,
                    COALESCE(sum(rolconnlimit),0)::bigint
             FROM pg_roles WHERE rolcanlogin AND rolname ~ '^pa_[0-9a-f]{32}$'",
        )
        .fetch_one(&mut admin)
        .await?;
        ensure!(
            allocated + i64::from(APP_CONNECTIONS) + i64::from(self.reserve) <= limit,
            "apps.connection_capacity"
        );
        // Role DDL cannot bind a password. Only generated 256-bit hex is accepted.
        // Disable statement logging for this connection, including SQLx tracing.
        execute(&mut admin, "SET log_statement = 'none'").await?;
        execute(&mut admin, "SET log_min_error_statement = 'panic'").await?;
        execute(
            &mut admin,
            &format!("ALTER ROLE {id} LOGIN PASSWORD '{password}'"),
        )
        .await?;
        Ok(())
    }
    pub async fn revoke(&self, id: &str) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        revoke(&mut admin, id).await
    }
    pub async fn usage(&self, id: &str) -> Result<(i64, i64)> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        Ok(sqlx::query_as(
            "SELECT pg_database_size(datname),
                    (SELECT count(*) FROM pg_stat_activity WHERE usename=$1)
             FROM pg_database WHERE datname=$1",
        )
        .bind(id)
        .fetch_one(&mut admin)
        .await?)
    }
    pub async fn purge(&self, id: &str) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        revoke(&mut admin, id).await?;
        for name in [id.to_owned(), format!("{id}_snapshot")] {
            execute(
                &mut admin,
                &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
            )
            .await?;
        }
        execute(&mut admin, &format!("DROP ROLE IF EXISTS {id}")).await
    }

    // A cold PostgreSQL clone preserves ownership and never executes SQL from a dump
    // under the cluster administrator. Only the Gateway can connect to the copy.
    pub async fn checkpoint(&self, id: &str) -> Result<bool> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        revoke(&mut admin, id).await?;
        execute(
            &mut admin,
            &format!("DROP DATABASE IF EXISTS {id}_snapshot"),
        )
        .await?;
        if !exists(&mut admin, id).await? {
            return Ok(false);
        }
        execute(
            &mut admin,
            &format!("CREATE DATABASE {id}_snapshot TEMPLATE {id} ALLOW_CONNECTIONS false"),
        )
        .await?;
        Ok(true)
    }
    pub async fn restore(&self, id: &str) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        ensure!(
            exists(&mut admin, &format!("{id}_snapshot")).await?,
            "missing PostgreSQL snapshot"
        );
        revoke(&mut admin, id).await?;
        execute(
            &mut admin,
            &format!("DROP DATABASE IF EXISTS {id} WITH (FORCE)"),
        )
        .await?;
        execute(
            &mut admin,
            &format!("CREATE DATABASE {id} TEMPLATE {id}_snapshot ALLOW_CONNECTIONS false"),
        )
        .await?;
        configure(&mut admin, id).await
    }
}

async fn configure(admin: &mut PgConnection, id: &str) -> Result<()> {
    execute(admin, &format!("REVOKE ALL ON DATABASE {id} FROM PUBLIC")).await?;
    execute(
        admin,
        &format!("GRANT CONNECT, TEMPORARY, CREATE ON DATABASE {id} TO {id}"),
    )
    .await?;
    execute(
        admin,
        &format!("ALTER DATABASE {id} ALLOW_CONNECTIONS true"),
    )
    .await
}
async fn execute(c: &mut PgConnection, sql: &str) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(c)
        .await
        .map_err(|_| anyhow!("app database administration failed"))?;
    Ok(())
}
async fn exists(c: &mut PgConnection, id: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_database WHERE datname=$1)")
            .bind(id)
            .fetch_one(c)
            .await?,
    )
}
async fn has_role(c: &mut PgConnection, id: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=$1)")
            .bind(id)
            .fetch_one(c)
            .await?,
    )
}
async fn revoke(c: &mut PgConnection, id: &str) -> Result<()> {
    validate(id)?;
    if has_role(c, id).await? {
        execute(c, &format!("ALTER ROLE {id} NOLOGIN PASSWORD NULL")).await?;
        let stopped: bool = sqlx::query_scalar(
            "SELECT COALESCE(bool_and(pg_terminate_backend(pid,5000)),true)
             FROM pg_stat_activity WHERE usename=$1 AND backend_type='client backend'",
        )
        .bind(id)
        .fetch_one(c)
        .await?;
        ensure!(stopped, "app database session cleanup not confirmed");
    }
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
    #[ignore = "requires PIONEER_TEST_SERVICE_BIN pointing at the packaged service bin directory"]
    async fn bundled_app_roles_rotation_and_rollback() -> Result<()> {
        let home = tempfile::tempdir()?;
        let root = PathBuf::from(
            std::env::var_os("PIONEER_TEST_SERVICE_BIN").context("missing service binaries")?,
        )
        .parent()
        .context("missing runtime directory")?
        .to_owned();
        let runtime = Runtime { root };
        let cluster = Cluster::open(home.path(), &runtime, true).await?;
        let server = BundledPostgres::launch(runtime, cluster).await?;
        let result = async {
            server.prepare().await?;
            let apps = server.app_databases(4);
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
            apps.prepare(&a, &["unaccent".into(), "vector".into()])
                .await?;
            apps.prepare(&b, &[]).await?;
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
            assert!(apps.checkpoint(&a).await?);
            apps.prepare(&a, &["pg_trgm".into()]).await?;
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
            apps.purge(&a).await?;
            apps.purge(&b).await?;
            Ok::<_, anyhow::Error>(())
        }
        .await;
        server.stop().await?;
        result
    }
}
