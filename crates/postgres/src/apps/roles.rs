use super::*;

impl AppDatabases {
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

    pub async fn login(&self, id: &str, password: &str) -> Result<()> {
        validate(id)?;
        ensure!(
            password.len() == 64 && password.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid generated password"
        );
        // Only concurrent login admissions compete for the same cluster capacity.
        let _admission = self.admission.lock().await;
        let mut admin = self.connect("postgres").await?;
        ensure!(
            exists(&mut admin, id).await? && has_role(&mut admin, id).await?,
            "apps.database_missing"
        );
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
}

pub(super) async fn prepare_role(admin: &mut PgConnection, id: &str, create: bool) -> Result<()> {
    if !has_role(admin, id).await? {
        ensure!(create, "apps.database_role_missing");
        execute(
            admin,
            &format!(
                "CREATE ROLE {id} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
                 NOREPLICATION NOBYPASSRLS CONNECTION LIMIT {APP_CONNECTIONS}"
            ),
        )
        .await?;
    }
    revoke(admin, id).await
}

pub(super) async fn has_role(c: &mut PgConnection, id: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_roles WHERE rolname=$1)")
            .bind(id)
            .fetch_one(c)
            .await?,
    )
}
pub(super) async fn revoke(c: &mut PgConnection, id: &str) -> Result<()> {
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
