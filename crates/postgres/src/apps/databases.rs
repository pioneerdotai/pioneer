use super::*;

impl AppDatabases {
    /// Only a new installation or a durable pending provisioning may create a database.
    pub async fn provision(&self, id: &str, extensions: &[String]) -> Result<()> {
        self.prepare(id, extensions, true).await
    }

    pub async fn upgrade(&self, id: &str, extensions: &[String]) -> Result<()> {
        self.prepare(id, extensions, false).await
    }

    pub async fn owns_resources(&self, id: &str) -> Result<bool> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        Ok(has_role(&mut admin, id).await?
            || exists(&mut admin, id).await?
            || exists(&mut admin, &format!("{id}_snapshot")).await?)
    }

    async fn prepare(&self, id: &str, extensions: &[String], create: bool) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        let present = exists(&mut admin, id).await?;
        ensure!(create || present, "apps.database_missing");
        roles::prepare_role(&mut admin, id, create && !present).await?;
        if !present {
            execute(
                &mut admin,
                &format!("CREATE DATABASE {id} TEMPLATE template0 ALLOW_CONNECTIONS false"),
            )
            .await?;
        }
        configure(&mut admin, id).await?;
        drop(admin);
        self.install_extensions(id, extensions).await
    }
    pub async fn purge(&self, id: &str) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        revoke(&mut admin, id).await?;
        for name in [
            id.to_owned(),
            format!("{id}_snapshot"),
            format!("{id}_staging"),
            format!("{id}_previous"),
        ] {
            execute(
                &mut admin,
                &format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
            )
            .await?;
        }
        execute(&mut admin, &format!("DROP ROLE IF EXISTS {id}")).await
    }
}

pub(super) async fn configure(admin: &mut PgConnection, id: &str) -> Result<()> {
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
pub(super) async fn exists(c: &mut PgConnection, id: &str) -> Result<bool> {
    Ok(
        sqlx::query_scalar("SELECT EXISTS(SELECT FROM pg_database WHERE datname=$1)")
            .bind(id)
            .fetch_one(c)
            .await?,
    )
}
