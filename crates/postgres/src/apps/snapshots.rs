//! Keep the current database until a complete replacement exists. The two
//! catalog renames commit together. CREATE/DROP DATABASE run outside the transaction.
use super::*;

impl AppDatabases {
    pub async fn checkpoint(&self, id: &str) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        ensure!(exists(&mut admin, id).await?, "apps.database_missing");
        revoke(&mut admin, id).await?;
        replace_from_template(&mut admin, id, id, &format!("{id}_snapshot")).await
    }

    pub async fn verify_snapshot(&self, id: &str) -> Result<()> {
        validate(id)?;
        let mut admin = self.connect("postgres").await?;
        ensure!(
            has_role(&mut admin, id).await?
                && exists(&mut admin, &format!("{id}_snapshot")).await?,
            "missing PostgreSQL snapshot or role"
        );
        Ok(())
    }

    pub async fn restore(&self, id: &str) -> Result<()> {
        self.verify_snapshot(id).await?;
        let mut admin = self.connect("postgres").await?;
        revoke(&mut admin, id).await?;
        replace_from_template(&mut admin, id, &format!("{id}_snapshot"), id).await?;
        configure(&mut admin, id).await
    }
}

async fn replace_from_template(
    admin: &mut PgConnection,
    id: &str,
    source: &str,
    destination: &str,
) -> Result<()> {
    let staged = format!("{id}_staging");
    let previous = format!("{id}_previous");
    // A prior interrupted attempt leaves either an uncommitted clone or
    // the superseded database. Neither name is ever used for a live lease.
    for name in [&staged, &previous] {
        execute(admin, &format!("DROP DATABASE IF EXISTS {name}")).await?;
    }
    execute(
        admin,
        &format!("CREATE DATABASE {staged} TEMPLATE {source} ALLOW_CONNECTIONS false"),
    )
    .await?;
    let replace = exists(admin, destination).await?;
    let mut tx = admin.begin().await?;
    if replace {
        execute(
            &mut tx,
            &format!("ALTER DATABASE {destination} RENAME TO {previous}"),
        )
        .await?;
    }
    execute(
        &mut tx,
        &format!("ALTER DATABASE {staged} RENAME TO {destination}"),
    )
    .await?;
    tx.commit().await?;
    if replace {
        execute(admin, &format!("DROP DATABASE {previous}")).await?;
    }
    Ok(())
}
