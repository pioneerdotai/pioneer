use super::*;

impl AppDatabases {
    /// The bundled postmaster's extension catalog has no Gateway Entity.
    /// Use the existing private cluster administrator, never a tenant database.
    pub async fn available_extensions(&self) -> Result<Vec<String>> {
        let mut admin = self.connect("postgres").await?;
        let mut names: Vec<String> = sqlx::query_scalar(
            "SELECT name::text FROM pg_catalog.pg_available_extensions WHERE default_version IS NOT NULL ORDER BY name",
        )
        .fetch_all(&mut admin)
        .await?;
        names.retain(|name| pioneer_app_contract::resources::supported_postgres_extension(name));
        Ok(names)
    }

    pub(super) async fn install_extensions(&self, id: &str, extensions: &[String]) -> Result<()> {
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
                pioneer_app_contract::resources::supported_postgres_extension(extension),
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
}
