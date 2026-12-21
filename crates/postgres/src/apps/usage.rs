use super::*;

impl AppDatabases {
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
}
