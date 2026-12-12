//! Request-local lookahead for closed checkpoints. No summary, original
//! message or live permission is loaded here. Legacy and large nodes still use
//! the individual topology reader, including its close/repair protocol.
use super::*;
use crate::checkpoint_projection::CheckpointMetadata;
use pioneer_compaction::OperationSnapshot;

type PublishedProof = (CheckpointEdges, CheckpointMetadata, OperationSnapshot);
type OwnedSource = (String, String, String, String, String);

#[derive(serde::Deserialize)]
struct PublishedNode {
    #[serde(flatten)]
    row: CheckpointEdgesRow,
    owned: Option<Vec<OwnedSource>>,
    aliases: Option<Vec<HistoricalReplayAliasRow>>,
    events: Option<Vec<HistoricalEventInputEvidenceRow>>,
    imports: Option<Vec<import::Model>>,
    origin_thread: Option<String>,
    message_count: Option<i64>,
    import_count: Option<i64>,
    selection: String,
    projection_version: i64,
    op_snapshot: String,
}

impl PublishedNode {
    fn validate(self, workspace: &str) -> Result<PublishedProof> {
        let row = self.row;
        ensure!(
            row.workspace_id == workspace
                && row.coverage_closed
                && row.proof_version == 1
                && matches!(row.status.as_str(), "applied" | "retained")
                && u32::try_from(row.format_version)? == pioneer_compaction::FORMAT_VERSION,
            "ineligible published checkpoint"
        );
        let sources = self.owned.unwrap_or_default();
        let aliases = self.aliases.unwrap_or_default();
        let events = self.events.unwrap_or_default();
        let imports = self.imports.unwrap_or_default();
        // Each subquery reads one sentinel beyond its limit. Truncated proof
        // sets cannot establish ownership, even when the missing rows repeat.
        ensure!(
            [sources.len(), aliases.len(), events.len(), imports.len()]
                .into_iter()
                .all(|n| n <= SOURCE_PAGE_ROWS as usize),
            "incomplete checkpoint evidence page"
        );
        let mut ownership = Ownership::new();
        for (scope, id, version, first, last) in sources {
            ensure!(
                first == last
                    && !first.is_empty()
                    && !scope.is_empty()
                    && !id.is_empty()
                    && !version.is_empty(),
                "ambiguous historical manifest ownership"
            );
            ensure!(
                ownership
                    .insert(SourceRef { scope, id, version }, BTreeSet::from([first]))
                    .is_none(),
                "duplicate checkpoint coverage identity"
            );
        }
        let metadata = Metadata {
            aliases: aliases.into_iter().collect(),
            events: events.into_iter().collect(),
        };
        validate_metadata(&metadata, &ownership)?;
        for proof in imports {
            let bytes = proof.proof_json.len()
                + proof.target_source_thread.len()
                + proof.context_thread.len()
                + proof.target_checkpoint_json.as_ref().map_or(0, String::len);
            ensure!(
                bytes <= FROZEN_IMPORT_PAGE_BYTES && i64::try_from(bytes)? == proof.bytes,
                "invalid permanent import size"
            );
            let (Some(owner), Some(messages), Some(count)) = (
                self.origin_thread.as_deref(),
                self.message_count,
                self.import_count,
            ) else {
                anyhow::bail!("permanent proof origin identity lost")
            };
            validate_permanent_import(owner, messages, count, &row, &ownership, &proof)?;
        }
        let operation: OperationSnapshot = serde_json::from_str(&self.op_snapshot)?;
        ensure!(
            operation.owner == row.owner && operation.id == row.operation_id,
            "checkpoint operation mismatch"
        );
        let projection = CheckpointMetadata {
            id: row.id.clone(),
            operation_id: row.operation_id.clone(),
            owner: row.owner.clone(),
            previous: row.previous.clone(),
            identity_sha256: row.identity_sha256.clone(),
            selection: serde_json::from_str(&self.selection)?,
            projection_version: u64::try_from(self.projection_version)?,
            format_version: u32::try_from(row.format_version)?,
        };
        let edges = checkpoint_edges(
            row,
            ownership,
            metadata.aliases.into_iter().collect(),
            metadata.events.into_iter().collect(),
            projection.format_version,
        );
        Ok((edges, projection, operation))
    }
}

impl CompactionStore {
    pub async fn compaction_published_proofs(
        &self,
        id: &str,
        workspace: &str,
    ) -> Result<Vec<PublishedProof>> {
        // SeaQuery cannot express this correlated recursive UNION with a
        // row_to_json payload budget. Read a single statement snapshot and
        // release the reader before decoding, validating or walking the graph.
        const LOOKAHEAD: i64 = 16;
        let rows = self
            .connection
            .query_all_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                include_str!("published.sql"),
                [
                    id.into(),
                    workspace.into(),
                    LOOKAHEAD.into(),
                    ((SOURCE_PAGE_ROWS + 1) as i64).into(),
                    (SOURCE_PAGE_BYTES as i64).into(),
                ],
            ))
            .await?;
        let mut proofs = Vec::with_capacity(rows.len());
        for result in rows {
            let payload: String = result.try_get("", "payload")?;
            // Speculative siblings may be ineligible or use a legacy format.
            // A miss must run the full reader when that exact node is needed.
            if let Ok(node) = serde_json::from_str::<PublishedNode>(&payload)
                && let Ok(proof) = node.validate(workspace)
            {
                proofs.push(proof);
            }
        }
        Ok(proofs)
    }
}
