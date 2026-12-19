//! Divide completed history into independently publishable operations. A
//! runner may need several model calls (fragments, retries or neutral joins)
//! to finish one operation. Only its committed head can start the next.
use super::*;
use pioneer_compaction::CompactionPlan;
use pioneer_crud::compaction::ManifestEntry;

/// Return manifest offsets, never a cursor inside a runner unit. The manifest
/// has already coalesced interleaved rounds (call A, input B, result A).
pub(super) fn cuts(
    messages: &[pioneer_provider::ChatMessage],
    layout: &NativeHistoryLayout,
    plan: &CompactionPlan,
    manifest: &[ManifestEntry],
    basis: Option<&str>,
    input_capacity: u64,
) -> Vec<usize> {
    // The full projection validates all retained provider state. A partial
    // publication must also leave no prefix-bound state in the pending suffix.
    let locked_through = messages.iter().rposition(|message| {
        pioneer_provider::continuation::message_retention(message).preserves_prefix()
    });
    let selected = &manifest[..manifest.partition_point(|entry| !entry.reference_only)];
    let is_basis = |e: &ManifestEntry| {
        e.source.scope.starts_with("checkpoint:") && Some(e.source.id.as_str()) == basis
    };
    let basis_offset = selected.iter().position(is_basis);
    let mut units = plan.compact.as_slice();
    let mut offset = 0;
    let mut start = 0;
    let mut tokens = 0_u64;
    let mut runs = 0;
    let mut has_work = false;
    let mut cuts = Vec::new();
    for group in selected.chunk_by(|a, b| a.unit == b.unit) {
        let first = &group[0];
        let next = offset + group.len();
        let boundary = selected.get(next).map_or(usize::MAX, |e| e.unit as usize);
        let mut group_tokens = 0_u64;
        while let Some((&unit, rest)) = units.split_first() {
            if unit >= boundary {
                break;
            }
            group_tokens = group_tokens.saturating_add(layout.units[unit].tokens);
            units = rest;
        }
        // The shared reducer joins at most three summaries at a time. Leave
        // room for the previous head and up to two independent source runs.
        let new_run =
            offset == start || !super::super::shared::same_run(&selected[offset - 1], first);
        if has_work
            && locked_through
                .is_none_or(|locked| layout.message_indexes[first.unit as usize][0] > locked)
            && basis_offset.is_none_or(|basis| offset > basis)
            && (next - start > SOURCE_PAGE_ROWS as usize
                || tokens.saturating_add(group_tokens) > input_capacity
                || (plan.mode == CompactionMode::Normal && new_run && runs >= 2))
        {
            cuts.push(offset);
            start = offset;
            tokens = 0;
            runs = 0;
            has_work = false;
        }
        // An oversized round stays intact. The runner streams its fragments
        // and validates the whole result before the next possible publication.
        runs += usize::from(offset == start || new_run);
        tokens = tokens.saturating_add(group_tokens);
        has_work |= group.iter().any(|e| !is_basis(e));
        offset = next;
    }
    cuts
}

/// The capture and request identity belong to the entire reduction. Only
/// the last operation sees the reference-only tail. Each selected entry is
/// moved once, and the unsplit path passes its original operation through.
pub(super) struct Portions {
    template: Option<PreparedOperation>,
    manifests: Vec<Vec<ManifestEntry>>,
}

impl Portions {
    pub(super) fn new(mut template: PreparedOperation, cuts: Vec<usize>) -> Self {
        let mut manifests = Vec::with_capacity(cuts.len());
        if !cuts.is_empty() {
            // Frozen admission persists only the domain and plan identity.
            // Keep the domain of the whole reduction even in an own-only suffix.
            debug_assert!(template.source_projection.is_some());
            template.plan.compact = vec![];
            template.plan.retain = vec![];
            template.plan.coverage = vec![];
            template.plan.fingerprint.insert_str(0, "cumulative-v1:");
            for offset in cuts.into_iter().rev() {
                let mut suffix = template.manifest.split_off(offset);
                for (ordinal, entry) in suffix.iter_mut().enumerate() {
                    entry.ordinal = ordinal as u64;
                }
                manifests.push(suffix);
            }
        }
        Self {
            template: Some(template),
            manifests,
        }
    }

    pub(super) fn next(&mut self, published: Option<&str>) -> Result<PreparedOperation> {
        let mut operation = self
            .template
            .take()
            .ok_or_else(|| anyhow::anyhow!("no completed-history portion left"))?;
        if let Some(next) = self.manifests.pop() {
            let manifest = std::mem::take(&mut operation.manifest);
            self.template = Some(PreparedOperation {
                manifest: next,
                ..operation.clone()
            });
            operation.manifest = manifest;
        }
        if let Some(head) = published {
            // A committed ancestor seeds the reducer with its summary. It
            // must not be added again as raw coverage in the next manifest.
            operation.expected_checkpoint = Some(head.to_owned());
            operation.summary_basis = Some(head.to_owned());
        }
        Ok(operation)
    }

    pub(super) fn finished(&self) -> bool {
        self.template.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::admission::history_manifest;
    use pioneer_compaction::{HistoryUnit, SourceRole, frozen::FrozenHistoryRef};
    use pioneer_provider::ChatMessage;

    fn fixture(
        indexes: Vec<Vec<usize>>,
        tokens: &[u64],
    ) -> (Vec<ChatMessage>, NativeHistoryLayout, CompactionPlan) {
        let messages = vec![ChatMessage::user("fixture"); indexes.iter().map(Vec::len).sum()];
        let units: Vec<_> = tokens
            .iter()
            .enumerate()
            .map(|(index, &tokens)| HistoryUnit {
                sources: vec![SourceRef {
                    scope: if index == 0 {
                        "checkpoint:owner"
                    } else {
                        "item:turn"
                    }
                    .into(),
                    id: index.to_string(),
                    version: "v1".into(),
                }],
                tokens,
                role: SourceRole::Own,
                complete: true,
                protected_input: false,
            })
            .collect();
        let layout = NativeHistoryLayout {
            source_threads: units
                .iter()
                .map(|u| (u.sources[0].clone(), "thread".to_string()))
                .collect(),
            units,
            message_indexes: indexes,
        };
        let plan = CompactionPlan {
            mode: CompactionMode::Normal,
            coverage_domain: CoverageDomain::WorkingContext,
            compact: (0..tokens.len() - 1).collect(),
            retain: vec![tokens.len() - 1],
            coverage: vec![],
            fingerprint: "capture".into(),
        };
        (messages, layout, plan)
    }

    #[test]
    fn interleaved_round_and_basis_are_atomic_and_retained_tail_is_never_covered() {
        let (messages, layout, plan) = fixture(
            vec![vec![0], vec![1, 3], vec![2], vec![4], vec![5]],
            &[100, 8, 8, 10, 1],
        );
        let manifest = history_manifest(&messages, &layout, &plan).unwrap();
        let cuts = cuts(&messages, &layout, &plan, &manifest, Some("0"), 10);
        assert_eq!(cuts, [3]);
        let mut portions = Portions::new(
            PreparedOperation {
                owner: "owner".into(),
                execution_turn: "turn".into(),
                user_initiated: false,
                source_projection: Some(FrozenHistoryRef {
                    format: 1,
                    manifest_id: "capture".into(),
                    messages: 6,
                    identity_sha256: "a".repeat(64),
                }),
                expected_checkpoint: Some("0".into()),
                summary_basis: Some("0".into()),
                operation_deadline_ms: Some(999),
                projection_version: 1,
                source_epochs: BTreeMap::from([("thread".into(), 1)]),
                plan,
                manifest,
                target_identity: "frame".into(),
                target_tokens: 10,
            },
            cuts,
        );
        let first = portions.next(None).unwrap();
        assert_eq!(first.summary_basis.as_deref(), Some("0"));
        assert_eq!(
            first.manifest.iter().map(|e| e.unit).collect::<Vec<_>>(),
            [0, 1, 1]
        );
        assert!(first.manifest.iter().all(|e| !e.reference_only));
        assert!(!portions.finished());
        let next = portions.next(Some("published")).unwrap();
        assert!(portions.finished());
        assert_eq!(next.expected_checkpoint.as_deref(), Some("published"));
        assert_eq!(next.summary_basis, next.expected_checkpoint);
        assert_eq!(next.operation_deadline_ms, first.operation_deadline_ms);
        assert_eq!(next.source_projection, first.source_projection);
        assert_eq!(next.plan.coverage_domain, CoverageDomain::WorkingContext);
        assert_eq!(
            next.manifest
                .iter()
                .map(|e| (e.ordinal, e.source.id.as_str(), e.reference_only))
                .collect::<Vec<_>>(),
            [(0, "3", false), (1, "4", true)]
        );
    }

    #[test]
    fn provider_bound_state_stays_with_its_entire_prefix() {
        let (mut messages, layout, plan) = fixture((0..6).map(|i| vec![i]).collect(), &[10; 6]);
        messages[3].provider_replay_state = Some(pioneer_provider::ProviderReplayState::for_model(
            "openai",
            "unknown",
            serde_json::json!({"opaque":"unrecognized"}),
        ));
        let manifest = history_manifest(&messages, &layout, &plan).unwrap();
        assert_eq!(
            cuts(&messages, &layout, &plan, &manifest, Some("0"), 5),
            [4]
        );
    }

    #[test]
    fn page_budget_yields_whole_prefixes_without_a_checkpoint_only_operation() {
        let page = SOURCE_PAGE_ROWS as usize;
        let size = 2 * page + 2;
        let (messages, layout, plan) =
            fixture((0..size).map(|i| vec![i]).collect(), &vec![1; size]);
        let manifest = history_manifest(&messages, &layout, &plan).unwrap();
        assert_eq!(
            cuts(&messages, &layout, &plan, &manifest, Some("0"), u64::MAX),
            [page, 2 * page]
        );
    }

    #[test]
    fn independent_actors_do_not_delay_publication_until_the_entire_fanout_is_reduced() {
        let (messages, layout, plan) = fixture((0..6).map(|i| vec![i]).collect(), &[1; 6]);
        let mut manifest = history_manifest(&messages, &layout, &plan).unwrap();
        for entry in &mut manifest {
            entry.thread_id = format!("actor-{}", entry.ordinal);
        }
        assert_eq!(
            cuts(&messages, &layout, &plan, &manifest, Some("0"), 100),
            [2, 4]
        );
    }
}
