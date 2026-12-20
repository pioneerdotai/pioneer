//! The rendezvous has no authority over an actor's history. Every recipient
//! reads its own admitted sources, proves the same ordered input and persists
//! independent coverage. Only neutral text crosses between operations.
use super::*;
use pioneer_compaction::{
    runner::Reduction,
    summary::{CompletionKind, SummaryCompletion},
};
use pioneer_crud::compaction::{ManifestEntry, SummaryAccess};
use sha2::{Digest, Sha256};

// Limit persisted IDs and proofs to one existing admission quantum. Actual
// join widths depend on the framed token budget and any overflow ceiling.
const MAX_PENDING: usize = SOURCE_PAGE_ROWS as usize;

pub(super) struct Prepared {
    pub reuse: Option<SummaryCompletion>,
    pub reduction: Option<Reduction>,
}

fn extend(hash: &mut Sha256, value: impl serde::Serialize) -> Result<()> {
    let bytes = serde_json::to_vec(&value)?;
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
    Ok(())
}

impl CompactionRunner {
    pub(super) async fn release_summary(&self, cp: Option<&Checkpoint>) {
        let mut lease = self.summary_lease.lock().await;
        if let Some(ticket) = lease.as_ref() {
            // Publication of the durable local candidate already succeeded.
            // A missing cache must never roll back an actor's runner.
            if let Err(error) = self.store.compaction_summary_finish(ticket, cp).await {
                tracing::warn!(%error,"shared summary ticket could not be settled");
            }
            *lease = None;
        }
    }

    // No prefix cuts or cross-owner reuse for emergency/correction inputs.
    // These can include retained private text. Bind the complete serialized
    // request to this owner, projection and prior checkpoint. Each recipient
    // has independently materialized and authorized its own sources.
    async fn exact_access(
        &self,
        state: &RunnerState,
        purpose: AttemptPurpose,
        p: &Portion,
    ) -> Result<Option<SummaryCompletion>> {
        let req = &p.request;
        let mut hash = Sha256::new();
        extend(
            &mut hash,
            (
                "owner-exact-v1",
                &self.workspace,
                &self.snapshot.owner,
                &self.snapshot.source_epochs,
                &self.snapshot.expected_checkpoint,
                &state.previous_checkpoint,
                state.cursor,
                purpose,
                state.source_text_projection_version,
                &req.selection,
                self.summarizer.model_budget(),
                req.instructions(),
                req.output_cap,
            ),
        )?;
        // Hash large inputs incrementally, without another encoded transcript.
        extend(
            &mut hash,
            (
                req.input.mode,
                req.input.coverage_domain,
                req.input.target_tokens,
                &req.input.previous_summary,
                req.input.compact_units.len(),
                req.input.reference_only.len(),
            ),
        )?;
        for part in &req.input.compact_units {
            extend(&mut hash, part)?;
        }
        for reference in &req.input.reference_only {
            extend(&mut hash, reference)?;
        }
        let key = hash.finalize().into();
        Ok(self.access(key, &[key]).await?.1)
    }

    // The renderer already checked publication, workspace, thread, owner and
    // immutable identity. Only adopt the entire, unmodified summary. We still
    // commit a local candidate covering that one manifest source, never an
    // edge to the other actor's private checkpoint chain.
    async fn imported_summary(
        &self,
        state: &RunnerState,
        first: &ManifestEntry,
        p: &Portion,
    ) -> Result<Option<SummaryCompletion>> {
        if !is_whole_checkpoint(state, first, p) {
            return Ok(None);
        }
        let metadata = self
            .store
            .compaction_checkpoint_body(&first.source.id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("imported checkpoint unavailable"))?;
        ensure!(
            metadata.identity_sha256 == first.source.version
                && first.source.scope.strip_prefix("checkpoint:") == Some(metadata.owner.as_str()),
            "imported checkpoint changed"
        );
        if metadata.format_version != 1 {
            return Ok(None);
        }
        let rendered: String = p
            .request
            .input
            .compact_units
            .iter()
            .map(|part| part.text.as_str())
            .collect();
        if rendered != metadata.summary {
            return Ok(None);
        }
        let completion = SummaryCompletion {
            text: rendered,
            kind: CompletionKind::Complete,
            input_tokens: Some(0),
            output_tokens: Some(0),
        };
        Ok(
            validate_summary_classified(&completion, p.request.output_cap)
                .is_ok_and(|text| text == completion.text)
                .then_some(completion),
        )
    }

    // When the entire remaining tail fits alongside the sole private basis,
    // a separate final join would only repeat this request. Never trim raw
    // sources or retained context to make this optimization fit.
    async fn finish_with_basis(
        &self,
        state: &RunnerState,
        r: &Reduction,
        p: &mut Portion,
        references: u64,
    ) -> Result<bool> {
        if !p.final_portion
            || r.continuing
            || r.pending.len() != 1
            || r.proofs.as_slice() != [None]
            || !p.request.input.previous_summary.is_empty()
            || state.overflow_rejections != 0
            || p.completed
                .iter()
                .any(|source| source.scope.starts_with("checkpoint:"))
        {
            return Ok(false);
        }
        let id = &r.pending[0];
        let basis = self
            .store
            .compaction_checkpoint_body(id)
            .await?
            .ok_or_else(|| anyhow::anyhow!("missing local summary basis"))?;
        ensure!(
            basis.operation_id == self.snapshot.id
                || Some(id) == self.snapshot.expected_checkpoint.as_ref(),
            "unrelated reduction basis"
        );
        let mut combined = self.request(state, basis.summary);
        combined.retry_feedback = p.request.retry_feedback;
        if references > 0 {
            let excerpts = self.reference_excerpts_for(&state.input_renderings).await?;
            if excerpts.len() as u64 != references {
                return Ok(false);
            }
            for e in excerpts {
                ensure!(
                    self.store
                        .compaction_references_current(
                            &self.workspace,
                            &e.thread,
                            std::slice::from_ref(&e.source)
                        )
                        .await?,
                    "stale local reference"
                );
                combined.input.reference_only.push(ReferenceMaterial {
                    source: e.source.clone(),
                    text: e.text.clone(),
                });
            }
        }
        std::mem::swap(
            &mut combined.input.compact_units,
            &mut p.request.input.compact_units,
        );
        if self.portion_fits(
            state,
            self.summarizer.input_tokens(&combined)?,
            combined.output_cap,
        ) {
            p.request = combined;
            return Ok(true);
        }
        p.request.input.compact_units = combined.input.compact_units;
        Ok(false)
    }

    pub(super) async fn prepare_shared(
        &self,
        state: &RunnerState,
        purpose: AttemptPurpose,
        p: &mut Portion,
        reference_count: u64,
        independent: bool,
    ) -> Result<Prepared> {
        let Some(mut r) = state
            .reduction
            .clone()
            .filter(|_| purpose == AttemptPurpose::Portion)
        else {
            let reuse = if purpose == AttemptPurpose::Correction
                || self.snapshot.plan.mode == pioneer_compaction::CompactionMode::Emergency
            {
                self.exact_access(state, purpose, p).await?
            } else {
                // Older, non-neutral runner formats keep their original path.
                None
            };
            return Ok(Prepared {
                reuse,
                reduction: state.reduction.clone(),
            });
        };
        let id = format!("{}:summary:{}", self.snapshot.id, state.attempts + 1);
        if r.join {
            // Joins never import the producer's ancestry, private references or grants.
            let consumed = p.request.input.compact_units.len() + 1;
            ensure!(consumed <= r.pending.len(), "invalid reduction boundary");
            ensure!(r.proofs.len() == r.pending.len(), "missing provenance");
            let mut reuse = None;
            let mut proof = None;
            // A local fold can also be identical (e.g. reviewer and
            // coordinator). Match the entire private input, including the
            // origin and epoch of every admitted reference. A truncated
            // reference list is never an exact equivalent.
            let with_references = r.done && consumed == r.pending.len();
            if r.proofs[..consumed].iter().all(Option::is_some)
                && (!with_references
                    || p.request.input.reference_only.len() as u64 == reference_count)
            {
                let mut hash = Sha256::new();
                let req = &p.request;
                extend(
                    &mut hash,
                    (
                        "join-v1",
                        &self.workspace,
                        &req.selection,
                        self.summarizer.model_budget(),
                        req.instructions(),
                        req.output_cap,
                        &r.proofs[..consumed],
                        &req.input,
                    ),
                )?;
                if with_references && reference_count > 0 {
                    let references = self.reference_excerpts_for(&state.input_renderings).await?;
                    ensure!(
                        references.len() == req.input.reference_only.len(),
                        "incomplete reference proof"
                    );
                    for reference in references {
                        extend(
                            &mut hash,
                            (
                                &reference.thread,
                                self.snapshot.source_epochs.get(&reference.thread),
                            ),
                        )?;
                    }
                }
                let key = hash.finalize().into();
                proof = Some(key);
                (_, reuse) = self.access(key, &[key]).await?;
            }
            r.pending.drain(..consumed);
            r.pending.insert(0, id);
            r.proofs.drain(..consumed);
            r.proofs.insert(0, proof);
            r.join = r.done && r.pending.len() > 1;
            p.final_portion = r.done && !r.join;
            return Ok(Prepared {
                reuse,
                reduction: Some(r),
            });
        }
        let entries = self
            .store
            .compaction_manifest_page(
                &self.snapshot.id,
                false,
                state.cursor.unit,
                state.cursor.source,
            )
            .await?;
        let first = entries
            .first()
            .ok_or_else(|| anyhow::anyhow!("missing admitted source"))?;
        let req = &p.request;
        ensure!(
            req.input.reference_only.is_empty()
                && req.input.coverage_domain == pioneer_compaction::CoverageDomain::WorkingContext,
            "non-neutral portion"
        );
        let imported = self.imported_summary(state, first, p).await?;
        let source_count = p.completed.len() + usize::from(p.cursor.character != 0);
        let mixed = entries
            .iter()
            .take(source_count)
            .any(|entry| entry.thread_id != first.thread_id);
        // Keep private inputs out of the rendezvous, including continuations.
        // They still undergo the same source-by-source order check below.
        let private =
            independent || mixed || imported.is_some() || (r.continuing && r.chain.is_none());
        let mut hash = Sha256::new();
        if !private {
            // The anchor selects a bounded bucket only. An exact prefix proof,
            // including the actual prior output and projection, authorizes a hit.

            extend(
                &mut hash,
                (
                    "neutral-v1",
                    &self.workspace,
                    &req.selection,
                    self.summarizer.model_budget(),
                    req.instructions(),
                    req.output_cap,
                    req.input.target_tokens,
                    req.input.mode,
                    req.input.coverage_domain,
                    state.source_text_projection_version,
                    r.chain,
                    &req.input.previous_summary,
                ),
            )?;
        }
        let mut cuts = Vec::new();
        let mut keys = Vec::new();
        let mut consumed = 0;
        let mut anchor = [0; 32];
        for (i, part) in req.input.compact_units.iter().enumerate() {
            let entry = entries
                .get(consumed)
                .ok_or_else(|| anyhow::anyhow!("source outside admitted page"))?;
            ensure!(
                part.sources.as_slice() == std::slice::from_ref(&entry.source)
                    && part.unit == entry.unit - first.unit,
                "admitted source order changed"
            );
            ensure!(
                entry.thread_id == first.thread_id || private,
                "unexpected execution change"
            );
            if !private {
                let epoch = self.snapshot.source_epochs.get(&entry.thread_id);
                extend(&mut hash, (&entry.thread_id, epoch, part))?;
                if i == 0 {
                    anchor = hash.clone().finalize().into();
                }
            }
            if consumed < p.completed.len()
                && p.completed[consumed] == entry.source
                && req
                    .input
                    .compact_units
                    .get(i + 1)
                    .is_none_or(|next| next.part == 0)
            {
                consumed += 1;
            }
            if !private && (part.last_part || i + 1 == req.input.compact_units.len()) {
                cuts.push((i + 1, consumed));
                keys.push(hash.clone().finalize().into());
            }
        }
        ensure!(consumed == p.completed.len(), "incomplete source proof");
        if !independent
            && self
                .finish_with_basis(state, &r, p, reference_count)
                .await?
        {
            return Ok(Prepared {
                reuse: None,
                reduction: None,
            });
        }
        let (proof, reuse) = if private {
            (None, imported)
        } else {
            // A shorter admitted sibling can end inside the longer request
            // even when the longer actor reaches the provider first. Only
            // honour hints at complete local unit boundaries, then prove the
            // exact prefix as usual. A hint never supplies text or coverage.
            if keys.len() > 1 {
                let stops = cuts[..cuts.len() - 1]
                    .iter()
                    .map(|(_, count)| {
                        let entry = &entries[count - 1];
                        boundary_key(&self.workspace, &self.snapshot, entry)
                    })
                    .collect::<Result<Vec<_>>>()?;
                if let Some(stop) = self.store.compaction_first_boundary(&stops).await? {
                    keys.truncate(stop + 1);
                }
            }
            let (index, reuse) = self.access(anchor, &keys).await?;
            let (parts, count) = cuts[index];
            if parts < p.request.input.compact_units.len() {
                let next = &entries[count];
                p.cursor = SourceCursor {
                    unit: next.unit,
                    source: 0,
                    character: 0,
                };
                p.completed.truncate(count);
                p.request.input.compact_units.truncate(parts);
                p.final_portion = false;
            }
            (Some(keys[index]), reuse)
        };
        let last = p
            .completed
            .len()
            .checked_sub(1)
            .and_then(|i| entries.get(i))
            .unwrap_or(first);
        r.done = p.final_portion;
        r.continuing = if r.done {
            false
        } else if p.cursor.source > 0 || p.cursor.character > 0 {
            true
        } else if isolate_first(&entries) {
            false
        } else if let Some(next) = entries.get(p.completed.len()) {
            same_run(last, next)
        } else {
            self.store
                .compaction_manifest_page(&self.snapshot.id, false, p.cursor.unit, p.cursor.source)
                .await?
                .first()
                .is_some_and(|next| same_run(last, next))
        };
        r.chain = if r.continuing { proof } else { None };
        if !r.continuing {
            r.pending.push(id);
            r.proofs.push(proof);
            r.join = r.pending.len() >= MAX_PENDING
                || (r.done && (r.pending.len() > 1 || reference_count > 0));
        }
        p.final_portion = r.done && !r.join;
        Ok(Prepared {
            reuse,
            reduction: Some(r),
        })
    }

    async fn access(
        &self,
        anchor: [u8; 32],
        keys: &[[u8; 32]],
    ) -> Result<(usize, Option<SummaryCompletion>)> {
        let _access = pioneer_observability::turn_startup::current_stage(
            pioneer_observability::turn_startup::Stage::CompactionSummaryAccess,
        );
        match self.store.compaction_summary_access(anchor, keys).await? {
            SummaryAccess::Produce(ticket) => {
                *self.summary_lease.lock().await = Some(ticket);
                Ok((keys.len() - 1, None))
            }
            SummaryAccess::Reuse { summary, index } => Ok((
                index,
                Some(SummaryCompletion {
                    text: summary,
                    kind: CompletionKind::Complete,
                    input_tokens: Some(0),
                    output_tokens: Some(0),
                }),
            )),
        }
    }

    /// Fold the longest ordered prefix that fits. An intermediate join has no
    /// coverage. It neither moves the raw cursor nor grants publication.
    pub(super) async fn join_summaries(&self, state: &RunnerState) -> Result<Portion> {
        let r = state.reduction.as_ref().unwrap();
        ensure!(
            (1..=MAX_PENDING).contains(&r.pending.len()) && !r.continuing,
            "invalid pending summary count"
        );
        let mut request = self.request(state, String::new());
        if !r.done && r.proofs.iter().all(Option::is_some) {
            request.input.coverage_domain = pioneer_compaction::CoverageDomain::WorkingContext;
        }
        let mut sizing = PortionSizing::new(0);
        for (i, id) in r.pending.iter().enumerate() {
            let cp = self
                .store
                .compaction_checkpoint_body(id)
                .await?
                .ok_or_else(|| anyhow::anyhow!("reduction basis missing"))?;
            ensure!(
                cp.operation_id == self.snapshot.id
                    || Some(id) == self.snapshot.expected_checkpoint.as_ref(),
                "unrelated reduction basis"
            );
            if i == 0 {
                request.input.previous_summary = cp.summary;
                let tokens = self.summarizer.input_tokens(&request)?;
                ensure!(
                    self.portion_fits(state, tokens, request.output_cap),
                    SummaryInputCapacity
                );
                sizing = PortionSizing::new(tokens);
                continue;
            }
            let part = SummaryPart {
                sources: vec![],
                unit: i as u64,
                part: 0,
                last_part: true,
                text: cp.summary,
            };
            let units = summary_component_units(&part)?.saturating_add(u64::from(i > 1));
            if !self.portion_fits(state, sizing.with(units), request.output_cap) {
                ensure!(i >= 2, SummaryInputCapacity);
                break;
            }
            sizing.add(units);
            request.input.compact_units.push(part);
        }
        // Check the transport's full framing once, including custom transports.
        while !self.portion_fits(
            state,
            self.summarizer.input_tokens(&request)?,
            request.output_cap,
        ) {
            ensure!(request.input.compact_units.len() > 1, SummaryInputCapacity);
            request.input.compact_units.pop();
        }
        if r.done && r.pending.len() == 1 + request.input.compact_units.len() {
            let mut sizing = PortionSizing::new(self.summarizer.input_tokens(&request)?);
            for e in self.reference_excerpts_for(&state.input_renderings).await? {
                ensure!(
                    self.store
                        .compaction_references_current(
                            &self.workspace,
                            &e.thread,
                            std::slice::from_ref(&e.source)
                        )
                        .await?,
                    "stale local reference"
                );
                let size = e.summary_units + u64::from(!request.input.reference_only.is_empty());
                if self.portion_fits(state, sizing.with(size), request.output_cap) {
                    sizing.add(size);
                    request.input.reference_only.push(ReferenceMaterial {
                        source: e.source.clone(),
                        text: e.text.clone(),
                    });
                }
            }
        }
        Ok(Portion {
            request,
            cursor: state.cursor,
            completed: vec![],
            final_portion: false,
        })
    }
}

pub(super) fn same_run(first: &ManifestEntry, next: &ManifestEntry) -> bool {
    first.thread_id == next.thread_id
        && !first.source.scope.starts_with("checkpoint:")
        && !next.source.scope.starts_with("checkpoint:")
}

fn is_whole_checkpoint(state: &RunnerState, first: &ManifestEntry, p: &Portion) -> bool {
    first.source.scope.starts_with("checkpoint:")
        && state.cursor.source == 0
        && state.cursor.character == 0
        && !state.reduction.as_ref().is_some_and(|r| r.continuing)
        && p.request.input.previous_summary.is_empty()
        && p.completed.as_slice() == std::slice::from_ref(&first.source)
        && p.request
            .input
            .compact_units
            .last()
            .is_some_and(|part| part.last_part)
        && p.request
            .input
            .compact_units
            .iter()
            .all(|part| part.sources.as_slice() == std::slice::from_ref(&first.source))
}

pub(super) fn isolate_first(page: &[ManifestEntry]) -> bool {
    page.first()
        .is_some_and(|first| first.source.scope.starts_with("checkpoint:"))
}

// A new child must be independently admitted. Do not start a child whose
// end is beyond this manifest page: it can run alongside the preceding tail.
pub(super) fn can_pack(
    snapshot: &OperationSnapshot,
    origin: &str,
    page: &[ManifestEntry],
    full_page: bool,
    continuing: bool,
) -> bool {
    let Some(next) = page.first() else {
        return false;
    };
    if next.source.scope.starts_with("checkpoint:") {
        return false;
    }
    if next.thread_id == origin {
        return true;
    }
    !continuing
        && snapshot.source_epochs.contains_key(origin)
        && snapshot.source_epochs.contains_key(&next.thread_id)
        && (!full_page || page.iter().any(|e| e.thread_id != next.thread_id))
}

fn boundary_key(
    workspace: &str,
    snapshot: &OperationSnapshot,
    entry: &ManifestEntry,
) -> Result<[u8; 32]> {
    let mut hash = Sha256::new();
    extend(
        &mut hash,
        (
            "boundary-v1",
            workspace,
            &entry.thread_id,
            snapshot.source_epochs.get(&entry.thread_id),
            &entry.source,
        ),
    )?;
    Ok(hash.finalize().into())
}

/// Process the page already selected for admission. The lookahead
/// distinguishes an actual fork from an arbitrary database page break.
pub(super) fn page_boundaries(
    workspace: &str,
    snapshot: &OperationSnapshot,
    page: &[ManifestEntry],
    following: Option<&ManifestEntry>,
) -> Result<Vec<[u8; 32]>> {
    let mut keys = Vec::new();
    for (index, entry) in page.iter().enumerate() {
        if entry.reference_only {
            continue;
        }
        let next = page.get(index + 1).or(following);
        if next.is_none_or(|next| {
            next.reference_only || (next.unit != entry.unit && next.thread_id != entry.thread_id)
        }) {
            keys.push(boundary_key(workspace, snapshot, entry)?);
        }
    }
    Ok(keys)
}
