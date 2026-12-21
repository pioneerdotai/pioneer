//! One optional, independent raw portion ahead of the durable cursor.
//! The runner owns both futures. Only the normal ordered candidate transition
//! can grant coverage, even when the second transport finishes first.
use super::*;
use pioneer_compaction::summary::{SummaryCompletion, SummaryFailure};

pub(super) type Response = Result<SummaryCompletion, SummaryFailure>;

pub(super) struct Pending {
    pub start: SourceCursor,
    pub portion: Portion,
    pub prepared: shared::Prepared,
}

pub(super) struct Completed {
    pub pending: Pending,
    pub started_ms: u64,
    pub finished_ms: u64,
    pub result: Response,
}

impl CompactionRunner {
    pub(super) async fn independent_portion(
        &self,
        state: &RunnerState,
        first: &Portion,
        prepared: &shared::Prepared,
        references: u64,
    ) -> Result<Option<Pending>> {
        let Some(next) = &prepared.reduction else {
            return Ok(None);
        };
        if self.summarizer.independent().is_none()
            || first.final_portion
            || prepared.reuse.is_some()
            || !state
                .reduction
                .as_ref()
                .is_some_and(|r| !r.join && !r.continuing)
            || state.portion_attempts != 0
            || state.retry_feedback.is_some()
            || next.join
            || next.continuing
            || next.done
            || first.cursor.character != 0
            || first.cursor.source != 0
            || first.cursor <= state.cursor
            || first
                .completed
                .iter()
                .any(|source| source.scope.starts_with("checkpoint:"))
        {
            return Ok(None);
        }
        let mut preview = state.clone();
        preview.cursor = first.cursor;
        preview.attempts = state
            .attempts
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("attempt overflow"))?;
        preview.reduction = Some(next.clone());
        // This request cannot consume either the first result or a shared
        // producer lease. A partial final unit may continue only after commit.
        let mut portion = self.portion(&preview, AttemptPurpose::Portion).await?;
        if !portion.request.input.previous_summary.is_empty()
            || !portion.request.input.reference_only.is_empty()
            || portion
                .request
                .input
                .compact_units
                .iter()
                .flat_map(|part| &part.sources)
                .any(|source| source.scope.starts_with("checkpoint:"))
        {
            return Ok(None);
        }
        let prepared = self
            .prepare_shared(
                &preview,
                AttemptPurpose::Portion,
                &mut portion,
                references,
                true,
            )
            .await?;
        Ok(Some(Pending {
            start: first.cursor,
            portion,
            prepared,
        }))
    }

    pub(super) async fn dispatch(
        &self,
        request: SummaryRequest,
        other: Option<Pending>,
        started_ms: u64,
    ) -> (Response, u64, Option<Completed>) {
        let primary = async {
            let result = self.summarizer.summarize(request).await;
            (result, self.clock.now_ms())
        };
        let Some((pending, service)) = other.zip(self.summarizer.independent()) else {
            let (result, end) = primary.await;
            return (result, end, None);
        };
        let second = async {
            let result = service.summarize(pending.portion.request.clone()).await;
            Completed {
                pending,
                started_ms,
                finished_ms: self.clock.now_ms(),
                result,
            }
        };
        // An early rejection of the first request (especially overflow) must
        // not wait for, or be masked by a timeout of, speculative work.
        tokio::pin!(primary, second);
        tokio::select! { biased;
            (result,end) = &mut primary => {
                let completed = if result.is_ok() {Some(second.await)} else {None};
                (result,end,completed)
            }
            completed = &mut second => {
                let (result,end) = primary.await;
                (result,end,Some(completed))
            }
        }
    }
}
