//! Durable, deterministic state transitions for one compaction operation.
//! The integration layer persists each transition with CAS before performing
//! its action. Source payloads and summary text are never copied into this state.
use crate::{ATTEMPT_MILLIS, ModelBudget, summary::SummaryRetryFeedback};
use serde::{Deserialize, Serialize};

/// Compatibility of unfinished work with the current model history.
/// Change this when the same cursor could refer to different text. Published
/// checkpoints are identified by their source coverage, independently of this.
pub const MODEL_HISTORY_SOURCE_TEXT_PROJECTION_VERSION: u32 = 9;

/// Sparse instructions for sources represented by another input in the
/// accepted model history. Keys are final manifest ordinals, never payloads.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum InputRendering {
    CoveredByProjection,
    SuppressCopyMedia,
}
pub type InputRenderings = std::collections::BTreeMap<u64, InputRendering>;

/// Pending entries are this operation's own immutable checkpoint IDs (or
/// the admitted basis). No text or cross-owner ancestry enters runner state.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reduction {
    pub pending: Vec<String>,
    pub proofs: Vec<Option<[u8; 32]>>,
    pub continuing: bool,
    pub join: bool,
    pub done: bool,
    pub chain: Option<[u8; 32]>,
    /// Reserved with the primary claim. Neither cursor advances until an
    /// ordered candidate is durable. Recovery retries from the first cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrent_cursor: Option<SourceCursor>,
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceCursor {
    pub unit: u64,
    pub source: u32,
    pub character: u64,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum AttemptPurpose {
    Portion,
    Correction,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum FailureKind {
    /// Confirmed provider context/payload overflow; only the runner may shrink.
    InputOverflow,
    Transient,
    Permanent,
    InvalidCompletion,
    InsufficientEffect,
    Deadline,
    Cancelled,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum RunnerPhase {
    Ready {
        purpose: AttemptPurpose,
    },
    Attempt {
        number: u64,
        purpose: AttemptPurpose,
        deadline_ms: u64,
    },
    Backoff {
        purpose: AttemptPurpose,
        not_before_ms: u64,
    },
    Candidate {
        checkpoint: String,
        final_portion: bool,
    },
    Commit {
        checkpoint: String,
    },
    Applied {
        checkpoint: String,
    },
    Failed {
        kind: FailureKind,
    },
}
/// Durable operational diagnostics contain only classified metadata, never raw
/// provider/transport errors, request bodies, paths or credentials.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct FailureDiagnostic {
    pub stage: String,
    pub code: String,
    pub explanation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc_code: Option<i64>,
}
impl FailureDiagnostic {
    pub fn new(stage: &str, code: &str, explanation: &str) -> Self {
        Self {
            stage: stage.into(),
            code: code.into(),
            explanation: explanation.into(),
            rpc_code: None,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttemptObservation {
    pub number: u64,
    pub started_ms: u64,
    pub finished_ms: Option<u64>,
    pub estimated_input_tokens: u64,
    pub output_cap: u64,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub completion: Option<crate::summary::CompletionKind>,
    pub failure: Option<FailureKind>,
    #[serde(default)]
    pub diagnostic: Option<FailureDiagnostic>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RunnerState {
    pub generation: u64,
    pub deadline_ms: u64,
    pub attempts: u64,
    pub retries: u8,
    /// Claims for the current portion (or correction), persisted before I/O.
    /// Accepted candidates and an admitted resume reset this
    /// independently of operation-wide retries.
    #[serde(default)]
    pub portion_attempts: u8,
    pub corrections: u8,
    /// Overflow allowance belongs to this source portion, survives restart and
    /// admitted resume, and resets only when a candidate advances coverage.
    #[serde(default)]
    pub overflow_rejections: u8,
    #[serde(default)]
    pub overflow_input_ceiling: Option<u64>,
    pub target_tokens: u64,
    /// Missing stamps deserialize to zero and cannot resume.
    #[serde(default)]
    pub source_text_projection_version: u32,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub input_renderings: InputRenderings,
    pub cursor: SourceCursor,
    pub previous_checkpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reduction: Option<Reduction>,
    pub phase: RunnerPhase,
    /// Safe phase before a resumable failure; legacy portions recover from their cursor.
    #[serde(default)]
    pub resume_phase: Option<RunnerPhase>,
    /// Feedback for this request, retained across retries without a completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry_feedback: Option<SummaryRetryFeedback>,
    #[serde(default)]
    pub observation: Option<AttemptObservation>,
    #[serde(default)]
    pub diagnostic: Option<FailureDiagnostic>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunnerAction {
    Prepare(AttemptPurpose),
    WaitUntil(u64),
    RecoverInterruptedAttempt,
    ValidateCandidate {
        checkpoint: String,
        final_portion: bool,
    },
    Commit(String),
    Terminal,
    Expired,
}

impl RunnerState {
    pub fn has_current_projection(&self) -> bool {
        self.source_text_projection_version == MODEL_HISTORY_SOURCE_TEXT_PROJECTION_VERSION
    }

    pub fn new(
        deadline_ms: u64,
        model: &ModelBudget,
        goal: u64,
        previous_checkpoint: Option<String>,
    ) -> anyhow::Result<Self> {
        let target_tokens = model.summarizer_cap(goal)?;
        anyhow::ensure!(target_tokens > 0, "summarizer has no output capacity");
        Ok(Self {
            resume_phase: None,
            retry_feedback: None,
            observation: None,
            diagnostic: None,
            generation: 0,
            deadline_ms,
            attempts: 0,
            retries: 0,
            portion_attempts: 0,
            corrections: 0,
            overflow_rejections: 0,
            overflow_input_ceiling: None,
            target_tokens,
            source_text_projection_version: MODEL_HISTORY_SOURCE_TEXT_PROJECTION_VERSION,
            input_renderings: Default::default(),
            cursor: SourceCursor::default(),
            previous_checkpoint,
            reduction: None,
            phase: RunnerPhase::Ready {
                purpose: AttemptPurpose::Portion,
            },
        })
    }
    /// Local admission for the next representation, in addition to model fits.
    /// Integrations must refuse preparation if protected framing cannot fit.
    pub fn input_ceiling(&self) -> Option<u64> {
        self.overflow_input_ceiling
    }
    pub fn action(&self, now_ms: u64) -> RunnerAction {
        if matches!(
            self.phase,
            RunnerPhase::Applied { .. } | RunnerPhase::Failed { .. }
        ) {
            return RunnerAction::Terminal;
        }
        if now_ms >= self.deadline_ms {
            return RunnerAction::Expired;
        }
        match &self.phase {
            RunnerPhase::Ready { purpose } => RunnerAction::Prepare(*purpose),
            RunnerPhase::Backoff {
                purpose,
                not_before_ms,
            } if now_ms >= *not_before_ms => RunnerAction::Prepare(*purpose),
            RunnerPhase::Backoff { not_before_ms, .. } => RunnerAction::WaitUntil(*not_before_ms),
            RunnerPhase::Attempt { .. } => RunnerAction::RecoverInterruptedAttempt,
            RunnerPhase::Candidate {
                checkpoint,
                final_portion,
            } => RunnerAction::ValidateCandidate {
                checkpoint: checkpoint.clone(),
                final_portion: *final_portion,
            },
            RunnerPhase::Commit { checkpoint } => RunnerAction::Commit(checkpoint.clone()),
            RunnerPhase::Applied { .. } | RunnerPhase::Failed { .. } => RunnerAction::Terminal,
        }
    }
    /// Persist the returned state before making any transport call. In-flight
    /// attempts are recovered as interrupted attempts, never silently reset.
    pub fn claim(&self, now_ms: u64) -> anyhow::Result<Self> {
        let RunnerAction::Prepare(purpose) = self.action(now_ms) else {
            anyhow::bail!("attempt is not admitted")
        };
        // Legacy Backoff records lack the new counter. Their scheduled
        // transient retries conservatively bound calls already consumed.
        let consumed =
            if self.portion_attempts == 0 && matches!(self.phase, RunnerPhase::Backoff { .. }) {
                self.retries
            } else {
                self.portion_attempts
            };
        anyhow::ensure!(
            self.overflow_rejections <= 4 && consumed >= self.overflow_rejections,
            "invalid persisted overflow retry counters"
        );
        anyhow::ensure!(
            consumed.saturating_sub(self.overflow_rejections) < 3,
            "portion attempt limit exhausted"
        );
        let mut next = self.next()?;
        next.portion_attempts = consumed
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("portion attempt counter overflow"))?;
        next.attempts = next
            .attempts
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("attempt counter overflow"))?;
        next.observation = None;
        next.diagnostic = None;
        next.phase = RunnerPhase::Attempt {
            number: next.attempts,
            purpose,
            deadline_ms: self.deadline_ms.min(now_ms.saturating_add(ATTEMPT_MILLIS)),
        };
        Ok(next)
    }
    pub fn attempt_failed(
        &self,
        kind: FailureKind,
        now_ms: u64,
        retry_after_ms: Option<u64>,
    ) -> anyhow::Result<Self> {
        self.attempt_failed_inner(kind, now_ms, retry_after_ms, false)
    }

    /// The completed-history owner can wake after the operation expires.
    /// Preserve the retry receipt (including Retry-After) across that boundary.
    pub fn background_transport_failure(
        &self,
        now_ms: u64,
        retry_after_ms: u64,
    ) -> anyhow::Result<Self> {
        self.attempt_failed_inner(FailureKind::Transient, now_ms, Some(retry_after_ms), true)
    }

    fn attempt_failed_inner(
        &self,
        kind: FailureKind,
        now_ms: u64,
        retry_after_ms: Option<u64>,
        background_transport: bool,
    ) -> anyhow::Result<Self> {
        let RunnerPhase::Attempt { purpose, .. } = self.phase else {
            anyhow::bail!("no current attempt")
        };
        let mut next = self.next()?;
        // A transport retry can replay the same request. Overflow instead
        // prepares a smaller input, and validation supplies fresh feedback.
        if !matches!(kind, FailureKind::Transient | FailureKind::Deadline) {
            next.retry_feedback = None;
        }
        if let Some(observation) = &mut next.observation {
            observation.finished_ms = Some(now_ms);
            observation.failure = Some(kind.clone());
        }
        // Legacy Attempt records include their current call plus the already
        // scheduled transient retries. Never grant extra calls on upgrade.
        next.portion_attempts = if self.portion_attempts == 0 {
            self.retries.saturating_add(1)
        } else {
            self.portion_attempts
        };
        if now_ms >= self.deadline_ms && !background_transport {
            next.phase = RunnerPhase::Failed {
                kind: FailureKind::Deadline,
            };
        } else if kind == FailureKind::InputOverflow {
            // The persisted attempt observation is the rejected representation.
            // Each admitted retry must be strictly smaller than that request;
            // four steps bound overflow work even across restart/resume.
            let rejected = self
                .observation
                .as_ref()
                .filter(|observation| observation.number == self.attempts)
                .map(|observation| observation.estimated_input_tokens)
                .filter(|size| self.input_ceiling().is_none_or(|ceiling| *size <= ceiling));
            let step = [85_u64, 70, 50, 35]
                .get(self.overflow_rejections as usize)
                .copied();
            let ceiling = rejected.zip(step).and_then(|(size, share)| {
                let smaller = (size as u128 * share as u128 / 100) as u64;
                (smaller > 0 && smaller < size).then_some(smaller)
            });
            if let Some(ceiling) = ceiling {
                next.overflow_rejections = self.overflow_rejections + 1;
                next.overflow_input_ceiling = Some(
                    self.overflow_input_ceiling
                        .map_or(ceiling, |old| old.min(ceiling)),
                );
                next.phase = RunnerPhase::Ready { purpose };
            } else {
                next.phase = RunnerPhase::Failed { kind };
            }
        } else if next
            .portion_attempts
            .saturating_sub(self.overflow_rejections)
            < 3
            && (kind == FailureKind::InvalidCompletion
                || (kind == FailureKind::Transient && self.retries < 2))
        {
            let retry = if kind == FailureKind::Transient {
                self.retries
            } else {
                next.portion_attempts
                    .saturating_sub(self.overflow_rejections)
                    .saturating_sub(1)
            };
            let delay = [2_000_u64, 8_000][retry as usize].max(retry_after_ms.unwrap_or(0));
            let not_before_ms = now_ms.saturating_add(delay);
            if not_before_ms >= self.deadline_ms && !background_transport {
                next.phase = RunnerPhase::Failed {
                    kind: FailureKind::Deadline,
                };
            } else {
                if kind == FailureKind::Transient {
                    next.retries += 1;
                }
                next.phase = RunnerPhase::Backoff {
                    purpose,
                    not_before_ms,
                };
            }
        } else {
            next.phase = RunnerPhase::Failed { kind };
        }
        if matches!(
            next.phase,
            RunnerPhase::Failed {
                kind: FailureKind::InvalidCompletion
            }
        ) {
            next.resume_phase = Some(RunnerPhase::Ready { purpose });
        }
        Ok(next)
    }
    /// Candidate text and this state must be committed in the same transaction.
    /// Coverage is supplied separately by the source materializer, only for
    /// fully consumed units; an intermediate fragment is not coverage.
    pub fn candidate(
        &self,
        attempt: u64,
        checkpoint: String,
        cursor: SourceCursor,
        final_portion: bool,
        now_ms: u64,
    ) -> anyhow::Result<Self> {
        let RunnerPhase::Attempt {
            number,
            purpose,
            deadline_ms,
        } = self.phase
        else {
            anyhow::bail!("no current attempt")
        };
        anyhow::ensure!(
            attempt == number && now_ms < deadline_ms && now_ms < self.deadline_ms,
            "late or superseded completion"
        );
        anyhow::ensure!(
            if purpose == AttemptPurpose::Portion && self.reduction.as_ref().is_some_and(|r| r.join)
            {
                cursor == self.cursor
                    && self
                        .reduction
                        .as_ref()
                        .is_some_and(|r| !r.pending.is_empty() && (!final_portion || r.done))
            } else {
                purpose == AttemptPurpose::Correction || cursor > self.cursor
            },
            "portion made no source progress"
        );
        anyhow::ensure!(
            purpose != AttemptPurpose::Correction || (cursor == self.cursor && final_portion),
            "correction changed source coverage"
        );
        let mut next = self.next()?;
        next.retry_feedback = None;
        next.portion_attempts = 0;
        next.overflow_rejections = 0;
        next.overflow_input_ceiling = None;
        next.cursor = cursor;
        next.previous_checkpoint = Some(checkpoint.clone());
        next.phase = RunnerPhase::Candidate {
            checkpoint,
            final_portion,
        };
        Ok(next)
    }
    pub fn candidate_checked(&self, target_fits: bool) -> anyhow::Result<Self> {
        let RunnerPhase::Candidate {
            checkpoint,
            final_portion,
        } = &self.phase
        else {
            anyhow::bail!("no candidate to validate")
        };
        let mut next = self.next()?;
        next.phase = if !final_portion {
            RunnerPhase::Ready {
                purpose: AttemptPurpose::Portion,
            }
        } else if target_fits {
            RunnerPhase::Commit {
                checkpoint: checkpoint.clone(),
            }
        } else if self.corrections == 0 && self.target_tokens > 1 {
            next.corrections = 1;
            next.target_tokens = (self.target_tokens / 2).max(1);
            RunnerPhase::Ready {
                purpose: AttemptPurpose::Correction,
            }
        } else {
            RunnerPhase::Failed {
                kind: FailureKind::InsufficientEffect,
            }
        };
        Ok(next)
    }
    /// The store calls this only inside the transaction which applies the head CAS.
    pub fn applied(&self, checkpoint: &str) -> anyhow::Result<Self> {
        anyhow::ensure!(
            matches!(&self.phase, RunnerPhase::Commit { checkpoint: expected } if expected == checkpoint),
            "checkpoint is not admitted for commit"
        );
        let mut next = self.next()?;
        next.phase = RunnerPhase::Applied {
            checkpoint: checkpoint.into(),
        };
        Ok(next)
    }
    pub fn terminate(&self, kind: FailureKind) -> anyhow::Result<Self> {
        if matches!(
            self.phase,
            RunnerPhase::Applied { .. } | RunnerPhase::Failed { .. }
        ) {
            return Ok(self.clone());
        }
        let mut next = self.next()?;
        if kind == FailureKind::Deadline {
            next.resume_phase = Some(match &self.phase {
                RunnerPhase::Attempt { purpose, .. } => RunnerPhase::Ready { purpose: *purpose },
                phase => phase.clone(),
            });
        } else {
            next.retry_feedback = None;
        }
        next.phase = RunnerPhase::Failed { kind };
        Ok(next)
    }
    /// Invalid completions resume only through a new foreground admission.
    /// Missing legacy phase is unambiguous only before any correction.
    pub fn can_resume_invalid_completion(&self) -> bool {
        self.has_current_projection()
            && matches!(
                self.phase,
                RunnerPhase::Failed {
                    kind: FailureKind::InvalidCompletion
                }
            )
            && self.cursor > SourceCursor::default()
            && self.previous_checkpoint.is_some()
            && match self.resume_phase {
                Some(RunnerPhase::Ready {
                    purpose: AttemptPurpose::Portion,
                })
                | None => self.corrections == 0,
                Some(RunnerPhase::Ready {
                    purpose: AttemptPurpose::Correction,
                }) => self.corrections == 1,
                _ => false,
            }
            && self.observation.as_ref().is_none_or(|o| {
                o.number == self.attempts && o.failure == Some(FailureKind::InvalidCompletion)
            })
    }
    pub fn resume_invalid_completion(&self, deadline_ms: u64) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.can_resume_invalid_completion(),
            "compaction resume phase is unsafe"
        );
        let mut next = self.next()?;
        next.deadline_ms = deadline_ms;
        next.portion_attempts = next.overflow_rejections;
        next.phase = next.resume_phase.take().unwrap_or(RunnerPhase::Ready {
            purpose: AttemptPurpose::Portion,
        });
        next.observation = None;
        next.diagnostic = None;
        Ok(next)
    }
    /// Only for a newly claimed check on the same completed root Turn.
    /// Before the first candidate there is no checkpoint to restore: the
    /// frozen plan itself is the starting point. Never refund a spent call.
    pub fn resume_background_deadline(&self, deadline_ms: u64) -> Option<Self> {
        if !self.has_current_projection()
            || !matches!(
                self.phase,
                RunnerPhase::Failed {
                    kind: FailureKind::Deadline
                }
            )
            || deadline_ms <= self.deadline_ms
            || self
                .portion_attempts
                .checked_sub(self.overflow_rejections)?
                >= 3
        {
            return None;
        }
        let phase = self.resume_phase.as_ref()?;
        let waiting = matches!(phase, RunnerPhase::Backoff { .. })
            && self.retries > 0
            && self
                .observation
                .as_ref()
                .is_some_and(|o| o.failure == Some(FailureKind::Transient));
        let initial = self.cursor == SourceCursor::default()
            && self.corrections == 0
            && matches!(
                phase,
                RunnerPhase::Ready {
                    purpose: AttemptPurpose::Portion
                }
            )
            && self.observation.as_ref().is_none_or(|o| {
                o.failure.is_none() || o.failure == Some(FailureKind::InputOverflow)
            });
        if !initial && !waiting {
            return None;
        }
        let mut next = self.next().ok()?;
        next.deadline_ms = deadline_ms;
        next.phase = next.resume_phase.take()?;
        Some(next)
    }

    pub fn can_resume_deadline(&self) -> bool {
        self.has_current_projection()
            && matches!(
                self.phase,
                RunnerPhase::Failed {
                    kind: FailureKind::Deadline
                }
            )
            && self.cursor > SourceCursor::default()
            && self.previous_checkpoint.is_some()
            && (self.resume_phase.is_some() || self.corrections == 0)
            && self.observation.as_ref().is_none_or(|o| {
                o.failure.is_none() || o.failure == Some(FailureKind::InputOverflow)
            })
    }
    /// A later admission supplies its existing request budget. Never extend the
    /// interrupted request or reset provider retry/correction budgets. Only
    /// this admitted transition grants a fresh portion budget for a new execution.
    pub fn resume_deadline(&self, deadline_ms: u64, legacy_final: bool) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.can_resume_deadline() && deadline_ms > self.deadline_ms,
            "no resumable deadline progress"
        );
        let mut next = self.next()?;
        next.deadline_ms = deadline_ms;
        next.portion_attempts = next.overflow_rejections;
        next.phase = next.resume_phase.take().unwrap_or_else(|| {
            if legacy_final {
                RunnerPhase::Candidate {
                    checkpoint: self.previous_checkpoint.clone().unwrap(),
                    final_portion: true,
                }
            } else {
                RunnerPhase::Ready {
                    purpose: AttemptPurpose::Portion,
                }
            }
        });
        next.observation = None;
        next.diagnostic = None;
        Ok(next)
    }
    fn next(&self) -> anyhow::Result<Self> {
        let mut next = self.clone();
        if let Some(reduction) = &mut next.reduction {
            reduction.concurrent_cursor = None;
        }
        next.generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("state generation overflow"))?;
        Ok(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn overflow_allowance_does_not_expand_ordinary_invalid_or_transient_retry_limit() {
        let mut current = state();
        let kinds = [
            FailureKind::InputOverflow,
            FailureKind::InvalidCompletion,
            FailureKind::InputOverflow,
            FailureKind::Transient,
            FailureKind::InputOverflow,
            FailureKind::InputOverflow,
            FailureKind::InvalidCompletion,
        ];
        let mut now = 0_u64;
        for kind in kinds {
            now = match current.phase {
                RunnerPhase::Backoff { not_before_ms, .. } => now.max(not_before_ms),
                _ => now.saturating_add(1),
            };
            current = restart(&current).claim(now).unwrap();
            current.observation = Some(AttemptObservation {
                number: current.attempts,
                started_ms: now,
                finished_ms: None,
                estimated_input_tokens: current.input_ceiling().unwrap_or(100_000),
                output_cap: current.target_tokens,
                input_tokens: None,
                output_tokens: None,
                completion: None,
                failure: None,
                diagnostic: None,
            });
            current = current.attempt_failed(kind, now, None).unwrap();
        }
        assert_eq!(
            current.phase,
            RunnerPhase::Failed {
                kind: FailureKind::InvalidCompletion
            }
        );
        assert_eq!(current.attempts, 7);
        assert_eq!(current.overflow_rejections, 4);
        assert_eq!(current.retries, 1);
        assert!(restart(&current).claim(100_000).is_err());
    }

    #[test]
    fn confirmed_overflow_shrinks_finitely_across_restart_without_advancing_coverage() {
        let mut current = state();
        let mut input = 10_000;
        for (index, ceiling) in [8_500, 5_950, 2_975, 1_041].into_iter().enumerate() {
            current = restart(&current).claim(index as u64).unwrap();
            current.observation = Some(AttemptObservation {
                number: current.attempts,
                started_ms: index as u64,
                finished_ms: None,
                estimated_input_tokens: input,
                output_cap: current.target_tokens,
                input_tokens: None,
                output_tokens: None,
                completion: None,
                failure: None,
                diagnostic: None,
            });
            current = restart(&current)
                .attempt_failed(FailureKind::InputOverflow, index as u64, None)
                .unwrap();
            assert_eq!(current.input_ceiling(), Some(ceiling));
            assert!(ceiling < input);
            assert_eq!(current.cursor, SourceCursor::default());
            assert_eq!(current.previous_checkpoint, None);
            assert_eq!(current.retries, 0);
            assert_eq!(current.deadline_ms, 900_000);
            input = ceiling;
        }
        let mut final_call = restart(&current).claim(5).unwrap();
        final_call.observation = Some(AttemptObservation {
            number: final_call.attempts,
            started_ms: 5,
            finished_ms: None,
            estimated_input_tokens: input,
            output_cap: final_call.target_tokens,
            input_tokens: None,
            output_tokens: None,
            completion: None,
            failure: None,
            diagnostic: None,
        });
        let failed = final_call
            .attempt_failed(FailureKind::InputOverflow, 6, None)
            .unwrap();
        assert_eq!(failed.attempts, 5);
        assert_eq!(
            failed.phase,
            RunnerPhase::Failed {
                kind: FailureKind::InputOverflow
            }
        );
        assert_eq!(restart(&failed).action(7), RunnerAction::Terminal);
        assert!(failed.claim(7).is_err());
        assert!(!failed.can_resume_invalid_completion());
        assert!(!failed.can_resume_deadline());
    }

    #[test]
    fn overflow_ceiling_survives_admitted_resume_and_resets_only_on_accepted_progress() {
        let cursor = SourceCursor {
            unit: 1,
            ..Default::default()
        };
        let ready = state()
            .claim(0)
            .unwrap()
            .candidate(1, "saved".into(), cursor, false, 1)
            .unwrap()
            .candidate_checked(false)
            .unwrap();
        let mut attempt = ready.claim(2).unwrap();
        attempt.observation = Some(AttemptObservation {
            number: attempt.attempts,
            started_ms: 2,
            finished_ms: None,
            estimated_input_tokens: 1000,
            output_cap: attempt.target_tokens,
            input_tokens: None,
            output_tokens: None,
            completion: None,
            failure: None,
            diagnostic: None,
        });
        let smaller = attempt
            .attempt_failed(FailureKind::InputOverflow, 3, None)
            .unwrap();
        let expired = restart(&smaller).terminate(FailureKind::Deadline).unwrap();
        let resumed = expired.resume_deadline(1_800_000, false).unwrap();
        assert_eq!(resumed.input_ceiling(), Some(850));
        assert_eq!(resumed.overflow_rejections, 1);
        assert_eq!(resumed.cursor, cursor);
        let stopped = resumed.terminate(FailureKind::Cancelled).unwrap();
        assert!(stopped.claim(4).is_err());
        let next = resumed.claim(4).unwrap();
        let accepted = next
            .candidate(
                next.attempts,
                "smaller".into(),
                SourceCursor {
                    unit: 2,
                    ..Default::default()
                },
                false,
                5,
            )
            .unwrap();
        assert_eq!(accepted.input_ceiling(), None);
        assert_eq!(accepted.overflow_rejections, 0);
        assert_eq!(accepted.cursor.unit, 2);
        // An unclassified/permanent refusal never grants a smaller request.
        let refused = attempt
            .attempt_failed(FailureKind::Permanent, 3, None)
            .unwrap();
        assert_eq!(refused.input_ceiling(), None);
        assert_eq!(refused.action(4), RunnerAction::Terminal);
    }

    #[test]
    fn legacy_runner_json_and_overflow_without_size_fail_closed() {
        let mut legacy = serde_json::to_value(state()).unwrap();
        legacy
            .as_object_mut()
            .unwrap()
            .remove("overflow_rejections");
        legacy
            .as_object_mut()
            .unwrap()
            .remove("overflow_input_ceiling");
        let restored: RunnerState = serde_json::from_value(legacy).unwrap();
        assert_eq!(restored.input_ceiling(), None);
        let mut corrupt = restored.clone();
        corrupt.overflow_rejections = u8::MAX;
        assert!(corrupt.claim(0).is_err());
        corrupt.overflow_rejections = 1;
        assert!(corrupt.claim(0).is_err()); // rejected count cannot exceed claims
        let failed = restored
            .claim(0)
            .unwrap()
            .attempt_failed(FailureKind::InputOverflow, 1, None)
            .unwrap();
        assert_eq!(failed.action(2), RunnerAction::Terminal);
    }

    #[test]
    fn background_resume_before_first_candidate_keeps_the_call_limit_and_stop_fence() {
        let mut current = state();
        for call in 1..=3 {
            current = current.claim(current.deadline_ms - 1).unwrap();
            let stopped = current.terminate(FailureKind::Cancelled).unwrap();
            assert!(
                stopped
                    .resume_background_deadline(current.deadline_ms + 1)
                    .is_none()
            );
            let expired = restart(&current.terminate(FailureKind::Deadline).unwrap());
            assert!(!expired.can_resume_deadline());
            assert!(
                expired
                    .resume_background_deadline(expired.deadline_ms)
                    .is_none()
            );
            let resumed = expired.resume_background_deadline(expired.deadline_ms + 900_000);
            if call == 3 {
                assert!(resumed.is_none());
            } else {
                current = resumed.unwrap();
                assert_eq!(current.attempts, call);
                assert_eq!(u64::from(current.portion_attempts), call);
                assert_eq!(current.cursor, SourceCursor::default());
            }
        }
    }

    #[test]
    fn cli_retry_after_outlives_the_quantum_without_renewing_the_runner_budget() {
        let mut attempt = state().claim(899_000).unwrap();
        attempt.observation = Some(AttemptObservation {
            number: 1,
            started_ms: 899_000,
            finished_ms: None,
            estimated_input_tokens: 10,
            output_cap: 10,
            input_tokens: None,
            output_tokens: None,
            completion: None,
            failure: None,
            diagnostic: None,
        });
        let waiting = restart(
            &attempt
                .background_transport_failure(899_500, 60_000)
                .unwrap(),
        );
        assert_eq!(waiting.action(899_501), RunnerAction::WaitUntil(959_500));
        assert_eq!(waiting.action(900_000), RunnerAction::Expired);
        let expired = waiting.terminate(FailureKind::Deadline).unwrap();
        let resumed = restart(&expired)
            .resume_background_deadline(1_800_000)
            .unwrap();
        assert_eq!(resumed.retries, 1);
        assert!(resumed.claim(959_499).is_err());
        let next = resumed
            .claim(959_500)
            .unwrap()
            .background_transport_failure(960_000, 300_000)
            .unwrap();
        assert_eq!(next.retries, 2);
        assert_eq!(
            restart(&next).action(960_001),
            RunnerAction::WaitUntil(1_260_000)
        );
        let failed = next
            .claim(1_260_000)
            .unwrap()
            .background_transport_failure(1_260_001, 300_000)
            .unwrap();
        assert_eq!(
            failed.phase,
            RunnerPhase::Failed {
                kind: FailureKind::Transient
            }
        );
        assert!(failed.resume_background_deadline(2_700_000).is_none());
    }

    #[test]
    fn incompatible_text_rejects_partial_and_boundary_resumes() {
        let mut initial = state().terminate(FailureKind::Deadline).unwrap();
        assert!(initial.resume_background_deadline(1_800_000).is_some());
        initial.source_text_projection_version = 0;
        assert!(initial.resume_background_deadline(1_800_000).is_none());
        for character in [0, 123] {
            let mut progress = state();
            progress.cursor = SourceCursor {
                unit: 1,
                source: 0,
                character,
            };
            progress.previous_checkpoint = Some("unpublished".into());
            let mut expired = progress.terminate(FailureKind::Deadline).unwrap();
            assert!(expired.can_resume_deadline());
            expired.source_text_projection_version =
                MODEL_HISTORY_SOURCE_TEXT_PROJECTION_VERSION - 1;
            assert!(restart(&expired).resume_deadline(1_800_000, false).is_err());
        }
    }

    #[test]
    fn deadline_resume_keeps_final_candidate_and_rejects_nonrecoverable_failures() {
        let candidate = state()
            .claim(1)
            .unwrap()
            .candidate(
                1,
                "saved".into(),
                SourceCursor {
                    unit: 1,
                    ..Default::default()
                },
                true,
                2,
            )
            .unwrap();
        let failed = candidate.terminate(FailureKind::Deadline).unwrap();
        let resumed = restart(&failed).resume_deadline(1_800_000, false).unwrap();
        assert_eq!(resumed.phase, candidate.phase);
        assert_eq!(resumed.cursor, candidate.cursor);
        assert_eq!(resumed.attempts, candidate.attempts);
        assert!(failed.resume_deadline(failed.deadline_ms, false).is_err());
        assert!(
            !state()
                .terminate(FailureKind::Deadline)
                .unwrap()
                .can_resume_deadline()
        );
        for kind in [
            FailureKind::Cancelled,
            FailureKind::Permanent,
            FailureKind::Transient,
        ] {
            assert!(!candidate.terminate(kind).unwrap().can_resume_deadline());
        }
        let mut legacy = serde_json::to_value(&failed).unwrap();
        legacy.as_object_mut().unwrap().remove("resume_phase");
        let legacy: RunnerState = serde_json::from_value(legacy).unwrap();
        assert_eq!(
            legacy.resume_deadline(1_800_000, true).unwrap().phase,
            candidate.phase
        );
    }

    #[test]
    fn invalid_completion_resume_preserves_progress_and_purpose_across_serialization() {
        for correction in [false, true] {
            let saved = state()
                .claim(1)
                .unwrap()
                .candidate(
                    1,
                    "saved".into(),
                    SourceCursor {
                        unit: 0,
                        source: 1,
                        character: 123,
                    },
                    correction,
                    2,
                )
                .unwrap();
            let ready = saved.candidate_checked(false).unwrap();
            let mut attempt = ready.claim(3).unwrap();
            attempt.retries = 2; // Resume must not replenish transient retries.
            let attempt = fail_and_retry(attempt, FailureKind::InvalidCompletion, 4);
            let attempt = fail_and_retry(attempt, FailureKind::InvalidCompletion, 2_005);
            let mut failed = attempt
                .attempt_failed(FailureKind::InvalidCompletion, 10_006, None)
                .unwrap();
            failed.retry_feedback = Some(SummaryRetryFeedback::EmptySection);
            let failed = restart(&failed);
            assert_eq!(failed.portion_attempts, 3);
            assert_eq!(failed.action(10_007), RunnerAction::Terminal);
            assert!(failed.claim(10_007).is_err());
            let resumed = restart(&failed).resume_invalid_completion(900_100).unwrap();
            assert_eq!(resumed.portion_attempts, 0);
            assert_eq!(resumed.phase, ready.phase);
            assert_eq!(
                resumed.retry_feedback,
                Some(SummaryRetryFeedback::EmptySection)
            );
            assert_eq!(resumed.cursor, saved.cursor);
            assert_eq!(resumed.previous_checkpoint, saved.previous_checkpoint);
            assert_eq!(
                (
                    resumed.attempts,
                    resumed.retries,
                    resumed.corrections,
                    resumed.target_tokens
                ),
                (
                    failed.attempts,
                    failed.retries,
                    failed.corrections,
                    failed.target_tokens
                )
            );
            let next_attempt = resumed.claim(10_007).unwrap();
            assert_eq!(next_attempt.attempts, failed.attempts + 1);
            assert_eq!(next_attempt.portion_attempts, 1);
            assert_eq!(next_attempt.retry_feedback, resumed.retry_feedback);
            assert!(matches!(
                next_attempt
                    .attempt_failed(FailureKind::Transient, 10_008, None)
                    .unwrap()
                    .phase,
                RunnerPhase::Failed {
                    kind: FailureKind::Transient
                }
            ));
            let second = fail_and_retry(next_attempt, FailureKind::InvalidCompletion, 10_008);
            let third = fail_and_retry(second, FailureKind::InvalidCompletion, 12_009);
            let exhausted = restart(&third)
                .attempt_failed(FailureKind::InvalidCompletion, 20_010, None)
                .unwrap();
            assert_eq!(exhausted.portion_attempts, 3);
            assert_eq!(exhausted.action(20_011), RunnerAction::Terminal);
            assert!(exhausted.claim(20_011).is_err());
            // Old JSON did not preserve purpose. Only the pre-correction case is provable.
            let mut json = serde_json::to_value(&failed).unwrap();
            json.as_object_mut().unwrap().remove("resume_phase");
            json.as_object_mut().unwrap().remove("portion_attempts");
            json.as_object_mut().unwrap().remove("retry_feedback");
            let legacy: RunnerState = serde_json::from_value(json).unwrap();
            assert_eq!(legacy.retry_feedback, None);
            assert_eq!(legacy.can_resume_invalid_completion(), !correction);
            if !correction {
                assert_eq!(
                    legacy
                        .resume_invalid_completion(900_100)
                        .unwrap()
                        .portion_attempts,
                    0
                );
            }
            for kind in [
                FailureKind::Cancelled,
                FailureKind::Permanent,
                FailureKind::Transient,
                FailureKind::InsufficientEffect,
                FailureKind::Deadline,
            ] {
                let failed = attempt.attempt_failed(kind, 10_006, None).unwrap();
                assert!(!failed.can_resume_invalid_completion());
            }
        }
        assert!(
            !state()
                .claim(1)
                .unwrap()
                .attempt_failed(FailureKind::InvalidCompletion, 2, None)
                .unwrap()
                .can_resume_invalid_completion()
        );
    }

    #[test]
    fn interrupted_pair_retries_from_the_first_uncommitted_source() {
        let mut initial = state();
        initial.reduction = Some(Reduction::default());
        let mut issued = initial.claim(1).unwrap();
        issued.reduction.as_mut().unwrap().concurrent_cursor = Some(SourceCursor {
            unit: 7,
            ..Default::default()
        });
        let recovered = restart(&issued);
        assert!(matches!(
            recovered.action(2),
            RunnerAction::RecoverInterruptedAttempt
        ));
        let retry = recovered
            .attempt_failed(FailureKind::Transient, 2, None)
            .unwrap();
        assert_eq!(retry.cursor, initial.cursor);
        assert_eq!(retry.reduction, initial.reduction);
        assert_eq!(retry.previous_checkpoint, initial.previous_checkpoint);
        assert_eq!(retry.retries, 1);
        let accepted = recovered
            .candidate(
                1,
                "first".into(),
                SourceCursor {
                    unit: 7,
                    ..Default::default()
                },
                false,
                3,
            )
            .unwrap();
        assert_eq!(restart(&accepted).cursor.unit, 7);
        assert!(accepted.reduction.unwrap().concurrent_cursor.is_none());
    }

    #[test]
    fn legacy_runner_json_defaults_missing_diagnostics() {
        let state = state();
        let mut json = serde_json::to_value(&state).unwrap();
        json.as_object_mut().unwrap().remove("diagnostic");
        let restored: RunnerState = serde_json::from_value(json).unwrap();
        assert_eq!(restored, state);
    }

    fn state() -> RunnerState {
        RunnerState::new(
            900_000,
            &ModelBudget::new(Some(128_000), None, None),
            10_000,
            None,
        )
        .unwrap()
    }
    fn restart(s: &RunnerState) -> RunnerState {
        serde_json::from_str(&serde_json::to_string(s).unwrap()).unwrap()
    }
    fn fail_and_retry(state: RunnerState, kind: FailureKind, now: u64) -> RunnerState {
        let failed = restart(&state).attempt_failed(kind, now, None).unwrap();
        let RunnerPhase::Backoff { not_before_ms, .. } = failed.phase else {
            panic!("expected retry, got {:?}", failed.phase);
        };
        restart(&failed).claim(not_before_ms).unwrap()
    }

    #[test]
    fn invalid_completions_preserve_progress_and_third_can_succeed() {
        let cursor = SourceCursor {
            unit: 1,
            ..Default::default()
        };
        let saved = state()
            .claim(0)
            .unwrap()
            .candidate(1, "accepted".into(), cursor, false, 1)
            .unwrap()
            .candidate_checked(false)
            .unwrap();
        let first = saved.claim(2).unwrap();
        let second = fail_and_retry(first, FailureKind::InvalidCompletion, 3);
        let third = fail_and_retry(second, FailureKind::InvalidCompletion, 2_004);
        assert_eq!(third.portion_attempts, 3);
        assert_eq!(third.previous_checkpoint.as_deref(), Some("accepted"));
        assert_eq!(third.cursor, cursor);
        assert_eq!(third.retries, 0);
        assert_eq!(third.deadline_ms, saved.deadline_ms);
        let accepted = third
            .candidate(
                third.attempts,
                "next".into(),
                SourceCursor {
                    unit: 2,
                    ..Default::default()
                },
                false,
                10_005,
            )
            .unwrap();
        let next = restart(&accepted)
            .candidate_checked(false)
            .unwrap()
            .claim(10_006)
            .unwrap();
        assert_eq!(next.portion_attempts, 1);
        let next = fail_and_retry(next, FailureKind::InvalidCompletion, 10_007);
        let next = fail_and_retry(next, FailureKind::InvalidCompletion, 12_008);
        assert_eq!(next.portion_attempts, 3);
        assert_eq!(next.previous_checkpoint.as_deref(), Some("next"));
    }

    #[test]
    fn every_mixture_of_retryable_failures_stops_after_three_claims() {
        for mask in 0..8 {
            let mut current = state().claim(0).unwrap();
            for attempt in 0..3 {
                let kind = if mask & (1 << attempt) == 0 {
                    FailureKind::InvalidCompletion
                } else {
                    FailureKind::Transient
                };
                let now = match current.phase {
                    RunnerPhase::Attempt { deadline_ms, .. } => deadline_ms - 1,
                    _ => unreachable!(),
                };
                // Keep all attempts within the end-to-end deadline.
                let now = now.min(20_000 * (attempt + 1));
                let failed = restart(&current)
                    .attempt_failed(kind.clone(), now, None)
                    .unwrap();
                assert_eq!(failed.attempts, attempt + 1);
                assert_eq!(failed.portion_attempts as u64, attempt + 1);
                assert_eq!(failed.cursor, SourceCursor::default());
                assert_eq!(failed.previous_checkpoint, None);
                if attempt == 2 {
                    assert_eq!(failed.phase, RunnerPhase::Failed { kind });
                    assert_eq!(restart(&failed).action(now + 1), RunnerAction::Terminal);
                    assert!(failed.claim(now + 1).is_err());
                } else {
                    let RunnerPhase::Backoff { not_before_ms, .. } = failed.phase else {
                        panic!("retry not admitted");
                    };
                    current = restart(&failed).claim(not_before_ms).unwrap();
                }
            }
        }
    }

    #[test]
    fn transient_limit_remains_operation_wide_after_a_valid_checkpoint() {
        let second = fail_and_retry(state().claim(0).unwrap(), FailureKind::Transient, 1);
        let third = fail_and_retry(second, FailureKind::Transient, 2_002);
        let next = third
            .candidate(
                3,
                "accepted".into(),
                SourceCursor {
                    unit: 1,
                    ..Default::default()
                },
                false,
                10_003,
            )
            .unwrap()
            .candidate_checked(false)
            .unwrap()
            .claim(10_004)
            .unwrap();
        assert_eq!(next.portion_attempts, 1);
        assert_eq!(next.retries, 2);
        assert_eq!(
            next.attempt_failed(FailureKind::Transient, 10_005, None)
                .unwrap()
                .phase,
            RunnerPhase::Failed {
                kind: FailureKind::Transient
            }
        );
        assert!(matches!(
            next.attempt_failed(FailureKind::InvalidCompletion, 10_005, None)
                .unwrap()
                .phase,
            RunnerPhase::Backoff { .. }
        ));
    }

    #[test]
    fn invalid_retry_wait_obeys_deadline_and_stop_and_cannot_reclaim_spent_budget() {
        let first = state().claim(899_000).unwrap();
        let expired = first
            .attempt_failed(FailureKind::InvalidCompletion, 899_001, None)
            .unwrap();
        assert_eq!(
            expired.phase,
            RunnerPhase::Failed {
                kind: FailureKind::Deadline
            }
        );
        let waiting = state()
            .claim(0)
            .unwrap()
            .attempt_failed(FailureKind::InvalidCompletion, 1, None)
            .unwrap();
        assert_eq!(waiting.action(waiting.deadline_ms), RunnerAction::Expired);
        let stopped = restart(&waiting).terminate(FailureKind::Cancelled).unwrap();
        assert_eq!(stopped.action(2_001), RunnerAction::Terminal);
        assert!(stopped.claim(2_001).is_err());
        let mut exhausted = state();
        exhausted.portion_attempts = 3;
        assert!(restart(&exhausted).claim(0).is_err());
    }

    #[test]
    fn invalid_completion_retries_do_not_allow_a_second_correction() {
        let final_candidate = state()
            .claim(0)
            .unwrap()
            .candidate(
                1,
                "final".into(),
                SourceCursor {
                    unit: 1,
                    ..Default::default()
                },
                true,
                1,
            )
            .unwrap();
        let correction = final_candidate.candidate_checked(false).unwrap();
        let cap = correction.target_tokens;
        assert_eq!(correction.corrections, 1);
        let second = fail_and_retry(
            correction.claim(2).unwrap(),
            FailureKind::InvalidCompletion,
            3,
        );
        let third = fail_and_retry(second, FailureKind::InvalidCompletion, 2_004);
        assert_eq!(third.target_tokens, cap);
        assert_eq!(third.corrections, 1);
        let corrected = third
            .candidate(
                third.attempts,
                "corrected".into(),
                third.cursor,
                true,
                10_005,
            )
            .unwrap();
        assert_eq!(
            corrected.candidate_checked(false).unwrap().phase,
            RunnerPhase::Failed {
                kind: FailureKind::InsufficientEffect
            }
        );
    }

    #[test]
    fn deadline_resume_renews_exhausted_portion_and_correction_budgets() {
        for purpose in [AttemptPurpose::Portion, AttemptPurpose::Correction] {
            let progress = state()
                .claim(0)
                .unwrap()
                .candidate(
                    1,
                    "accepted".into(),
                    SourceCursor {
                        unit: 1,
                        ..Default::default()
                    },
                    purpose == AttemptPurpose::Correction,
                    1,
                )
                .unwrap()
                .candidate_checked(false)
                .unwrap();
            let second = fail_and_retry(progress.claim(2).unwrap(), FailureKind::Transient, 3);
            let third = fail_and_retry(second, FailureKind::InvalidCompletion, 2_004);
            assert_eq!(third.portion_attempts, 3);
            assert_eq!(restart(&third), third);
            // A process restart within the same execution cannot claim a fourth call.
            let exhausted = restart(&third)
                .attempt_failed(FailureKind::Transient, 10_005, None)
                .unwrap();
            assert_eq!(exhausted.action(10_006), RunnerAction::Terminal);
            assert!(exhausted.claim(10_006).is_err());
            let invalid = third
                .attempt_failed(FailureKind::InvalidCompletion, 10_005, None)
                .unwrap();
            assert!(!invalid.can_resume_deadline());

            let expired = restart(&third).terminate(FailureKind::Deadline).unwrap();
            assert_eq!(expired.portion_attempts, 3);
            assert!(expired.can_resume_deadline());
            let resumed = restart(&expired).resume_deadline(1_800_000, false).unwrap();
            assert_eq!(resumed.portion_attempts, 0);
            assert_eq!(resumed.phase, RunnerPhase::Ready { purpose });
            assert_eq!(resumed.attempts, third.attempts);
            assert_eq!(resumed.retries, third.retries);
            assert_eq!(resumed.corrections, third.corrections);
            assert_eq!(resumed.target_tokens, third.target_tokens);
            assert_eq!(resumed.cursor, third.cursor);
            assert_eq!(resumed.previous_checkpoint, third.previous_checkpoint);
            assert_eq!(
                resumed.source_text_projection_version,
                third.source_text_projection_version
            );
            let attempt = restart(&resumed).claim(900_001).unwrap();
            assert_eq!(attempt.attempts, third.attempts + 1);
            assert_eq!(attempt.portion_attempts, 1);
            let second = fail_and_retry(attempt.clone(), FailureKind::InvalidCompletion, 900_002);
            let third_again = fail_and_retry(second, FailureKind::InvalidCompletion, 902_003);
            assert_eq!(third_again.portion_attempts, 3);
            let exhausted_again = third_again
                .attempt_failed(FailureKind::InvalidCompletion, 910_004, None)
                .unwrap();
            assert_eq!(exhausted_again.action(910_005), RunnerAction::Terminal);
            assert!(exhausted_again.claim(910_005).is_err());
            let cursor = if purpose == AttemptPurpose::Correction {
                third.cursor
            } else {
                SourceCursor {
                    unit: 2,
                    ..Default::default()
                }
            };
            let candidate = attempt
                .candidate(attempt.attempts, "resumed".into(), cursor, true, 900_002)
                .unwrap();
            assert!(matches!(
                candidate.candidate_checked(true).unwrap().phase,
                RunnerPhase::Commit { .. }
            ));
            if purpose == AttemptPurpose::Correction {
                assert_eq!(
                    candidate.candidate_checked(false).unwrap().phase,
                    RunnerPhase::Failed {
                        kind: FailureKind::InsufficientEffect
                    }
                );
            }
        }
    }

    #[test]
    fn deadline_resume_keeps_legacy_backoff_and_operation_wide_limits() {
        let legacy = state()
            .claim(0)
            .unwrap()
            .candidate(
                1,
                "accepted".into(),
                SourceCursor {
                    unit: 1,
                    ..Default::default()
                },
                false,
                1,
            )
            .unwrap()
            .candidate_checked(false)
            .unwrap()
            .claim(2)
            .unwrap()
            .attempt_failed(FailureKind::Transient, 3, Some(700_000))
            .unwrap();
        let mut json =
            serde_json::to_value(legacy.terminate(FailureKind::Deadline).unwrap()).unwrap();
        json.as_object_mut().unwrap().remove("portion_attempts");
        let expired: RunnerState = serde_json::from_value(json).unwrap();
        let resumed = expired.resume_deadline(1_800_000, false).unwrap();
        assert_eq!(resumed.phase, legacy.phase);
        assert_eq!(resumed.action(300_001), RunnerAction::WaitUntil(700_003));
        assert!(resumed.claim(700_002).is_err());
        let attempt = restart(&resumed).claim(700_003).unwrap();
        assert_eq!(attempt.retries, 1);
        // Missing legacy counters still use their conservative transient accounting.
        assert_eq!(attempt.portion_attempts, 2);
    }

    #[test]
    fn legacy_json_without_portion_counter_is_readable_and_interrupted_call_is_counted() {
        for original in [state(), state().claim(0).unwrap()] {
            let mut json = serde_json::to_value(&original).unwrap();
            json.as_object_mut().unwrap().remove("portion_attempts");
            let restored: RunnerState = serde_json::from_value(json).unwrap();
            assert_eq!(restored.portion_attempts, 0);
            if matches!(restored.phase, RunnerPhase::Attempt { .. }) {
                let next = fail_and_retry(restored, FailureKind::Transient, 1);
                assert_eq!(next.portion_attempts, 2);
            } else {
                assert_eq!(restored.claim(0).unwrap().portion_attempts, 1);
            }
        }
    }

    #[test]
    fn legacy_inflight_and_backoff_records_do_not_gain_calls_on_upgrade() {
        let second = fail_and_retry(state().claim(0).unwrap(), FailureKind::Transient, 1);
        let waiting = second
            .attempt_failed(FailureKind::Transient, 2_002, None)
            .unwrap();
        let RunnerPhase::Backoff { not_before_ms, .. } = waiting.phase else {
            unreachable!()
        };
        for original in [waiting.clone(), waiting.claim(not_before_ms).unwrap()] {
            let mut json = serde_json::to_value(&original).unwrap();
            json.as_object_mut().unwrap().remove("portion_attempts");
            let restored: RunnerState = serde_json::from_value(json).unwrap();
            let third = if matches!(restored.phase, RunnerPhase::Backoff { .. }) {
                restored.claim(not_before_ms).unwrap()
            } else {
                restored
            };
            let failed = third
                .attempt_failed(FailureKind::InvalidCompletion, not_before_ms + 1, None)
                .unwrap();
            assert_eq!(failed.portion_attempts, 3);
            assert_eq!(
                failed.phase,
                RunnerPhase::Failed {
                    kind: FailureKind::InvalidCompletion
                }
            );
        }
    }

    #[test]
    fn retries_and_retry_after_survive_restart_and_do_not_reset_deadline() {
        let first = state().claim(0).unwrap();
        assert_eq!(first.action(1), RunnerAction::RecoverInterruptedAttempt);
        let waiting = restart(&first)
            .attempt_failed(FailureKind::Transient, 10, Some(4_000))
            .unwrap();
        assert_eq!(waiting.action(20), RunnerAction::WaitUntil(4_010));
        assert!(waiting.claim(4_009).is_err());
        let second = restart(&waiting).claim(4_010).unwrap();
        let waiting = second
            .attempt_failed(FailureKind::Transient, 4_020, None)
            .unwrap();
        assert_eq!(waiting.action(4_021), RunnerAction::WaitUntil(12_020));
        let third = restart(&waiting).claim(12_020).unwrap();
        assert_eq!(third.attempts, 3);
        assert_eq!(third.retries, 2);
        assert_eq!(third.deadline_ms, 900_000);
        assert!(matches!(
            third
                .attempt_failed(FailureKind::Transient, 12_030, None)
                .unwrap()
                .phase,
            RunnerPhase::Failed { .. }
        ));
        assert_eq!(third.action(900_000), RunnerAction::Expired);
    }
    #[test]
    fn persisted_candidate_reuses_summary_and_one_correction_keeps_coverage() {
        let attempt = state().claim(0).unwrap();
        let cursor = SourceCursor {
            unit: 0,
            source: 0,
            character: 100,
        };
        let intermediate = attempt
            .candidate(1, "part-1".into(), cursor, false, 100)
            .unwrap();
        assert!(matches!(
            restart(&intermediate).action(101),
            RunnerAction::ValidateCandidate { .. }
        ));
        let next = intermediate
            .candidate_checked(false)
            .unwrap()
            .claim(102)
            .unwrap();
        assert_eq!(next.previous_checkpoint.as_deref(), Some("part-1"));
        let cursor = SourceCursor {
            unit: 1,
            source: 0,
            character: 0,
        };
        let last = next
            .candidate(2, "part-2".into(), cursor, true, 200)
            .unwrap();
        let correction = last.candidate_checked(false).unwrap();
        assert_eq!(correction.target_tokens, 5_000);
        let attempt = restart(&correction).claim(201).unwrap();
        let corrected = attempt
            .candidate(3, "corrected".into(), cursor, true, 300)
            .unwrap();
        assert!(matches!(
            corrected.candidate_checked(false).unwrap().phase,
            RunnerPhase::Failed {
                kind: FailureKind::InsufficientEffect
            }
        ));
        let ready = corrected.candidate_checked(true).unwrap();
        assert_eq!(
            restart(&ready).action(301),
            RunnerAction::Commit("corrected".into())
        );
        assert_eq!(
            ready.applied("corrected").unwrap().action(302),
            RunnerAction::Terminal
        );
    }
    #[test]
    fn stop_late_results_zero_progress_and_permanent_failure_never_publish() {
        let attempt = state().claim(0).unwrap();
        assert!(
            attempt
                .candidate(
                    1,
                    "late".into(),
                    SourceCursor {
                        unit: 1,
                        ..Default::default()
                    },
                    true,
                    300_000
                )
                .is_err()
        );
        assert!(
            attempt
                .candidate(1, "stuck".into(), SourceCursor::default(), true, 1)
                .is_err()
        );
        let stopped = attempt.terminate(FailureKind::Cancelled).unwrap();
        assert!(
            stopped
                .candidate(
                    1,
                    "late".into(),
                    SourceCursor {
                        unit: 1,
                        ..Default::default()
                    },
                    true,
                    1
                )
                .is_err()
        );
        assert_eq!(stopped.action(2), RunnerAction::Terminal);
        assert!(matches!(
            attempt
                .attempt_failed(FailureKind::Permanent, 1, None)
                .unwrap()
                .phase,
            RunnerPhase::Failed {
                kind: FailureKind::Permanent
            }
        ));
        let late = state().claim(899_000).unwrap();
        assert!(matches!(
            late.phase,
            RunnerPhase::Attempt {
                deadline_ms: 900_000,
                ..
            }
        ));
        assert!(matches!(
            late.attempt_failed(FailureKind::Transient, 899_001, Some(5000))
                .unwrap()
                .phase,
            RunnerPhase::Failed {
                kind: FailureKind::Deadline
            }
        ));
    }
}
