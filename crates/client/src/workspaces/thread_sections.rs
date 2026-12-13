use pioneer_protocol::{ThreadSectionEntry, ThreadSectionsPatch};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[cfg_attr(any(feature = "schema", test), derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThreadSections {
    pub need_attention: Vec<String>,
    pub working: Vec<String>,
    pub recent: Vec<String>,
    pub rows: BTreeMap<String, ThreadSectionEntry>,
}

pub(super) fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

pub(super) struct ThreadSectionState {
    window_seconds: i64,
    snapshot_pending: bool,
    rows: BTreeMap<String, ThreadSectionEntry>,
}

impl ThreadSectionState {
    pub(super) fn new(window_hours: u16) -> Self {
        Self {
            window_seconds: i64::from(window_hours) * 3600,
            snapshot_pending: true,
            rows: BTreeMap::new(),
        }
    }

    pub(super) fn apply(&mut self, patch: &ThreadSectionsPatch, now: i64) {
        self.snapshot_pending &= !patch.snapshot_end;
        for row in &patch.upserts {
            if row.unread_count > 0 || row.has_running_tasks || self.is_recent(row, now) {
                self.rows.insert(row.thread.id.clone(), row.clone());
            } else {
                self.rows.remove(&row.thread.id);
            }
        }
        for change in &patch.recent_activity {
            if let Some(row) = self.rows.get_mut(&change.thread.id) {
                row.last_activity_at = row.last_activity_at.max(Some(change.last_activity_at));
                if change.thread.updated_at >= row.thread.updated_at {
                    row.thread = change.thread.clone();
                }
            } else if change.last_activity_at > now.saturating_sub(self.window_seconds) {
                // After bootstrap an absent row has no unread or Working state.
                // During bootstrap a later full row supplies those values.
                self.rows.insert(
                    change.thread.id.clone(),
                    ThreadSectionEntry {
                        thread: change.thread.clone(),
                        last_activity_at: Some(change.last_activity_at),
                        unread_count: 0,
                        has_running_tasks: false,
                    },
                );
            }
        }
        for title in &patch.titles {
            if let Some(row) = self.rows.get_mut(&title.thread_id)
                && title.updated_at >= row.thread.updated_at
            {
                row.thread.name.clone_from(&title.name);
                row.thread.updated_at = title.updated_at;
            }
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        !self.snapshot_pending
    }

    pub(super) fn remove(&mut self, thread: &str) -> bool {
        self.rows.remove(thread).is_some()
    }

    pub(super) fn contains(&self, thread: &str) -> bool {
        self.rows.contains_key(thread)
    }

    pub(super) fn expire(&mut self, now: i64) {
        let cutoff = now.saturating_sub(self.window_seconds);
        self.rows.retain(|_, row| {
            row.unread_count > 0
                || row.has_running_tasks
                || row.last_activity_at.is_some_and(|at| at > cutoff)
        });
    }

    fn is_recent(&self, row: &ThreadSectionEntry, now: i64) -> bool {
        row.last_activity_at
            .is_some_and(|at| at > now.saturating_sub(self.window_seconds))
    }

    pub(super) fn deadline(&self, now: i64) -> Option<i64> {
        if self.snapshot_pending {
            return None;
        }
        self.rows
            .values()
            .filter_map(|row| {
                row.last_activity_at
                    .map(|at| at.saturating_add(self.window_seconds))
            })
            .filter(|&deadline| deadline > now)
            .min()
    }

    pub(super) fn project(&self, now: i64) -> ThreadSections {
        let mut projection = ThreadSections::default();
        if self.snapshot_pending {
            return projection;
        }
        let mut rows = self
            .rows
            .values()
            .filter(|row| row.thread.origin_kind != pioneer_protocol::ThreadOriginKind::Pioneer)
            .collect::<Vec<_>>();
        rows.sort_unstable_by(|a, b| {
            b.last_activity_at
                .cmp(&a.last_activity_at)
                .then_with(|| a.thread.id.cmp(&b.thread.id))
        });
        for row in rows {
            let needs_attention = row.unread_count > 0;
            let working = row.has_running_tasks;
            let recent = !needs_attention && !working && self.is_recent(row, now);
            let id = &row.thread.id;
            if needs_attention {
                projection.need_attention.push(id.clone());
            }
            if working {
                projection.working.push(id.clone());
            }
            if recent {
                projection.recent.push(id.clone());
            }
            if needs_attention || working || recent {
                projection.rows.insert(id.clone(), row.clone());
            }
        }
        projection
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(id: &str, activity: i64, unread: u64, active: bool) -> ThreadSectionEntry {
        serde_json::from_value(json!({
            "thread": {
                "id": id, "workspace_id": "workspace", "model": "model",
                "model_provider": "provider", "mode": "Chat", "status": "Idle",
                "preview": "", "created_at": 1, "updated_at": 100000, "turns": []
            },
            "unread_count": unread, "has_running_tasks": active, "last_activity_at": activity
        }))
        .unwrap()
    }

    #[test]
    fn recent_excludes_need_attention_and_working_and_expires_on_activity_time() {
        let mut state = ThreadSectionState::new(1);
        state.apply(
            &ThreadSectionsPatch {
                recent_activity: Vec::new(),
                titles: Vec::new(),
                window_hours: Some(1),
                snapshot_end: true,
                upserts: vec![
                    row("b", 20, 1, true),
                    row("c", 30, 0, false),
                    row("a", 20, 2, false),
                ],
            },
            100,
        );
        let sections = state.project(100);
        assert_eq!(sections.need_attention, ["a", "b"]);
        assert_eq!(sections.working, ["b"]);
        assert_eq!(sections.recent, ["c"]);
        assert_eq!(state.deadline(100), Some(3620));

        state.expire(3620);
        let sections = state.project(3620);
        assert_eq!(sections.recent, ["c"]);
        assert_eq!(sections.need_attention, ["a", "b"]);
        assert_eq!(state.deadline(3620), Some(3630));

        state.expire(3630);
        state.apply(
            &ThreadSectionsPatch {
                recent_activity: Vec::new(),
                titles: Vec::new(),
                window_hours: None,
                snapshot_end: false,
                upserts: vec![row("b", 20, 0, false)],
            },
            3630,
        );
        let sections = state.project(3630);
        assert_eq!(sections.need_attention, ["a"]);
        assert!(sections.working.is_empty());
        assert!(sections.recent.is_empty());
        assert!(!sections.rows.contains_key("b"));
        assert!(!sections.rows.contains_key("c"));
        assert_eq!(state.deadline(3630), None);
    }

    #[test]
    fn resumed_activity_appears_in_recent_after_leaving_both_other_sections() {
        let mut state = ThreadSectionState::new(1);
        state.apply(
            &ThreadSectionsPatch {
                recent_activity: Vec::new(),
                titles: Vec::new(),
                window_hours: Some(1),
                snapshot_end: true,
                upserts: vec![row("retained", 10, 2, true), row("expired", 20, 0, false)],
            },
            100,
        );
        state.expire(3620);
        assert!(state.project(3620).recent.is_empty());
        state.apply(
            &ThreadSectionsPatch {
                recent_activity: [("retained", 3630), ("expired", 3629)]
                    .into_iter()
                    .map(|(id, at)| pioneer_protocol::ThreadSectionRecentPatch {
                        thread: row(id, at, 0, false).thread,
                        last_activity_at: at,
                    })
                    .collect(),
                titles: Vec::new(),
                window_hours: None,
                snapshot_end: false,
                upserts: Vec::new(),
            },
            3630,
        );
        let sections = state.project(3630);
        assert_eq!(sections.recent, ["expired"]);
        assert_eq!(sections.need_attention, ["retained"]);
        assert_eq!(sections.working, ["retained"]);
        assert_eq!(sections.rows["retained"].unread_count, 2);
        assert_eq!(state.deadline(3630), Some(7229));

        let mut patch = ThreadSectionsPatch {
            recent_activity: Vec::new(),
            titles: Vec::new(),
            window_hours: None,
            snapshot_end: false,
            upserts: vec![row("retained", 3630, 0, true)],
        };
        state.apply(&patch, 3631);
        let sections = state.project(3631);
        assert!(sections.need_attention.is_empty());
        assert_eq!(sections.working, ["retained"]);
        assert_eq!(sections.recent, ["expired"]);

        patch.upserts[0].has_running_tasks = false;
        state.apply(&patch, 3632);
        let sections = state.project(3632);
        assert!(sections.need_attention.is_empty());
        assert!(sections.working.is_empty());
        assert_eq!(sections.recent, ["retained", "expired"]);
    }

    #[test]
    fn title_only_patch_preserves_membership_order_and_deadline() {
        let mut state = ThreadSectionState::new(1);
        state.apply(
            &ThreadSectionsPatch {
                recent_activity: Vec::new(),
                titles: Vec::new(),
                window_hours: Some(1),
                snapshot_end: true,
                upserts: vec![row("a", 20, 1, true), row("b", 30, 0, false)],
            },
            100,
        );
        let before = state.project(100);
        let deadline = state.deadline(100);
        state.apply(
            &ThreadSectionsPatch {
                recent_activity: Vec::new(),
                window_hours: None,
                snapshot_end: false,
                upserts: Vec::new(),
                titles: ["a", "unseen"]
                    .into_iter()
                    .map(|thread_id| pioneer_protocol::ThreadSectionTitlePatch {
                        thread_id: thread_id.into(),
                        name: Some("Renamed".into()),
                        updated_at: 100001,
                    })
                    .collect(),
            },
            100,
        );
        let after = state.project(100);
        assert_eq!(after.rows["a"].thread.name.as_deref(), Some("Renamed"));
        assert!(!after.rows.contains_key("unseen"));
        assert_eq!(after.need_attention, before.need_attention);
        assert_eq!(after.working, before.working);
        assert_eq!(after.recent, before.recent);
        assert_eq!(state.deadline(100), deadline);
    }
}
