use gpui_kit::{App, Entity};
use pioneer_client::navigation::TaskThreadLineage;
use pioneer_desktop_thread::{ThreadReadingPosition, ThreadView};
use std::collections::HashMap;

/// Keeps main-window reading positions while task parents are unmounted.
#[derive(Default)]
pub(crate) struct MainThreadPositions {
    positions: HashMap<String, ThreadReadingPosition>,
}

impl MainThreadPositions {
    pub(crate) fn reconcile(
        &mut self,
        target: Option<&str>,
        lineage: &[TaskThreadLineage],
        mounted: Option<&(String, Entity<ThreadView>)>,
        cx: &App,
    ) {
        let Some(target) = target else {
            self.clear();
            return;
        };
        let is_parent = |id: &str| lineage.iter().any(|entry| entry.parent_thread_id() == id);
        // A return can happen while the pane is hidden. Keep the target until mount.
        self.positions
            .retain(|id, _| id.as_str() == target || is_parent(id));
        if let Some((id, thread)) = mounted
            && id.as_str() != target
            && is_parent(id)
        {
            self.positions
                .insert(id.clone(), thread.read(cx).reading_position(cx));
        }
    }

    pub(crate) fn take(&mut self, thread_id: &str) -> Option<ThreadReadingPosition> {
        self.positions.remove(thread_id)
    }

    pub(crate) fn clear(&mut self) {
        self.positions.clear();
    }

    #[cfg(test)]
    pub(crate) fn saved_threads(&self) -> std::collections::BTreeSet<&str> {
        self.positions.keys().map(String::as_str).collect()
    }
}
