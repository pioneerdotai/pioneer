//! REPACK CONCURRENTLY can make a table look empty to older fixed snapshots.
//! Register transactions before handing them to callers. Registration and
//! publishing the target share a short critical section with no SQL awaits.
use sea_orm::{ConnectionTrait, DatabaseTransaction, DbErr};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Default)]
pub(crate) struct Snapshots {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    active: usize,
    lock_sql: Option<Arc<str>>,
}

pub(crate) struct Snapshot(Arc<Snapshots>);

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.0.state().active -= 1;
    }
}

impl Snapshots {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) async fn register(
        self: &Arc<Self>,
        tx: &DatabaseTransaction,
    ) -> Result<Snapshot, DbErr> {
        let sql = {
            let mut state = self.state();
            state.active += 1;
            state.lock_sql.clone()
        };
        let lease = Snapshot(self.clone());
        if let Some(sql) = sql {
            // SeaORM has no table-lock API. LOCK precedes even an unrelated
            // SELECT. It takes no snapshot and conflicts with the final swap.
            crate::query_scope::observe_control(tx.execute_unprepared(&sql), "repack_lock").await?;
        }
        Ok(lease)
    }

    // Called only under the session advisory locks, with a catalog-quoted name.
    pub(super) fn try_start(&self, qualified_name: &str) -> bool {
        let mut state = self.state();
        if state.active != 0 {
            return false;
        }
        state.lock_sql =
            Some(format!("LOCK TABLE ONLY {qualified_name} IN ACCESS SHARE MODE").into());
        true
    }

    pub(super) fn protecting(&self) -> bool {
        self.state().lock_sql.is_some()
    }

    pub(super) fn finish(&self) {
        self.state().lock_sql = None;
    }
}
