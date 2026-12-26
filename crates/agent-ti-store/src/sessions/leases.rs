//! Replicas sharing one store. Each registers under its configured name and keeps a heartbeat;
//! the command it claims records it as the runner. A run whose runner's heartbeat is older than
//! [`LEASE_MS`] goes back to the queue, as after a restart, and the next claim's `attempt` makes
//! the stale runner's writes fail ([`AgentStore::current`]'s check), so it can't overwrite the new
//! holder's work. Times come from the database's clock on Postgres, so replicas' clocks don't
//! matter. On SQLite, one process, only the runner and admitter are recorded.
use super::*;

/// How long a replica's heartbeat keeps its runs its own.
pub const LEASE_MS: i64 = 15_000;
/// How long a command waits for the replica that admitted it before another may claim it, so a
/// run normally happens where its client streams from.
pub const GRACE_MS: i64 = 3_000;

impl AgentStore {
    fn db_now(&self) -> &'static str {
        match self.dialect {
            Dialect::Sqlite => "CAST((julianday('now')-2440587.5)*86400000 AS INTEGER)",
            Dialect::Postgres => "now_ms()",
        }
    }
    /// This process's replica name, once registered.
    pub(crate) fn replica_name(&self) -> Option<String> {
        self.replica.get().map(|(name, _)| name.clone())
    }
    /// Registers this process as replica `name`, as a new incarnation. A restarted process takes
    /// its name over at once; an old one still alive finds it taken at its next heartbeat and
    /// stops, and the attempt check fences whatever it was running.
    pub async fn register(&self, name: &str) -> StoreResult<()> {
        let incarnation = uuid::Uuid::new_v4().simple().to_string();
        sqlx::query(&format!(
            "INSERT INTO replicas(instance,incarnation,heartbeat_at) VALUES($1,$2,{}) \
             ON CONFLICT(instance) DO UPDATE SET incarnation=excluded.incarnation,heartbeat_at=excluded.heartbeat_at",
            self.db_now()
        ))
        .bind(name)
        .bind(&incarnation)
        .execute(&self.pool)
        .await
        .map_err(db)?;
        let _ = self.replica.set((name.into(), incarnation));
        Ok(())
    }
    /// Renews this replica's lease on every run it has. `false` when another process has taken
    /// the name over since, so this one must stop its runs.
    pub async fn heartbeat(&self) -> StoreResult<bool> {
        let Some((name, incarnation)) = self.replica.get() else {
            return Ok(false);
        };
        let n = sqlx::query(&format!(
            "UPDATE replicas SET heartbeat_at={} WHERE instance=$1 AND incarnation=$2",
            self.db_now()
        ))
        .bind(name)
        .bind(incarnation)
        .execute(&self.pool)
        .await
        .map_err(db)?;
        Ok(n.rows_affected() == 1)
    }
    /// Gives up the name on a clean shutdown, so a successor can start at once.
    pub async fn deregister(&self) {
        if let Some((name, incarnation)) = self.replica.get() {
            let _ = sqlx::query("DELETE FROM replicas WHERE instance=$1 AND incarnation=$2")
                .bind(name)
                .bind(incarnation)
                .execute(&self.pool)
                .await;
        }
    }
    /// Puts back on the queue the runs of replicas whose lease lapsed, each counting one restart
    /// without progress. The next claim continues them as after a restart.
    pub async fn requeue_expired(&self) -> StoreResult<u64> {
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let n = sqlx::query(&format!(
            // Nobody waits for it now, so the admitter's grace doesn't apply.
            "UPDATE commands SET status='queued',stalls=stalls+1,admitted_by=NULL WHERE status='running' \
             AND (runner IS NULL OR runner NOT IN (SELECT instance FROM replicas WHERE heartbeat_at>{}-$1))",
            self.db_now()
        ))
        .bind(LEASE_MS)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(n)
    }
    /// Puts back on the queue this replica's own runs: after a restart, or after it stopped them
    /// because its lease may have lapsed. One another replica already claimed again isn't its own.
    pub async fn requeue_mine(&self) -> StoreResult<u64> {
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let n = sqlx::query(
            "UPDATE commands SET status='queued',stalls=stalls+1 WHERE status='running' AND (runner=$1 OR runner IS NULL)",
        )
        .bind(self.replica_name())
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(n)
    }
    /// Puts back on the queue the commands this process holds but isn't running, `live` being the
    /// ones it is: a claim or an ending whose commit failed, or whose answer was lost. Does
    /// nothing once another process has taken the name over.
    pub async fn requeue_orphans(&self, live: &[String]) -> StoreResult<u64> {
        let Some((name, incarnation)) = self.replica.get() else {
            return Ok(0);
        };
        let live = encode(&live)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let n = sqlx::query(
            "UPDATE commands SET status='queued',stalls=stalls+1 WHERE status='running' AND runner=$1 \
             AND EXISTS(SELECT 1 FROM replicas WHERE instance=$1 AND incarnation=$2) \
             AND command_id NOT IN (SELECT value FROM json_each($3))",
        )
        .bind(name)
        .bind(incarnation)
        .bind(live)
        .execute(&mut *tx)
        .await
        .map_err(db)?
        .rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(n)
    }
}
