//! One agent's SQLite journal: sessions, commands, steps, messages and events. One process owns
//! the file, enforced by an OS lock, and the file records its agent.
use agent_ti_core::{FileRef, ImageRef, Message};
use fs2::FileExt;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{AnyPool, Executor, any::AnyPoolOptions};
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    path::Path,
};

mod sessions;
pub use sessions::{
    ArchiveHold, ArchivedHeader, Copied, Ended, GRACE_MS, LEASE_MS, Notice, Notices, OutboxMessage,
    OutboxRow, Pruned, SessionUsage, Settled, ShipperLock, Summary, TaskMessage, TaskRow,
    UnattendedBudget, title_of,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserScope {
    pub tenant_id: String,
    pub agent_id: String,
    pub user_id: String,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Session {
    pub session_id: String,
    pub config_version: String,
    pub profile: String,
    pub name: String,
    pub status: String,
    pub origin: Value,
    pub version: i64,
    pub metadata: Value,
    pub created_at: i64,
    pub last_active_at: i64,
    pub busy: bool,
    /// Commands parked after `restartLimit` restarts without progress.
    pub parked: i64,
    /// For a child session: the session whose tool call runs it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    /// Nothing has been sent to it yet: the contract's `empty: true`, left out once anything has been.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub empty: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DurableEvent {
    pub sequence: i64,
    pub payload: Value,
}
#[derive(Clone, Debug)]
pub struct SessionState {
    pub session: Session,
    pub high_water: i64,
    pub busy: bool,
}
#[derive(Clone, Debug)]
pub struct Admission {
    pub command_id: String,
    /// What a client calls the submission: the command's admission order, a number that grows, as in agent-pi.
    pub ordinal: i64,
    pub turn_id: String,
    pub duplicate: bool,
    /// A plugin's reply, if this input was answered without the model.
    pub reply: Option<Reply>,
    /// The reply was written at once (the session was idle); otherwise it waits its turn.
    pub placed: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reply {
    pub text: String,
    pub source: String,
}
/// What an earlier input with the same request key became.
#[derive(Clone, Debug)]
pub struct Prior {
    pub fingerprint: String,
    pub admission: Admission,
}
#[derive(Clone, Debug)]
pub struct Work {
    pub scope: UserScope,
    pub session_id: String,
    pub command_id: String,
    /// The submission ID clients know the command by (`Admission::ordinal`).
    pub ordinal: i64,
    pub turn_id: String,
    pub input: String,
    pub profile: String,
    pub traceparent: Option<String>,
    pub attempt: i64,
    pub reply: Option<Reply>,
    /// Cancelled before a restart; finish it without running.
    pub cancel_requested: bool,
    /// A child session's spec, for a command of one.
    pub child: Option<Value>,
}
/// A command the scheduler may claim: the oldest of its session, which has nothing running.
#[derive(Clone, Debug)]
pub struct Candidate {
    pub tenant_id: String,
    pub user_id: String,
    pub command_id: String,
    pub ordinal: i64,
    /// A child session's command, which a parent's run waits for, so it is outside run limits.
    pub child: bool,
    /// A background task's child: within process capacity and `maxBackgroundRunsPerUser` instead.
    pub task: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    NotFound,
    Conflict,
    QuotaExceeded,
    Unavailable,
    Invalid,
    /// The file belongs to another agent.
    WrongAgent(String),
    /// The run's command isn't running under this attempt any more: another replica took it
    /// over (or it ended). The run must stop without writing.
    Fenced,
}
#[derive(Clone, Debug)]
pub struct TranscriptEntry {
    pub sequence: i64,
    pub message: Message,
    pub turn_id: String,
    pub request_id: String,
    pub status: String,
    /// When it was written, in Unix milliseconds; none for messages from before times were kept.
    pub created_at: Option<i64>,
    /// On a command's first message: what its model calls and acknowledgement spent, input and output.
    pub turn_spent: Option<(u64, u64)>,
}
#[derive(Clone, Debug)]
pub struct TranscriptPage {
    pub entries: Vec<TranscriptEntry>,
    pub has_more: bool,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SessionTools {
    pub offered: Vec<String>,
    pub dynamic: Vec<String>,
    pub skills: BTreeMap<String, Vec<String>>,
}
#[derive(Clone, Debug)]
pub struct ActivationPolicy {
    pub pinned: Vec<String>,
    pub max_active: usize,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ActivationResult {
    pub added: Vec<String>,
    pub evicted: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredGrant {
    pub grant_id: String,
    pub parent: Option<String>,
}
pub type StoreResult<T> = Result<T, StoreError>;
#[derive(Clone)]
pub struct CreateSession {
    pub scope: UserScope,
    pub session_id: String,
    pub request_key: String,
    pub profile: String,
    pub config_version: String,
    pub origin: Value,
    pub metadata: Value,
    /// Set for a child session, which isn't listed and doesn't count toward session limits.
    pub child: Option<Child>,
}
#[derive(Clone, Debug)]
pub struct Child {
    pub parent: String,
    pub spec: Value,
}
/// Bytes all writes in flight may hold: room for a prompt's images (4 of 5 MB, as base64).
const WRITE_BYTES: usize = 64 * 1024 * 1024;
#[derive(Clone)]
pub struct Submit {
    pub scope: UserScope,
    pub session_id: String,
    pub request_key: String,
    /// Of the input as the caller sent it, before any rewrite.
    pub fingerprint: String,
    /// The input to store: the caller's, or a plugin's rewrite.
    pub input: String,
    pub turn_id: String,
    pub traceparent: Option<String>,
    pub reply: Option<Reply>,
    pub when_busy: Option<String>,
    /// The prompt's images, stored with its command in the same transaction.
    pub images: Vec<NewImage>,
    /// The prompt's files, already in the conversation's workspace, stored with its command.
    pub files: Vec<agent_ti_core::FileRef>,
}
/// An image as a prompt gives it: its media type and base64 bytes.
#[derive(Clone, Debug)]
pub struct NewImage {
    pub mime_type: String,
    pub data: String,
}
/// The source of the `record` a failed run leaves: the model never sees it, and the transcript
/// shows it as that turn's answer, an assistant message with only an `error`.
pub const FAILURE_SOURCE: &str = "run";
#[derive(Clone)]
pub struct Completion {
    pub status: String,
    pub messages: Vec<Message>,
    /// Why a failed run failed, in words for the person: the `error` event's `message`.
    pub error: Option<String>,
    /// The failure's kind for clients that branch on it: the `error` event's `code`. Without it,
    /// the code is the error text.
    pub code: Option<String>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// The final model message's ID, which its live deltas carried.
    pub message_id: Option<String>,
    /// Text already streamed when the run was cancelled; it ends the message but isn't stored.
    pub partial: Option<String>,
}
#[derive(Clone)]
pub struct Operation {
    pub id: String,
    pub kind: String,
    pub input: Value,
    pub unsafe_effect: bool,
    /// Committed with the prepared record, the first time only.
    pub event: Option<Value>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Prepared {
    /// Make the call.
    Run,
    /// The call's recorded result; don't call again.
    Recorded(Value),
    /// An unsafe call was prepared before a crash and has no result; don't repeat it.
    Interrupted,
}
/// The store's admission limits.
#[derive(Clone, Debug)]
pub struct StoreLimits {
    pub max_sessions_per_tenant: u64,
    pub max_sessions_per_user: u64,
    pub max_queued_per_tenant: u64,
    pub max_queued_per_session: u64,
    pub max_input_bytes: usize,
    /// Restarts in a row without a new step before a command is parked.
    pub restart_limit: u32,
}

pub fn digest(value: &impl Serialize) -> String {
    let bytes = serde_json::to_vec(value).expect("JSON value");
    format!(
        "sha256:{}",
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}

/// Called after each commit with the events it wrote, in order, by session.
pub type CommitListener = Box<dyn Fn(Vec<(String, DurableEvent)>) + Send + Sync>;
/// Connections for reads, beside the one writer. Backups and streams resuming use them too.
const READ_CONNECTIONS: u32 = 4;
/// Which database a store is on. SQL is shared; this gives the few statements that differ.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Sqlite,
    Postgres,
}
/// How a write transaction starts. Both make one agent's write transactions run one at a time,
/// which the store's quotas, keys and numbering rely on: SQLite takes its write lock at once, and
/// Postgres takes the schema's transaction-scoped advisory lock, held until commit or rollback,
/// across every replica.
fn begin_statement(dialect: Dialect, schema: &str) -> String {
    match dialect {
        Dialect::Sqlite => "BEGIN IMMEDIATE".into(),
        Dialect::Postgres => {
            format!("BEGIN; SELECT pg_advisory_xact_lock(7410, hashtext('{schema}'))")
        }
    }
}
/// Connections to Postgres for one agent's store, shared by reads and writes.
const POSTGRES_CONNECTIONS: u32 = 8;
/// The Postgres schema of an agent's store.
pub fn schema_name(agent: &str) -> String {
    let safe: String = agent
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("ti_{safe}")
}
/// Records which agent the store belongs to, and refuses a store that belongs to another.
async fn claim_agent(pool: &AnyPool, agent: &str) -> StoreResult<()> {
    sqlx::query("INSERT INTO store_meta VALUES('agent',$1) ON CONFLICT DO NOTHING")
        .bind(agent)
        .execute(pool)
        .await
        .map_err(|_| StoreError::Unavailable)?;
    let owner: String = sqlx::query_scalar("SELECT value FROM store_meta WHERE key='agent'")
        .fetch_one(pool)
        .await
        .map_err(|_| StoreError::Unavailable)?;
    if owner != agent {
        return Err(StoreError::WrongAgent(owner));
    }
    Ok(())
}
/// A SQLite URL for `path`, which sqlx percent-decodes.
fn sqlite_url(path: &Path, mode: &str) -> String {
    let mut encoded = String::new();
    for c in path.to_string_lossy().chars() {
        match c {
            '%' | '?' | '#' | ' ' => encoded.push_str(&format!("%{:02X}", c as u32)),
            _ => encoded.push(c),
        }
    }
    format!("sqlite://{encoded}?mode={mode}")
}
pub struct AgentStore {
    pool: AnyPool,
    readers: AnyPool,
    dialect: Dialect,
    begin: String,
    /// Postgres: the database, for the notice listener, and the schema, which is the channel.
    url: Option<String>,
    channel: String,
    /// This process as a replica: its name, and its incarnation (`register`).
    replica: std::sync::OnceLock<(String, String)>,
    listener: std::sync::OnceLock<CommitListener>,
    agent: String,
    limits: StoreLimits,
    writes: tokio::sync::Semaphore,
    write_bytes: tokio::sync::Semaphore,
    // SQLite: the OS lock lasts for the store lifetime, including outstanding SQL operations.
    // Postgres needs none: leases decide who runs a session's work.
    _lock: Option<File>,
}
impl AgentStore {
    /// Opens (creating if missing) `path` as the store of `agent`.
    pub async fn open(path: &Path, agent: &str, limits: StoreLimits) -> StoreResult<Self> {
        let path = if path.exists() {
            path.canonicalize().map_err(|_| StoreError::Unavailable)?
        } else {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            parent
                .canonicalize()
                .map_err(|_| StoreError::Unavailable)?
                .join(path.file_name().ok_or(StoreError::Unavailable)?)
        };
        let mut lock_path = path.as_os_str().to_owned();
        lock_path.push(".owner.lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(lock_path)
            .map_err(|_| StoreError::Unavailable)?;
        lock.try_lock_exclusive()
            .map_err(|_| StoreError::Conflict)?;
        sqlx::any::install_default_drivers();
        let pool = AnyPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    conn.execute("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;")
                        .await
                        .map(|_| ())
                })
            })
            .connect(&sqlite_url(&path, "rwc"))
            .await
            .map_err(|_| StoreError::Unavailable)?;
        sqlx::migrate!("./migrations/sqlite")
            .run(&pool)
            .await
            .map_err(|_| StoreError::Unavailable)?;
        if let Err(e) = claim_agent(&pool, agent).await {
            pool.close().await;
            return Err(e);
        }
        // Readers don't wait for the writer under WAL, or for each other.
        let readers = AnyPoolOptions::new()
            .max_connections(READ_CONNECTIONS)
            .after_connect(|conn, _| {
                Box::pin(async move { conn.execute("PRAGMA busy_timeout=5000;").await.map(|_| ()) })
            })
            .connect(&sqlite_url(&path, "ro"))
            .await
            .map_err(|_| StoreError::Unavailable)?;
        Ok(Self {
            pool,
            readers,
            dialect: Dialect::Sqlite,
            begin: begin_statement(Dialect::Sqlite, ""),
            url: None,
            channel: String::new(),
            replica: std::sync::OnceLock::new(),
            listener: std::sync::OnceLock::new(),
            agent: agent.into(),
            limits,
            _lock: Some(lock),
            writes: tokio::sync::Semaphore::new(64),
            write_bytes: tokio::sync::Semaphore::new(WRITE_BYTES),
        })
    }
    /// Opens (creating if missing) the schema `ti_<agent>` in the Postgres database at `url` as the
    /// store of `agent`. Every replica of the pool opens the same schema.
    pub async fn open_postgres(url: &str, agent: &str, limits: StoreLimits) -> StoreResult<Self> {
        Self::open_postgres_in(url, &schema_name(agent), agent, limits).await
    }
    async fn open_postgres_in(
        url: &str,
        schema: &str,
        agent: &str,
        limits: StoreLimits,
    ) -> StoreResult<Self> {
        sqlx::any::install_default_drivers();
        {
            let mut conn = <sqlx::AnyConnection as sqlx::Connection>::connect(url)
                .await
                .map_err(|_| StoreError::Unavailable)?;
            conn.execute(format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\"").as_str())
                .await
                .map_err(|_| StoreError::Unavailable)?;
        }
        let search_path = format!("SET search_path TO \"{schema}\"");
        let pool = AnyPoolOptions::new()
            .max_connections(POSTGRES_CONNECTIONS)
            .after_connect(move |conn, _| {
                let search_path = search_path.clone();
                Box::pin(async move { conn.execute(search_path.as_str()).await.map(|_| ()) })
            })
            .connect(url)
            .await
            .map_err(|_| StoreError::Unavailable)?;
        sqlx::migrate!("./migrations/postgres")
            .run(&pool)
            .await
            .map_err(|_| StoreError::Unavailable)?;
        claim_agent(&pool, agent).await?;
        Ok(Self {
            readers: pool.clone(),
            pool,
            dialect: Dialect::Postgres,
            begin: begin_statement(Dialect::Postgres, schema),
            url: Some(url.into()),
            channel: schema.into(),
            replica: std::sync::OnceLock::new(),
            listener: std::sync::OnceLock::new(),
            agent: agent.into(),
            limits,
            _lock: None,
            writes: tokio::sync::Semaphore::new(64),
            write_bytes: tokio::sync::Semaphore::new(WRITE_BYTES),
        })
    }
    pub fn dialect(&self) -> Dialect {
        self.dialect
    }
    /// Events are published only after their transaction commits, through this listener.
    pub fn on_commit(&self, listener: CommitListener) {
        let _ = self.listener.set(listener);
    }
    pub(crate) fn publish(&self, events: Vec<(String, DurableEvent)>) {
        if let (false, Some(listener)) = (events.is_empty(), self.listener.get()) {
            listener(events);
        }
    }
    pub fn agent(&self) -> &str {
        &self.agent
    }
    /// The replica's instance ID: the configured one, or one kept in the store when unset, as agent-pi does.
    pub async fn instance_id(&self, configured: Option<&str>) -> StoreResult<String> {
        if let Some(id) = configured {
            return Ok(id.into());
        }
        let generated: String = uuid::Uuid::new_v4().simple().to_string()[..8].into();
        sqlx::query("INSERT INTO store_meta VALUES('instance',$1) ON CONFLICT DO NOTHING")
            .bind(&generated)
            .execute(&self.pool)
            .await
            .map_err(|_| StoreError::Unavailable)?;
        sqlx::query_scalar("SELECT value FROM store_meta WHERE key='instance'")
            .fetch_one(&self.pool)
            .await
            .map_err(|_| StoreError::Unavailable)
    }
    pub async fn close(self) {
        self.readers.close().await;
        self.pool.close().await;
    }
}

/// For tests: the Postgres store's database and fresh schemas in it.
#[doc(hidden)]
pub mod testing {
    use super::*;
    /// `TEST_DATABASE_URL`, or none, in which case Postgres tests skip. Under CI a missing URL
    /// fails instead, so the tests can't silently stop running there.
    pub fn postgres_url() -> Option<String> {
        match std::env::var("TEST_DATABASE_URL") {
            Ok(url) if !url.is_empty() => Some(url),
            _ if std::env::var_os("CI").is_some() => {
                panic!("TEST_DATABASE_URL is required under CI: the Postgres store's tests need it")
            }
            _ => None,
        }
    }
    /// Which backend `open` uses: Postgres when `TEST_STORE=postgres`, which needs
    /// `TEST_DATABASE_URL`; SQLite otherwise.
    pub fn backend() -> Dialect {
        match std::env::var("TEST_STORE").as_deref() {
            Ok("postgres") => Dialect::Postgres,
            _ => Dialect::Sqlite,
        }
    }
    /// Opens the store a test means by `path`: that SQLite file, or on Postgres a schema of its
    /// own named from the path, so reopening the path reopens the same store.
    pub async fn open(path: &Path, agent: &str, limits: StoreLimits) -> StoreResult<AgentStore> {
        match backend() {
            Dialect::Sqlite => AgentStore::open(path, agent, limits).await,
            Dialect::Postgres => {
                let url = postgres_url().expect("TEST_STORE=postgres needs TEST_DATABASE_URL");
                let key = digest(&format!("{}\u{0}{agent}", path.display()));
                let schema = format!("ti_test_{}", &key[7..23]);
                AgentStore::open_postgres_in(&url, &schema, agent, limits).await
            }
        }
    }
    /// An agent name no other test uses, so its schema starts empty.
    pub fn fresh_agent() -> String {
        format!("test{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
    }
    /// Drops an agent's schema once a test is done with it.
    pub async fn drop_schema(url: &str, agent: &str) {
        sqlx::any::install_default_drivers();
        if let Ok(mut conn) = <sqlx::AnyConnection as sqlx::Connection>::connect(url).await {
            let _ = conn
                .execute(
                    format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", schema_name(agent)).as_str(),
                )
                .await;
        }
    }
    impl AgentStore {
        /// Makes this replica's heartbeat `ms` older, as if it had stopped renewing.
        pub async fn age_lease(&self, ms: i64) {
            sqlx::query("UPDATE replicas SET heartbeat_at=heartbeat_at-$1")
                .bind(ms)
                .execute(&self.pool)
                .await
                .unwrap();
        }
        /// Each table's columns, sorted, from the database's own catalog.
        pub async fn columns(&self) -> BTreeMap<String, Vec<String>> {
            let sql = match self.dialect {
                Dialect::Sqlite => {
                    "SELECT m.name, p.name FROM sqlite_master m, pragma_table_info(m.name) p WHERE m.type='table' AND m.name NOT LIKE 'sqlite_%' AND m.name<>'_sqlx_migrations'"
                }
                Dialect::Postgres => {
                    "SELECT table_name::text, column_name::text FROM information_schema.columns WHERE table_schema=current_schema() AND table_name<>'_sqlx_migrations'"
                }
            };
            let rows: Vec<(String, String)> =
                sqlx::query_as(sql).fetch_all(&self.readers).await.unwrap();
            let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (table, column) in rows {
                out.entry(table).or_default().push(column);
            }
            for columns in out.values_mut() {
                columns.sort();
            }
            out
        }
    }
}
