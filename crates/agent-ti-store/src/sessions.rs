//! Domain operations on one agent's store. Every user operation takes the tenant, agent and user
//! scope; another user's session is not found.
use super::*;
use serde_json::json;
use sqlx::{Any, AnyConnection, Connection, Row, Transaction};
use std::collections::{BTreeMap, HashSet};
use tokio::sync::SemaphorePermit;

mod archive;
mod copy;
mod leases;
pub use copy::Copied;
mod maintenance;
mod notices;
pub use archive::{ArchiveHold, ArchivedHeader, OutboxMessage, OutboxRow};
pub use leases::{GRACE_MS, LEASE_MS};
pub use maintenance::Pruned;
pub use notices::{Notice, Notices, ShipperLock};

type Committed = Vec<(String, DurableEvent)>;
mod tasks;
pub use tasks::{Ended, SessionUsage, Settled, TaskMessage, TaskRow, UnattendedBudget};
const PENDING: &str = "('queued','running','parked')";
fn db(e: sqlx::Error) -> StoreError {
    // The database answered, and refused this data: a check that failed, or a value Postgres can't
    // hold (SQLSTATE class 22). That's this write's fault, not the store's.
    if let sqlx::Error::Database(refused) = &e
        && (refused.is_check_violation()
            || refused
                .code()
                .is_some_and(|c| c.len() == 5 && c.starts_with("22")))
    {
        return StoreError::Invalid;
    }
    StoreError::Unavailable
}
/// The most history one model request may carry, compacted or not.
const MAX_HISTORY_BYTES: usize = 4 * 1024 * 1024;
const SUMMARY_PREFIX: &str = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
const SUMMARY_SUFFIX: &str = "\n</summary>";
/// A compaction: the summary of every message before `head`.
#[derive(Clone, Debug)]
pub struct Summary {
    pub head: i64,
    pub text: String,
}
impl Summary {
    /// The user message a model request starts with, as pi-durable words it.
    pub fn message(&self) -> String {
        format!("{SUMMARY_PREFIX}{}{SUMMARY_SUFFIX}", self.text)
    }
}
fn encode(v: &impl serde::Serialize) -> StoreResult<String> {
    serde_json::to_string(v)
        .map(without_nul)
        .map_err(|_| StoreError::Invalid)
}
/// JSON text without its NUL characters. Postgres can't hold one in text or `jsonb`, so a PDF's
/// text or a tool's output with one would fail the write, and a failed write stops the agent. Only
/// the escape is dropped: a backslash that is itself escaped before `u0000` is ordinary text.
fn without_nul(json: String) -> String {
    const NUL: &str = "\\u0000";
    if !json.contains(NUL) {
        return json;
    }
    let mut out = String::with_capacity(json.len());
    let mut rest = json.as_str();
    while let Some(at) = rest.find('\\') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        if let Some(after) = rest.strip_prefix(NUL) {
            rest = after;
        } else {
            // An escape is a backslash and one ASCII character, which `\\uXXXX`'s digits follow.
            out.push_str(&rest[..2]);
            rest = &rest[2..];
        }
    }
    out.push_str(rest);
    out
}
fn decode<T: serde::de::DeserializeOwned>(text: &str) -> StoreResult<T> {
    serde_json::from_str(text).map_err(|_| StoreError::Invalid)
}
fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}
fn session(row: &sqlx::any::AnyRow) -> StoreResult<Session> {
    Ok(Session {
        session_id: row.get("session_id"),
        config_version: row.get("config_version"),
        profile: row.get("profile"),
        name: row.get("name"),
        status: row.get("status"),
        origin: decode(row.get("origin"))?,
        version: row.get("version"),
        metadata: decode(row.get("metadata"))?,
        created_at: row.get("created_at"),
        last_active_at: row.get("last_active_at"),
        busy: row.get::<i64, _>("busy") != 0,
        parked: row.get("parked"),
        parent: row.get("parent"),
        empty: row.get::<i64, _>("empty") != 0,
    })
}
/// The longest title an agent gives a session from its first message, as Workbench's own.
const TITLE_CHARS: usize = 60;
/// The title a session takes from its first message: the first non-blank line, trimmed, cut to
/// `TITLE_CHARS` with "…". `None` for a message with no text, such as pictures only.
pub fn title_of(input: &str) -> Option<String> {
    let line = input.lines().map(str::trim).find(|line| !line.is_empty())?;
    if line.chars().count() <= TITLE_CHARS {
        return Some(line.to_string());
    }
    Some(line.chars().take(TITLE_CHARS - 1).collect::<String>() + "…")
}
/// Whether metadata lacks a title a person can read.
fn untitled(metadata: &Value) -> bool {
    metadata
        .get("title")
        .and_then(Value::as_str)
        .is_none_or(|title| title.trim().is_empty())
}
const SESSION: &str = "SELECT s.*, \
 CASE WHEN EXISTS(SELECT 1 FROM commands c WHERE c.tenant_id=s.tenant_id AND c.agent_id=s.agent_id AND c.session_id=s.session_id AND c.status IN ('queued','running','parked')) THEN 1 ELSE 0 END AS busy, \
 (SELECT COUNT(*) FROM commands c WHERE c.tenant_id=s.tenant_id AND c.agent_id=s.agent_id AND c.session_id=s.session_id AND c.status='parked') AS parked, \
 CASE WHEN EXISTS(SELECT 1 FROM commands c WHERE c.tenant_id=s.tenant_id AND c.agent_id=s.agent_id AND c.session_id=s.session_id) \
   OR EXISTS(SELECT 1 FROM messages m WHERE m.tenant_id=s.tenant_id AND m.agent_id=s.agent_id AND m.session_id=s.session_id) THEN 0 ELSE 1 END AS empty \
 FROM sessions s";
async fn owned(
    conn: &mut AnyConnection,
    s: &UserScope,
    id: &str,
) -> StoreResult<sqlx::any::AnyRow> {
    sqlx::query(&format!(
        "{SESSION} WHERE tenant_id=$1 AND agent_id=$2 AND owner_user_id=$3 AND session_id=$4"
    ))
    .bind(&s.tenant_id)
    .bind(&s.agent_id)
    .bind(&s.user_id)
    .bind(id)
    .fetch_optional(conn)
    .await
    .map_err(db)?
    .ok_or(StoreError::NotFound)
}
/// Writes an event and adds it to `out`, which is published once the transaction commits.
async fn event(
    tx: &mut Transaction<'_, Any>,
    out: &mut Committed,
    s: &UserScope,
    id: &str,
    payload: Value,
) -> StoreResult<()> {
    let seq: i64 = sqlx::query_scalar("UPDATE sessions SET next_event=next_event+1, version=version+1, last_active_at=$1 WHERE tenant_id=$2 AND agent_id=$3 AND session_id=$4 RETURNING next_event")
        .bind(now_ms()).bind(&s.tenant_id).bind(&s.agent_id).bind(id).fetch_one(&mut **tx).await.map_err(db)?;
    sqlx::query("INSERT INTO events VALUES($1,$2,$3,$4,$5)")
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(id)
        .bind(seq)
        .bind(encode(&payload)?)
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    out.push((
        id.to_owned(),
        DurableEvent {
            sequence: seq,
            payload,
        },
    ));
    Ok(())
}
async fn message(
    tx: &mut Transaction<'_, Any>,
    s: &UserScope,
    session_id: &str,
    command_id: &str,
    position: i64,
    m: &Message,
) -> StoreResult<()> {
    let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM messages WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4 AND position=$5")
        .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(command_id).bind(position).fetch_one(&mut **tx).await.map_err(db)?;
    if exists != 0 {
        return Ok(());
    }
    let seq: i64 = sqlx::query_scalar("UPDATE sessions SET next_message=next_message+1 WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 RETURNING next_message")
        .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).fetch_one(&mut **tx).await.map_err(db)?;
    // A tool result's pictures go beside the session, as a prompt's do, under a command ID of
    // their own so they're never taken for the prompt's; the message keeps their IDs.
    let with_ids;
    let m = if m.role == "tool" && m.images.iter().any(|i| i.data.is_some()) {
        let mut owned = m.clone();
        for (i, image) in owned.images.iter_mut().enumerate() {
            if let Some(data) = image.data.take() {
                image.id = uuid::Uuid::new_v4().simple().to_string();
                sqlx::query("INSERT INTO session_images(tenant_id,agent_id,session_id,image_id,command_id,position,mime_type,data,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)")
                    .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id)
                    .bind(&image.id).bind(format!("{command_id}/tool/{position}")).bind(i as i64)
                    .bind(&image.mime_type).bind(&data).bind(now_ms())
                    .execute(&mut **tx).await.map_err(db)?;
            }
        }
        with_ids = owned;
        &with_ids
    } else {
        m
    };
    sqlx::query("INSERT INTO messages(tenant_id,agent_id,session_id,sequence,command_id,position,payload,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(session_id)
        .bind(seq)
        .bind(command_id)
        .bind(position)
        .bind(encode(&without_image_data(m))?)
        .bind(now_ms())
        .execute(&mut **tx)
        .await
        .map_err(db)?;
    Ok(())
}
/// The events of an answer from a plugin or a tenant's hook, as for a model answer, with `source` naming it.
async fn reply_events(
    tx: &mut Transaction<'_, Any>,
    out: &mut Committed,
    s: &UserScope,
    session_id: &str,
    command_id: &str,
    turn_id: &str,
    reply: &Reply,
) -> StoreResult<()> {
    event(tx, out, s, session_id, json!({"type":"text.delta","turnId":turn_id,"messageId":command_id,"offset":0,"text":reply.text})).await?;
    event(tx, out, s, session_id,json!({"type":"message.end","turnId":turn_id,"messageId":command_id,"text":reply.text,"stopReason":"stop","source":reply.source,"utf16Length":reply.text.encode_utf16().count()})).await?;
    // The turn ends as any other: clients and t10-automations wait for this.
    event(tx, out, s, session_id, json!({"type":"run.finished","turnId":turn_id,"runId":command_id,"status":"completed","usage":{}})).await
}
fn key(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && !s.chars().any(char::is_control)
}
fn user_message(
    input: &str,
    reply: Option<&Reply>,
    (images, files): (Vec<ImageRef>, Vec<FileRef>),
) -> Message {
    Message {
        source: reply.map(|r| r.source.clone()),
        images,
        files,
        ..Message::text("user", input)
    }
}
/// A message as stored: its images by reference, never their bytes, which a model request carries.
fn without_image_data(m: &Message) -> std::borrow::Cow<'_, Message> {
    if m.images.iter().all(|i| i.data.is_none()) {
        return std::borrow::Cow::Borrowed(m);
    }
    let mut owned = m.clone();
    for image in &mut owned.images {
        image.data = None;
    }
    std::borrow::Cow::Owned(owned)
}
/// A command's images and files, in the order its prompt gave them.
async fn command_attachments(
    tx: &mut Transaction<'_, Any>,
    s: &UserScope,
    session_id: &str,
    command_id: &str,
) -> StoreResult<(Vec<ImageRef>, Vec<FileRef>)> {
    let files: Option<String> = sqlx::query_scalar("SELECT files FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4")
        .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(command_id).fetch_optional(&mut **tx).await.map_err(db)?.flatten();
    let files = match files {
        Some(raw) => decode(&raw)?,
        None => vec![],
    };
    Ok((command_images(tx, s, session_id, command_id).await?, files))
}
/// A command's images, in the order its prompt gave them.
async fn command_images(
    tx: &mut Transaction<'_, Any>,
    s: &UserScope,
    session_id: &str,
    command_id: &str,
) -> StoreResult<Vec<ImageRef>> {
    let rows: Vec<(String, String)> = sqlx::query_as("SELECT image_id,mime_type FROM session_images WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4 ORDER BY position")
        .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(command_id).fetch_all(&mut **tx).await.map_err(db)?;
    Ok(rows
        .into_iter()
        .map(|(id, mime_type)| ImageRef {
            id,
            mime_type,
            data: None,
        })
        .collect())
}

impl AgentStore {
    fn write_guard(&self, bytes: usize) -> StoreResult<(SemaphorePermit<'_>, SemaphorePermit<'_>)> {
        let count = self
            .writes
            .try_acquire()
            .map_err(|_| StoreError::QuotaExceeded)?;
        let size = u32::try_from(bytes.max(1)).map_err(|_| StoreError::QuotaExceeded)?;
        let bytes = self
            .write_bytes
            .try_acquire_many(size)
            .map_err(|_| StoreError::QuotaExceeded)?;
        Ok((count, bytes))
    }
    async fn begin(&self) -> StoreResult<sqlx::pool::PoolConnection<Any>> {
        self.pool.acquire().await.map_err(db)
    }
    /// A connection for reading only. What has committed is there to read.
    async fn read(&self) -> StoreResult<sqlx::pool::PoolConnection<Any>> {
        self.readers.acquire().await.map_err(db)
    }
    pub async fn healthy(&self) -> StoreResult<()> {
        sqlx::query("SELECT 1")
            .execute(&self.readers)
            .await
            .map_err(db)?;
        Ok(())
    }
    pub async fn create(&self, r: CreateSession) -> StoreResult<(Session, bool)> {
        self.create_with(r, None).await
    }
    async fn create_with(
        &self,
        r: CreateSession,
        continued: Option<(&str, &[Message])>,
    ) -> StoreResult<(Session, bool)> {
        if !key(&r.request_key)
            || r.scope.user_id.is_empty()
            || r.scope.user_id.len() > 256
            || encode(&r.origin)?.len() > 1024
            || !r.metadata.is_object()
            || encode(&r.metadata)?.len() > 4096
        {
            return Err(StoreError::Invalid);
        }
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let fingerprint =
            digest(&json!({"profile":r.profile,"origin":r.origin,"metadata":r.metadata}));
        let existing = sqlx::query("SELECT fingerprint,session_id FROM create_keys WHERE tenant_id=$1 AND agent_id=$2 AND owner_user_id=$3 AND request_key=$4")
            .bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.scope.user_id).bind(&r.request_key).fetch_optional(&mut *tx).await.map_err(db)?;
        if let Some(row) = existing {
            if row.get::<String, _>(0) != fingerprint {
                return Err(StoreError::Conflict);
            }
            return Ok((session(&owned(&mut tx, &r.scope, row.get(1)).await?)?, true));
        }
        let tenant: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sessions WHERE tenant_id=$1 AND status='open' AND parent IS NULL",
        )
        .bind(&r.scope.tenant_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let user: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sessions WHERE tenant_id=$1 AND owner_user_id=$2 AND status='open' AND parent IS NULL",
        )
        .bind(&r.scope.tenant_id)
        .bind(&r.scope.user_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        if r.child.is_none()
            && (tenant as u64 >= self.limits.max_sessions_per_tenant
                || user as u64 >= self.limits.max_sessions_per_user)
        {
            return Err(StoreError::QuotaExceeded);
        }
        let now = now_ms();
        let (parent, child) = match &r.child {
            Some(c) => (Some(c.parent.clone()), Some(encode(&c.spec)?)),
            None => (None, None),
        };
        sqlx::query("INSERT INTO sessions(tenant_id,agent_id,session_id,owner_user_id,config_version,profile,origin,metadata,created_at,last_active_at,parent,child) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)")
            .bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id).bind(&r.scope.user_id).bind(&r.config_version).bind(&r.profile)
            .bind(encode(&r.origin)?).bind(encode(&r.metadata)?).bind(now).bind(now).bind(parent).bind(child).execute(&mut *tx).await.map_err(db)?;
        if let Some((from, history)) = continued {
            sqlx::query("UPDATE sessions SET continues_from=$1 WHERE tenant_id=$2 AND agent_id=$3 AND session_id=$4")
                .bind(from).bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id).execute(&mut *tx).await.map_err(db)?;
            for (position, m) in history.iter().enumerate() {
                message(
                    &mut tx,
                    &r.scope,
                    &r.session_id,
                    "continued",
                    position as i64,
                    m,
                )
                .await?;
            }
        }
        sqlx::query("INSERT INTO create_keys VALUES($1,$2,$3,$4,$5,$6)")
            .bind(&r.scope.tenant_id)
            .bind(&r.scope.agent_id)
            .bind(&r.scope.user_id)
            .bind(r.request_key)
            .bind(fingerprint)
            .bind(&r.session_id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        let result = session(&owned(&mut tx, &r.scope, &r.session_id).await?)?;
        tx.commit().await.map_err(db)?;
        Ok((result, false))
    }
    pub async fn state(&self, scope: &UserScope, id: &str) -> StoreResult<SessionState> {
        let mut conn = self.read().await?;
        let row = owned(&mut conn, scope, id).await?;
        Ok(SessionState {
            session: session(&row)?,
            high_water: row.get("next_event"),
            busy: row.get::<i64, _>("busy") != 0,
        })
    }
    /// A session of the tenant whoever owns it, for the one case a person reads another's: the
    /// observer a teammate's simulated test session names. Callers check that before using it.
    /// Answers the session and its owner.
    pub async fn session_in_tenant(
        &self,
        tenant: &str,
        agent: &str,
        id: &str,
    ) -> StoreResult<(Session, String)> {
        let mut conn = self.read().await?;
        let row = sqlx::query(&format!(
            "{SESSION} WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3"
        ))
        .bind(tenant)
        .bind(agent)
        .bind(id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?
        .ok_or(StoreError::NotFound)?;
        Ok((session(&row)?, row.get("owner_user_id")))
    }
    pub async fn list(&self, s: &UserScope, after: &str, limit: u32) -> StoreResult<Vec<Session>> {
        let rows = sqlx::query(&format!("{SESSION} WHERE tenant_id=$1 AND agent_id=$2 AND owner_user_id=$3 AND status='open' AND parent IS NULL AND session_id>$4 ORDER BY session_id LIMIT $5"))
            .bind(&s.tenant_id).bind(&s.agent_id).bind(&s.user_id).bind(after).bind(i64::from(limit.clamp(1, 100))).fetch_all(&self.readers).await.map_err(db)?;
        rows.iter().map(session).collect()
    }
    /// A parent's most recent children, newest last, as agent-pi's `session.get` lists them.
    pub async fn children(&self, s: &UserScope, parent: &str) -> StoreResult<Vec<String>> {
        let mut ids: Vec<String> = sqlx::query_scalar("SELECT session_id FROM sessions WHERE tenant_id=$1 AND agent_id=$2 AND owner_user_id=$3 AND parent=$4 ORDER BY created_at DESC, session_id DESC LIMIT 20")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(&s.user_id).bind(parent).fetch_all(&self.readers).await.map_err(db)?;
        ids.reverse();
        Ok(ids)
    }
    /// How a command ended, by its request key: its status and the last assistant message's text.
    pub async fn outcome(
        &self,
        s: &UserScope,
        session_id: &str,
        request_key: &str,
    ) -> StoreResult<Option<(String, String)>> {
        let mut conn = self.read().await?;
        let Some(row) = sqlx::query("SELECT command_id,status FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND request_key=$4")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(request_key).fetch_optional(&mut *conn).await.map_err(db)? else {
            return Ok(None);
        };
        let (command, status): (String, String) = (row.get(0), row.get(1));
        let payloads: Vec<String> = sqlx::query_scalar("SELECT payload FROM messages WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4 ORDER BY sequence")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(&command).fetch_all(&mut *conn).await.map_err(db)?;
        let mut answer = String::new();
        for p in payloads {
            let m: Message = decode(&p)?;
            if m.role == "assistant" && !m.content.is_empty() {
                answer = m.content;
            }
        }
        Ok(Some((status, answer)))
    }
    /// How a submission ended, by the number a client was given: its status and the last assistant
    /// message's text. `None` while it is queued or running.
    pub async fn settled(
        &self,
        s: &UserScope,
        session_id: &str,
        ordinal: i64,
    ) -> StoreResult<Option<(String, String)>> {
        let mut conn = self.read().await?;
        let Some(row) = sqlx::query("SELECT command_id,status FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND ordinal=$4")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(ordinal).fetch_optional(&mut *conn).await.map_err(db)? else {
            return Ok(None);
        };
        let (command, status): (String, String) = (row.get(0), row.get(1));
        if !matches!(status.as_str(), "completed" | "failed" | "cancelled") {
            return Ok(None);
        }
        let payloads: Vec<String> = sqlx::query_scalar("SELECT payload FROM messages WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4 ORDER BY sequence")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(&command).fetch_all(&mut *conn).await.map_err(db)?;
        let mut answer = String::new();
        for p in payloads {
            let m: Message = decode(&p)?;
            if m.role == "assistant" && !m.content.is_empty() {
                answer = m.content;
            }
        }
        Ok(Some((status, answer)))
    }
    pub async fn transcript(
        &self,
        s: &UserScope,
        id: &str,
        before: i64,
        limit: u32,
    ) -> StoreResult<TranscriptPage> {
        let mut conn = self.read().await?;
        owned(&mut conn, s, id).await?;
        let limit = limit.clamp(1, 100) as usize;
        // Messages no command wrote (a plugin's history, a task's note) have no turn.
        let rows=sqlx::query("SELECT m.sequence,m.payload,COALESCE(c.turn_id,''),COALESCE(c.request_key,''),COALESCE(c.status,'completed'),m.created_at,CASE WHEN m.position=0 THEN c.input_tokens END,CASE WHEN m.position=0 THEN c.output_tokens END FROM messages m LEFT JOIN commands c USING(tenant_id,agent_id,session_id,command_id) WHERE m.tenant_id=$1 AND m.agent_id=$2 AND m.session_id=$3 AND m.sequence<$4 AND (json_extract(m.payload,'$.role')<>'record' OR json_extract(m.payload,'$.source')='run') ORDER BY m.sequence DESC LIMIT $5")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(id).bind(before).bind((limit+1) as i64).fetch_all(&mut *conn).await.map_err(db)?;
        let has_more = rows.len() > limit;
        let mut entries = rows
            .into_iter()
            .take(limit)
            .map(|r| {
                Ok(TranscriptEntry {
                    sequence: r.get(0),
                    message: decode(r.get(1))?,
                    turn_id: r.get(2),
                    request_id: r.get(3),
                    status: r.get(4),
                    created_at: r.get(5),
                    turn_spent: r
                        .get::<Option<i64>, _>(6)
                        .zip(r.get::<Option<i64>, _>(7))
                        .map(|(i, o)| (i as u64, o as u64)),
                })
            })
            .collect::<StoreResult<Vec<_>>>()?;
        entries.reverse();
        Ok(TranscriptPage { entries, has_more })
    }
    pub async fn tool_payload(
        &self,
        s: &UserScope,
        id: &str,
        call_id: &str,
    ) -> StoreResult<Option<Value>> {
        let mut conn = self.read().await?;
        owned(&mut conn, s, id).await?;
        let rows = sqlx::query(
            "SELECT payload FROM messages WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND ( \
             json_extract(payload, '$.tool_call_id')=$4 OR \
             (json_extract(payload, '$.tool_calls') IS NOT NULL AND EXISTS (SELECT 1 FROM json_each(json_extract(payload, '$.tool_calls')) WHERE json_extract(value, '$.id')=$5)) \
            ) ORDER BY sequence ASC",
        )
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(id)
        .bind(call_id)
        .bind(call_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db)?;

        let mut request: Option<Value> = None;
        let mut response: Option<Value> = None;
        let mut tool_name: Option<String> = None;

        for row in rows {
            let payload: String = row.get(0);
            if let Ok(m) = decode::<Message>(&payload) {
                if request.is_none()
                    && let Some(call) = m.tool_calls.iter().find(|c| c.id == call_id)
                {
                    tool_name = Some(call.name.clone());
                    request = Some(json!({
                        "type": "toolCall",
                        "id": call.id,
                        "name": call.name,
                        "arguments": call.arguments,
                    }));
                }
                if response.is_none()
                    && m.role == "tool"
                    && m.tool_call_id.as_deref() == Some(call_id)
                {
                    response = Some(json!({
                        "role": "toolResult",
                        "toolCallId": call_id,
                        "content": [
                            {
                                "type": "text",
                                "text": m.content,
                            }
                        ],
                        "isError": m.is_error,
                    }));
                }
            }
        }

        if let Some(ref name) = tool_name
            && let Some(resp) = response.as_mut()
            && resp.get("toolName").is_none()
        {
            resp["toolName"] = json!(name);
        }

        if request.is_none() && response.is_none() {
            return Ok(None);
        }

        let mut result = serde_json::Map::new();
        if let Some(req) = request {
            result.insert("request".to_string(), req);
        }
        if let Some(resp) = response {
            result.insert("response".to_string(), resp);
        }
        Ok(Some(Value::Object(result)))
    }
    pub async fn events(
        &self,
        s: &UserScope,
        id: &str,
        after: i64,
        limit: u32,
    ) -> StoreResult<Vec<DurableEvent>> {
        let mut conn = self.read().await?;
        owned(&mut conn, s, id).await?;
        let rows = sqlx::query("SELECT sequence,payload FROM events WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND sequence>$4 ORDER BY sequence LIMIT $5")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(id).bind(after).bind(i64::from(limit.clamp(1, 100))).fetch_all(&mut *conn).await.map_err(db)?;
        rows.iter()
            .map(|r| {
                Ok(DurableEvent {
                    sequence: r.get(0),
                    payload: decode(r.get(1))?,
                })
            })
            .collect()
    }
    pub async fn update(
        &self,
        s: &UserScope,
        id: &str,
        name: Option<String>,
        metadata: Option<Value>,
        close: bool,
    ) -> StoreResult<Session> {
        if name.as_ref().is_some_and(|v| v.len() > 256)
            || metadata
                .as_ref()
                .is_some_and(|m| !m.is_object() || m.to_string().len() > 4096)
        {
            return Err(StoreError::Invalid);
        }
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        owned(&mut tx, s, id).await?;
        if close {
            let busy: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status IN {PENDING}"))
                .bind(&s.tenant_id).bind(&s.agent_id).bind(id).fetch_one(&mut *tx).await.map_err(db)?;
            if busy > 0 {
                return Err(StoreError::Conflict);
            }
        }
        sqlx::query("UPDATE sessions SET name=COALESCE($1,name),metadata=COALESCE($2,metadata),status=CASE WHEN $3<>0 THEN 'closed' ELSE status END,version=version+1 WHERE tenant_id=$4 AND agent_id=$5 AND session_id=$6")
            .bind(name).bind(metadata.map(|m| m.to_string())).bind(i64::from(close)).bind(&s.tenant_id).bind(&s.agent_id).bind(id).execute(&mut *tx).await.map_err(db)?;
        let result = session(&owned(&mut tx, s, id).await?)?;
        tx.commit().await.map_err(db)?;
        Ok(result)
    }
    /// What an earlier input with this request key became, so a retry returns it without running hooks again.
    pub async fn prior(
        &self,
        s: &UserScope,
        id: &str,
        request_key: &str,
    ) -> StoreResult<Option<Prior>> {
        let mut conn = self.begin().await?;
        owned(&mut conn, s, id).await?;
        let row = sqlx::query("SELECT command_id,turn_id,fingerprint,reply,source,ordinal FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND request_key=$4")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(id).bind(request_key).fetch_optional(&mut *conn).await.map_err(db)?;
        Ok(row.map(|row| {
            let reply = row.get::<Option<String>, _>(3).map(|text| Reply {
                text,
                source: row.get(4),
            });
            Prior {
                fingerprint: row.get(2),
                admission: Admission {
                    command_id: row.get(0),
                    ordinal: row.get(5),
                    turn_id: row.get(1),
                    duplicate: true,
                    placed: reply.is_some(),
                    reply,
                },
            }
        }))
    }
    pub async fn admit(&self, mut r: Submit) -> StoreResult<Admission> {
        // Postgres text can't hold a NUL either.
        r.input.retain(|c| c != '\0');
        if !key(&r.request_key)
            || !key(&r.turn_id)
            || (r.input.is_empty() && r.images.is_empty() && r.files.is_empty())
            || r.input.len() > self.limits.max_input_bytes
        {
            return Err(StoreError::Invalid);
        }
        let images: usize = r.images.iter().map(|i| i.data.len()).sum::<usize>()
            + r.files
                .iter()
                .map(|f| f.text.as_ref().map_or(0, String::len) + 512)
                .sum::<usize>();
        let _guard = self.write_guard(
            r.input.len() + images + r.reply.as_ref().map_or(0, |p| p.text.len()) + 4096,
        )?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        let row = owned(&mut tx, &r.scope, &r.session_id).await?;
        let duplicate = sqlx::query("SELECT command_id,turn_id,fingerprint,reply,source,ordinal FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND request_key=$4")
            .bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id).bind(&r.request_key).fetch_optional(&mut *tx).await.map_err(db)?;
        if let Some(row) = duplicate {
            if row.get::<String, _>(2) != r.fingerprint {
                return Err(StoreError::Conflict);
            }
            let reply = row.get::<Option<String>, _>(3).map(|text| Reply {
                text,
                source: row.get(4),
            });
            return Ok(Admission {
                command_id: row.get(0),
                ordinal: row.get(5),
                turn_id: row.get(1),
                duplicate: true,
                placed: reply.is_some(),
                reply,
            });
        }
        if row.get::<String, _>("status") != "open" {
            return Err(StoreError::Conflict);
        }
        let tenant: i64 = sqlx::query_scalar(&format!(
            "SELECT COUNT(*) FROM commands WHERE tenant_id=$1 AND status IN {PENDING}"
        ))
        .bind(&r.scope.tenant_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let pending: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status IN {PENDING}"))
            .bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id).fetch_one(&mut *tx).await.map_err(db)?;
        if r.when_busy.as_deref() == Some("reject") && pending > 0 {
            return Err(StoreError::Conflict);
        }
        if tenant as u64 >= self.limits.max_queued_per_tenant
            || pending as u64 >= self.limits.max_queued_per_session
        {
            return Err(StoreError::QuotaExceeded);
        }
        // A session with no title takes one from the first message sent to it, in this transaction, so
        // two replicas can't both write it.
        let mut metadata: Value = decode(row.get("metadata"))?;
        if untitled(&metadata)
            && let (Some(title), Some(fields)) = (title_of(&r.input), metadata.as_object_mut())
        {
            fields.insert("title".into(), Value::String(title));
            sqlx::query("UPDATE sessions SET metadata=$1,version=version+1 WHERE tenant_id=$2 AND agent_id=$3 AND session_id=$4")
                .bind(metadata.to_string()).bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id)
                .execute(&mut *tx).await.map_err(db)?;
        }
        let command = uuid::Uuid::new_v4().to_string();
        // A plugin's reply to an idle session is written at once; a busy session gets it at its turn.
        let placed = r.reply.is_some() && pending == 0;
        let when_busy = match r.when_busy.as_deref() {
            Some("steer") => "steer",
            Some("reject") => "reject",
            _ => "queue",
        };
        let files = if r.files.is_empty() {
            None
        } else {
            Some(encode(&r.files)?)
        };
        let ordinal: i64 = sqlx::query_scalar("INSERT INTO commands(tenant_id,agent_id,session_id,command_id,turn_id,request_key,fingerprint,input,traceparent,reply,source,status,when_busy,admitted_by,admitted_at,files) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16) RETURNING ordinal")
            .bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id).bind(&command).bind(&r.turn_id).bind(&r.request_key).bind(&r.fingerprint)
            .bind(&r.input).bind(&r.traceparent).bind(r.reply.as_ref().map(|p| &p.text)).bind(r.reply.as_ref().map(|p| &p.source))
            .bind(if placed { "completed" } else { "queued" })
            .bind(when_busy)
            .bind(self.replica_name())
            .bind(now_ms())
            .bind(files)
            .fetch_one(&mut *tx).await.map_err(db)?;
        for (position, image) in r.images.iter().enumerate() {
            sqlx::query("INSERT INTO session_images(tenant_id,agent_id,session_id,image_id,command_id,position,mime_type,data,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)")
                .bind(&r.scope.tenant_id).bind(&r.scope.agent_id).bind(&r.session_id)
                .bind(uuid::Uuid::new_v4().simple().to_string()).bind(&command).bind(position as i64)
                .bind(&image.mime_type).bind(&image.data).bind(now_ms())
                .execute(&mut *tx).await.map_err(db)?;
        }
        event(&mut tx, &mut out,&r.scope,&r.session_id,json!({"type":"submission","submissionId":ordinal,"turnId":r.turn_id,"status":"accepted"})).await?;
        if let (true, Some(reply)) = (placed, &r.reply) {
            let images = command_attachments(&mut tx, &r.scope, &r.session_id, &command).await?;
            message(
                &mut tx,
                &r.scope,
                &r.session_id,
                &command,
                0,
                &user_message(&r.input, Some(reply), images),
            )
            .await?;
            let answer = Message {
                source: Some(reply.source.clone()),
                ..Message::text("assistant", &reply.text)
            };
            message(&mut tx, &r.scope, &r.session_id, &command, 1, &answer).await?;
            reply_events(
                &mut tx,
                &mut out,
                &r.scope,
                &r.session_id,
                &command,
                &r.turn_id,
                reply,
            )
            .await?;
        }
        self.commit(tx, out).await?;
        Ok(Admission {
            command_id: command,
            ordinal,
            turn_id: r.turn_id,
            duplicate: false,
            reply: r.reply,
            placed,
        })
    }
    /// Sets the cancel flag of the running command and gives up a parked one. Returns the running
    /// commands now flagged, for the caller to signal in-process.
    pub async fn cancel(
        &self,
        s: &UserScope,
        id: &str,
        key_value: &str,
    ) -> StoreResult<Vec<String>> {
        if !key(key_value) {
            return Err(StoreError::Invalid);
        }
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, id).await?;
        let inserted =
            sqlx::query("INSERT INTO cancel_keys VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING")
                .bind(&s.tenant_id)
                .bind(&s.agent_id)
                .bind(id)
                .bind(key_value)
                .execute(&mut *tx)
                .await
                .map_err(db)?
                .rows_affected();
        let mut running = Vec::new();
        if inserted > 0 {
            running = sqlx::query_scalar("UPDATE commands SET cancel_requested=1 WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status='running' RETURNING command_id")
                .bind(&s.tenant_id).bind(&s.agent_id).bind(id).fetch_all(&mut *tx).await.map_err(db)?;
            if !running.is_empty() {
                // The run may be on another replica.
                self.notify(&mut tx, json!({"c": running})).await?;
            }
            let parked: Vec<(String, String)> = sqlx::query_as("UPDATE commands SET status='cancelled' WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status='parked' RETURNING command_id,turn_id")
                .bind(&s.tenant_id).bind(&s.agent_id).bind(id).fetch_all(&mut *tx).await.map_err(db)?;
            for (command, turn) in parked {
                event(&mut tx, &mut out,s,id,json!({"type":"message.end","turnId":turn,"messageId":command,"text":"","stopReason":"aborted","utf16Length":0})).await?;
                event(&mut tx, &mut out, s, id, json!({"type":"run.finished","turnId":turn,"runId":command,"status":"cancelled","usage":{}})).await?;
            }
        }
        self.commit(tx, out).await?;
        Ok(running)
    }
    /// Cancels all queued and parked commands for this session, returning their command IDs.
    pub async fn withdraw_pending(&self, s: &UserScope, id: &str) -> StoreResult<Vec<String>> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, id).await?;
        let queued: Vec<(String, String)> = sqlx::query_as(
            "UPDATE commands SET status='cancelled' WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status IN ('queued','parked') RETURNING command_id, turn_id"
        )
        .bind(&s.tenant_id).bind(&s.agent_id).bind(id).fetch_all(&mut *tx).await.map_err(db)?;
        for (command, turn) in &queued {
            event(&mut tx, &mut out, s, id, json!({"type":"message.end","turnId":turn,"messageId":command,"text":"","stopReason":"aborted","utf16Length":0})).await?;
            event(&mut tx, &mut out, s, id, json!({"type":"run.finished","turnId":turn,"runId":command,"status":"cancelled","usage":{}})).await?;
        }
        self.commit(tx, out).await?;
        Ok(queued.into_iter().map(|(c, _)| c).collect())
    }
    /// Unparks parked commands for this session, setting status back to queued.
    pub async fn retry(&self, s: &UserScope, id: &str) -> StoreResult<u64> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        owned(&mut tx, s, id).await?;
        let rows = sqlx::query(
            "UPDATE commands SET status='queued', stalls=0, error=NULL WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status='parked'"
        )
        .bind(&s.tenant_id).bind(&s.agent_id).bind(id).execute(&mut *tx).await.map_err(db)?.rows_affected();
        tx.commit().await.map_err(db)?;
        Ok(rows)
    }
    /// One image of a session the scope owns, as `(mime_type, base64)`; None for any other ID.
    pub async fn image(
        &self,
        s: &UserScope,
        session_id: &str,
        image_id: &str,
    ) -> StoreResult<Option<(String, String)>> {
        let mut conn = self.read().await?;
        sqlx::query_as("SELECT i.mime_type,i.data FROM session_images i JOIN sessions s ON s.tenant_id=i.tenant_id AND s.agent_id=i.agent_id AND s.session_id=i.session_id WHERE i.tenant_id=$1 AND i.agent_id=$2 AND i.session_id=$3 AND i.image_id=$4 AND s.owner_user_id=$5")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(image_id).bind(&s.user_id)
            .fetch_optional(&mut *conn).await.map_err(db)
    }
    /// The bytes of `ids`, images of one session, for a model request: ID to `(mime_type, base64)`.
    pub async fn images_for_model(
        &self,
        s: &UserScope,
        session_id: &str,
        ids: &[String],
    ) -> StoreResult<BTreeMap<String, (String, String)>> {
        let mut out = BTreeMap::new();
        if ids.is_empty() {
            return Ok(out);
        }
        let mut conn = self.read().await?;
        for id in ids {
            let row: Option<(String, String)> = sqlx::query_as("SELECT mime_type,data FROM session_images WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND image_id=$4")
                .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(id)
                .fetch_optional(&mut *conn).await.map_err(db)?;
            if let Some(row) = row {
                out.insert(id.clone(), row);
            }
        }
        Ok(out)
    }
    /// Finds any queued commands with when_busy='steer' for this session, marks them completed,
    /// writes their user message to the messages table, and returns them for the running turn.
    pub async fn claim_steered(&self, s: &UserScope, id: &str) -> StoreResult<Vec<Message>> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, id).await?;
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT command_id, turn_id, input FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND status='queued' AND when_busy='steer' ORDER BY ordinal ASC"
        )
        .bind(&s.tenant_id).bind(&s.agent_id).bind(id).fetch_all(&mut *tx).await.map_err(db)?;
        let mut messages = Vec::new();
        for (cmd_id, turn_id, input) in rows {
            sqlx::query("UPDATE commands SET status='completed' WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4")
                .bind(&s.tenant_id).bind(&s.agent_id).bind(id).bind(&cmd_id)
                .execute(&mut *tx).await.map_err(db)?;
            let images = command_attachments(&mut tx, s, id, &cmd_id).await?;
            let msg = user_message(&input, None, images);
            message(&mut tx, s, id, &cmd_id, 0, &msg).await?;
            event(&mut tx, &mut out, s, id, json!({"type":"run.finished","turnId":turn_id,"runId":cmd_id,"status":"completed","usage":{}})).await?;
            messages.push(msg);
        }
        self.commit(tx, out).await?;
        Ok(messages)
    }
    /// The model-visible transcript of the last eight commands, oldest first.
    /// What a model request starts from: the newest compaction's summary, then every message from
    /// its head on; without one, every message.
    pub async fn history(&self, w: &Work) -> StoreResult<Vec<Message>> {
        let (summary, messages) = self.compaction_source(&w.scope, &w.session_id).await?;
        let mut result = Vec::with_capacity(messages.len() + 1);
        if let Some(summary) = summary {
            result.push(Message::text("user", summary.message()));
        }
        result.extend(messages.into_iter().map(|(_, m)| m));
        Ok(result)
    }
    /// What a run that started from the summary at `head` sends: that summary, then every message
    /// from its head on; with no head, every message.
    pub async fn history_at(&self, w: &Work, head: Option<i64>) -> StoreResult<Vec<Message>> {
        let mut conn = self.read().await?;
        let mut result = Vec::new();
        if let Some(head) = head {
            let text: String = sqlx::query_scalar("SELECT summary FROM compactions WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND head=$4")
                .bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(head).fetch_one(&mut *conn).await.map_err(db)?;
            result.push(Message::text("user", Summary { head, text }.message()));
        }
        let rows = sqlx::query("SELECT payload FROM messages WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND sequence>=$4 ORDER BY sequence")
            .bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(head.unwrap_or(0)).fetch_all(&mut *conn).await.map_err(db)?;
        let mut bytes = 0;
        for row in rows {
            let text: String = row.get(0);
            bytes += text.len();
            if bytes > MAX_HISTORY_BYTES {
                return Err(StoreError::Invalid);
            }
            result.push(decode(&text)?);
        }
        Ok(result)
    }
    /// The head of the newest compaction, without reading the messages after it.
    pub async fn compaction_head(
        &self,
        s: &UserScope,
        session_id: &str,
    ) -> StoreResult<Option<i64>> {
        sqlx::query_scalar("SELECT head FROM compactions WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 ORDER BY head DESC LIMIT 1")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).fetch_optional(&self.readers).await.map_err(db)
    }
    /// The newest compaction, and the messages after its head with their sequences.
    pub async fn compaction_source(
        &self,
        s: &UserScope,
        session_id: &str,
    ) -> StoreResult<(Option<Summary>, Vec<(i64, Message)>)> {
        let mut conn = self.read().await?;
        let summary = sqlx::query("SELECT head,summary FROM compactions WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 ORDER BY head DESC LIMIT 1")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).fetch_optional(&mut *conn).await.map_err(db)?
            .map(|r| Summary { head: r.get(0), text: r.get(1) });
        let head = summary.as_ref().map_or(0, |s| s.head);
        let rows = sqlx::query("SELECT sequence,payload FROM messages WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND sequence>=$4 ORDER BY sequence")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(head).fetch_all(&mut *conn).await.map_err(db)?;
        let mut bytes = 0;
        let mut messages = Vec::with_capacity(rows.len());
        for row in rows {
            let text: String = row.get(1);
            bytes += text.len();
            // A safety net beside compaction: a session can't make a request this large.
            if bytes > MAX_HISTORY_BYTES {
                return Err(StoreError::Invalid);
            }
            messages.push((row.get(0), decode(&text)?));
        }
        Ok((summary, messages))
    }
    /// Places a summary of the messages before `head`, unless one already cuts as far: when
    /// several are made at once, the furthest cut stays in effect. Commits `end` with it.
    pub async fn place_compaction(
        &self,
        s: &UserScope,
        session_id: &str,
        head: i64,
        summary: &str,
        reason: &str,
        end: Value,
    ) -> StoreResult<bool> {
        let _guard = self.write_guard(summary.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, session_id).await?;
        let furthest: Option<i64> = sqlx::query_scalar(
            "SELECT MAX(head) FROM compactions WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3",
        )
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(session_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(db)?;
        let placed = furthest.is_none_or(|f| head > f);
        if placed {
            sqlx::query("INSERT INTO compactions VALUES($1,$2,$3,$4,$5,$6,$7)")
                .bind(&s.tenant_id)
                .bind(&s.agent_id)
                .bind(session_id)
                .bind(head)
                .bind(summary)
                .bind(reason)
                .bind(now_ms())
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        event(&mut tx, &mut out, s, session_id, end).await?;
        self.commit(tx, out).await?;
        Ok(placed)
    }
    /// Commits one event of a session that no command owns, such as a compaction starting.
    pub async fn session_event(
        &self,
        s: &UserScope,
        session_id: &str,
        payload: Value,
    ) -> StoreResult<()> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, session_id).await?;
        event(&mut tx, &mut out, s, session_id, payload).await?;
        self.commit(tx, out).await?;
        Ok(())
    }
    /// At startup: commands a crash cut off run again, each counting one restart without progress.
    /// On a shared store, only the runs this replica's last process had; others' come back through
    /// [`requeue_expired`](Self::requeue_expired) once their leases lapse.
    pub async fn recover(&self) -> StoreResult<u64> {
        if self.dialect == Dialect::Postgres {
            return self.requeue_mine().await;
        }
        // Exclusive file ownership ensures no old process can commit after this.
        let n = sqlx::query(
            "UPDATE commands SET status='queued',stalls=stalls+1 WHERE status='running'",
        )
        .execute(&self.pool)
        .await
        .map_err(db)?;
        Ok(n.rows_affected())
    }
    pub async fn runnable(&self, limit: u32) -> StoreResult<Vec<Candidate>> {
        let rows = sqlx::query(&format!("SELECT c.tenant_id,s.owner_user_id,c.command_id,c.ordinal,CASE WHEN s.parent IS NOT NULL THEN 1 ELSE 0 END,CASE WHEN json_extract(s.child,'$.task') IS NOT NULL THEN 1 ELSE 0 END FROM commands c JOIN sessions s USING(tenant_id,agent_id,session_id) WHERE c.status='queued' AND NOT EXISTS(SELECT 1 FROM commands prior WHERE prior.tenant_id=c.tenant_id AND prior.agent_id=c.agent_id AND prior.session_id=c.session_id AND prior.ordinal<c.ordinal AND prior.status IN {PENDING}) AND (c.admitted_by IS NULL OR c.admitted_by=$2 OR c.admitted_at<$3) ORDER BY c.ordinal LIMIT $1"))
            .bind(i64::from(limit)).bind(self.replica_name()).bind(now_ms() - GRACE_MS).fetch_all(&self.readers).await.map_err(db)?;
        Ok(rows
            .iter()
            .map(|r| Candidate {
                tenant_id: r.get(0),
                user_id: r.get(1),
                command_id: r.get(2),
                ordinal: r.get(3),
                child: r.get::<i64, _>(4) != 0,
                task: r.get::<i64, _>(5) != 0,
            })
            .collect())
    }
    /// Marks a queued command running. A command restarted `restart_limit` times in a row without a
    /// new step is parked instead, and `None` returned.
    /// Fails a queued command that can't be started because its own data can't be read or stored,
    /// telling its session why, so the next one runs. Nothing of its data is written.
    pub async fn refuse(&self, command_id: &str, reason: &str) -> StoreResult<()> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        let row = sqlx::query("UPDATE commands SET status='failed',error=$1 WHERE command_id=$2 AND status='queued' RETURNING tenant_id,agent_id,session_id,turn_id")
            .bind(reason).bind(command_id).fetch_optional(&mut *tx).await.map_err(db)?;
        let Some(row) = row else { return Ok(()) };
        let scope = UserScope {
            tenant_id: row.get(0),
            agent_id: row.get(1),
            user_id: String::new(),
        };
        let (session, turn): (String, String) = (row.get(2), row.get(3));
        for payload in [
            json!({"type":"error","turnId":turn,"code":"unsaveable","message":reason}),
            json!({"type":"run.finished","turnId":turn,"runId":command_id,"status":"failed","usage":{}}),
        ] {
            event(&mut tx, &mut out, &scope, &session, payload).await?;
        }
        self.commit(tx, out).await
    }
    pub async fn claim(&self, command_id: &str) -> StoreResult<Option<Work>> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        let row = sqlx::query("SELECT c.*,s.owner_user_id,s.profile,s.child FROM commands c JOIN sessions s USING(tenant_id,agent_id,session_id) WHERE c.command_id=$1 AND c.status='queued'")
            .bind(command_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db)?;
        let Some(row) = row else { return Ok(None) };
        let w = Work {
            scope: UserScope {
                tenant_id: row.get("tenant_id"),
                agent_id: row.get("agent_id"),
                user_id: row.get("owner_user_id"),
            },
            session_id: row.get("session_id"),
            command_id: row.get("command_id"),
            ordinal: row.get("ordinal"),
            turn_id: row.get("turn_id"),
            input: row.get("input"),
            profile: row.get("profile"),
            traceparent: row.get("traceparent"),
            attempt: row.get::<i64, _>("attempt") + 1,
            reply: row.get::<Option<String>, _>("reply").map(|text| Reply {
                text,
                source: row.get("source"),
            }),
            cancel_requested: row.get::<i64, _>("cancel_requested") != 0,
            child: match row.get::<Option<String>, _>("child") {
                Some(spec) => Some(decode(&spec)?),
                None => None,
            },
        };
        if row.get::<i64, _>("stalls") >= i64::from(self.limits.restart_limit)
            && !w.cancel_requested
        {
            let error = format!(
                "parked after {} restarts without progress",
                self.limits.restart_limit
            );
            sqlx::query("UPDATE commands SET status='parked',error=$1 WHERE command_id=$2")
                .bind(&error)
                .bind(command_id)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
            event(
                &mut tx,
                &mut out,
                &w.scope,
                &w.session_id,
                json!({"type":"error","turnId":w.turn_id,"code":"parked","message":error}),
            )
            .await?;
            self.commit(tx, out).await?;
            return Ok(None);
        }
        sqlx::query(
            "UPDATE commands SET status='running',attempt=attempt+1,runner=$2 WHERE command_id=$1",
        )
        .bind(command_id)
        .bind(self.replica_name())
        .execute(&mut *tx)
        .await
        .map_err(db)?;
        let images = command_attachments(&mut tx, &w.scope, &w.session_id, &w.command_id).await?;
        message(
            &mut tx,
            &w.scope,
            &w.session_id,
            &w.command_id,
            0,
            &user_message(&w.input, w.reply.as_ref(), images),
        )
        .await?;
        if w.reply.is_none() {
            event(&mut tx, &mut out,&w.scope,&w.session_id,json!({"type":"run.started","turnId":w.turn_id,"runId":w.command_id,"generationId":format!("{}:{}",w.command_id,w.attempt)})).await?;
        }
        self.commit(tx, out).await?;
        Ok(Some(w))
    }
    async fn current(
        &self,
        tx: &mut Transaction<'_, Any>,
        w: &Work,
        uncancelled: bool,
    ) -> StoreResult<()> {
        let row = sqlx::query("SELECT status,attempt,cancel_requested FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4")
            .bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(&w.command_id).fetch_optional(&mut **tx).await.map_err(db)?;
        let Some(row) = row else {
            return Err(StoreError::Fenced);
        };
        if row.get::<String, _>(0) != "running" || row.get::<i64, _>(1) != w.attempt {
            return Err(StoreError::Fenced);
        }
        if uncancelled && row.get::<i64, _>(2) != 0 {
            return Err(StoreError::Conflict);
        }
        Ok(())
    }
    pub async fn prepare(&self, w: &Work, op: Operation) -> StoreResult<Prepared> {
        let input_digest = digest(&op.input);
        let _guard = self.write_guard(encode(&op.input)?.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        self.current(&mut tx, w, true).await?;
        let row=sqlx::query("SELECT input_digest,unsafe_effect,result FROM steps WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4 AND operation_id=$5")
            .bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(&w.command_id).bind(&op.id).fetch_optional(&mut *tx).await.map_err(db)?;
        if let Some(row) = row {
            if row.get::<String, _>(0) != input_digest {
                return Err(StoreError::Conflict);
            }
            if let Some(result) = row.get::<Option<String>, _>(2) {
                return Ok(Prepared::Recorded(decode(&result)?));
            }
            return Ok(if row.get::<i64, _>(1) != 0 {
                Prepared::Interrupted
            } else {
                Prepared::Run
            });
        }
        sqlx::query("INSERT INTO steps(tenant_id,agent_id,session_id,command_id,operation_id,kind,input_digest,unsafe_effect) VALUES($1,$2,$3,$4,$5,$6,$7,$8)")
            .bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(&w.command_id).bind(&op.id).bind(&op.kind)
            .bind(input_digest).bind(i64::from(op.unsafe_effect)).execute(&mut *tx).await.map_err(db)?;
        if let Some(payload) = op.event {
            event(&mut tx, &mut out, &w.scope, &w.session_id, payload).await?;
        }
        self.commit(tx, out).await?;
        Ok(Prepared::Run)
    }
    /// Records a step's result, and counts as progress: the command's restart count starts again.
    pub async fn record(
        &self,
        w: &Work,
        id: &str,
        result: Value,
        payload: Option<Value>,
    ) -> StoreResult<()> {
        self.record_spent(w, id, result, payload, (0, 0)).await
    }
    /// [`record`](Self::record) for a model call, with what it spent. The same transaction adds it
    /// to the session, so a run that fails or is cancelled later keeps its spend, and a step reused
    /// after a crash, which is never recorded again, can't count twice.
    pub async fn record_spent(
        &self,
        w: &Work,
        id: &str,
        result: Value,
        payload: Option<Value>,
        (input, output): (u64, u64),
    ) -> StoreResult<()> {
        let encoded = encode(&result)?;
        if encoded.len() > 512 * 1024 {
            return Err(StoreError::Invalid);
        }
        let _guard = self.write_guard(encoded.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        self.current(&mut tx, w, false).await?;
        sqlx::query("UPDATE steps SET result=$1 WHERE tenant_id=$2 AND agent_id=$3 AND session_id=$4 AND command_id=$5 AND operation_id=$6 AND result IS NULL")
            .bind(encoded).bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(&w.command_id).bind(id)
            .execute(&mut *tx).await.map_err(db)?.rows_affected().eq(&1).then_some(()).ok_or(StoreError::Conflict)?;
        sqlx::query("UPDATE commands SET stalls=0,input_tokens=input_tokens+$1,output_tokens=output_tokens+$2 WHERE command_id=$3")
            .bind(input as i64)
            .bind(output as i64)
            .bind(&w.command_id)
            .execute(&mut *tx)
            .await
            .map_err(db)?;
        if input + output > 0 {
            sqlx::query("UPDATE sessions SET input_tokens=input_tokens+$1,output_tokens=output_tokens+$2 WHERE tenant_id=$3 AND agent_id=$4 AND session_id=$5")
                .bind(input as i64)
                .bind(output as i64)
                .bind(&w.scope.tenant_id)
                .bind(&w.scope.agent_id)
                .bind(&w.session_id)
                .execute(&mut *tx)
                .await
                .map_err(db)?;
        }
        if let Some(payload) = payload {
            event(&mut tx, &mut out, &w.scope, &w.session_id, payload).await?;
        }
        self.commit(tx, out).await?;
        Ok(())
    }
    pub async fn finish(&self, w: &Work, mut completion: Completion) -> StoreResult<()> {
        let _guard = self.write_guard(encode(&completion.messages)?.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        let row=sqlx::query("SELECT status,attempt,cancel_requested FROM commands WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND command_id=$4")
            .bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(&w.command_id).fetch_one(&mut *tx).await.map_err(db)?;
        if row.get::<String, _>(0) != "running" || row.get::<i64, _>(1) != w.attempt {
            return Err(StoreError::Fenced);
        }
        if row.get::<i64, _>(2) != 0 && completion.status != "cancelled" {
            completion.status = "cancelled".into();
            completion.messages.clear();
            completion.error = None;
        }
        if !["completed", "cancelled", "failed"].contains(&completion.status.as_str()) {
            return Err(StoreError::Invalid);
        }
        for (i, m) in completion.messages.iter().enumerate() {
            message(
                &mut tx,
                &w.scope,
                &w.session_id,
                &w.command_id,
                i as i64 + 1,
                m,
            )
            .await?;
        }
        match (&w.reply, completion.status.as_str()) {
            (Some(reply), "completed") => {
                reply_events(
                    &mut tx,
                    &mut out,
                    &w.scope,
                    &w.session_id,
                    &w.command_id,
                    &w.turn_id,
                    reply,
                )
                .await?
            }
            _ => {
                // The text went out live as deltas; the committed `message.end` carries all of it.
                let cancelled = completion.status == "cancelled";
                let text = match (cancelled, &completion.partial) {
                    (true, Some(partial)) => partial.as_str(),
                    _ => completion
                        .messages
                        .last()
                        .filter(|m| m.role == "assistant")
                        .map(|m| m.content.as_str())
                        .unwrap_or(""),
                };
                let message_id = completion
                    .message_id
                    .clone()
                    .unwrap_or_else(|| w.command_id.clone());
                let stop = if cancelled { "aborted" } else { "stop" };
                let mut end = json!({"type":"message.end","turnId":w.turn_id,"messageId":message_id,"text":text,"stopReason":stop,"utf16Length":text.encode_utf16().count()});
                // An answer a tenant's check wrote says so, as a reply without the model does.
                let last = completion.messages.last().filter(|m| m.role == "assistant");
                if let Some(source) = last.and_then(|m| m.source.as_ref()) {
                    end["source"] = json!(source);
                }
                event(&mut tx, &mut out, &w.scope, &w.session_id, end).await?;
                if let Some(error) = &completion.error {
                    let code = completion.code.as_ref().unwrap_or(error);
                    event(
                        &mut tx,
                        &mut out,
                        &w.scope,
                        &w.session_id,
                        json!({"type":"error","turnId":w.turn_id,"code":code,"message":error}),
                    )
                    .await?;
                }
                event(&mut tx, &mut out,&w.scope,&w.session_id,json!({"type":"run.finished","turnId":w.turn_id,"runId":w.command_id,"status":completion.status,"usage":{"inputTokens":completion.input_tokens,"outputTokens":completion.output_tokens}})).await?;
            }
        }
        sqlx::query("UPDATE commands SET status=$1,error=$2 WHERE tenant_id=$3 AND agent_id=$4 AND session_id=$5 AND command_id=$6 AND attempt=$7")
            .bind(&completion.status).bind(&completion.error).bind(&w.scope.tenant_id).bind(&w.scope.agent_id).bind(&w.session_id).bind(&w.command_id).bind(w.attempt)
            .execute(&mut *tx).await.map_err(db)?;
        self.commit(tx, out).await?;
        Ok(())
    }

    pub async fn plugin_state_get(
        &self,
        s: &UserScope,
        session_id: &str,
        plugin: &str,
    ) -> StoreResult<Option<Value>> {
        let mut conn = self.read().await?;
        owned(&mut conn, s, session_id).await?;
        let row = sqlx::query("SELECT state FROM plugin_state WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3 AND plugin=$4")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(plugin)
            .fetch_optional(&mut *conn).await.map_err(db)?;
        row.map(|r| decode(r.get(0))).transpose()
    }

    pub async fn plugin_state_set(
        &self,
        s: &UserScope,
        session_id: &str,
        plugin: &str,
        state: &Value,
    ) -> StoreResult<()> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        owned(&mut tx, s, session_id).await?;
        let encoded = encode(state)?;
        sqlx::query("INSERT INTO plugin_state(tenant_id,agent_id,session_id,plugin,state) VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,agent_id,session_id,plugin) DO UPDATE SET state=excluded.state")
            .bind(&s.tenant_id).bind(&s.agent_id).bind(session_id).bind(plugin).bind(encoded)
            .execute(&mut *tx).await.map_err(db)?;
        tx.commit().await.map_err(db)?;
        Ok(())
    }

    pub async fn history_say(
        &self,
        s: &UserScope,
        session_id: &str,
        plugin: &str,
        text: &str,
    ) -> StoreResult<()> {
        let _guard = self.write_guard(text.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, session_id).await?;
        let command_id = format!("say_{}", uuid::Uuid::new_v4().simple());
        let turn_id = command_id.clone();
        let answer = Message {
            source: Some(plugin.to_string()),
            ..Message::text("assistant", text)
        };
        message(&mut tx, s, session_id, &command_id, 0, &answer).await?;
        event(
            &mut tx,
            &mut out,
            s,
            session_id,
            json!({
                "type": "text.delta",
                "turnId": turn_id,
                "messageId": command_id,
                "offset": 0,
                "text": text,
            }),
        )
        .await?;
        event(
            &mut tx,
            &mut out,
            s,
            session_id,
            json!({
                "type": "message.end",
                "turnId": turn_id,
                "messageId": command_id,
                "text": text,
                "stopReason": "stop",
                "source": plugin,
                "utf16Length": text.encode_utf16().count(),
            }),
        )
        .await?;
        self.commit(tx, out).await?;
        Ok(())
    }

    pub async fn history_record(
        &self,
        s: &UserScope,
        session_id: &str,
        plugin: &str,
        record_type: &str,
        data: &Value,
    ) -> StoreResult<()> {
        let payload_str = encode(data)?;
        let _guard = self.write_guard(payload_str.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, session_id).await?;
        let command_id = format!("rec_{}", uuid::Uuid::new_v4().simple());
        let rec = Message::record(
            plugin,
            json!({"type": record_type, "data": data}).to_string(),
        );
        message(&mut tx, s, session_id, &command_id, 0, &rec).await?;
        event(
            &mut tx,
            &mut out,
            s,
            session_id,
            json!({
                "type": "record",
                "recordType": record_type,
                "data": data,
                "source": plugin,
            }),
        )
        .await?;
        self.commit(tx, out).await?;
        Ok(())
    }

    pub async fn history_exchange(
        &self,
        s: &UserScope,
        session_id: &str,
        plugin: &str,
        input: &str,
        answer: &str,
    ) -> StoreResult<()> {
        let _guard = self.write_guard(input.len() + answer.len() + 4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        let mut out = Committed::new();
        owned(&mut tx, s, session_id).await?;
        let command_id = format!("ex_{}", uuid::Uuid::new_v4().simple());
        let turn_id = command_id.clone();
        let user_msg = Message {
            source: Some(plugin.to_string()),
            ..Message::text("user", input)
        };
        message(&mut tx, s, session_id, &command_id, 0, &user_msg).await?;
        let ans_msg = Message {
            source: Some(plugin.to_string()),
            ..Message::text("assistant", answer)
        };
        message(&mut tx, s, session_id, &command_id, 1, &ans_msg).await?;
        event(
            &mut tx,
            &mut out,
            s,
            session_id,
            json!({
                "type": "text.delta",
                "turnId": turn_id,
                "messageId": command_id,
                "offset": 0,
                "text": answer,
            }),
        )
        .await?;
        event(
            &mut tx,
            &mut out,
            s,
            session_id,
            json!({
                "type": "message.end",
                "turnId": turn_id,
                "messageId": command_id,
                "text": answer,
                "stopReason": "stop",
                "source": plugin,
                "utf16Length": answer.encode_utf16().count(),
            }),
        )
        .await?;
        self.commit(tx, out).await?;
        Ok(())
    }

    pub async fn get_session_tools(
        &self,
        s: &UserScope,
        session_id: &str,
    ) -> StoreResult<SessionTools> {
        let mut conn = self.read().await?;
        owned(&mut conn, s, session_id).await?;
        let row = sqlx::query(
            "SELECT offered, dynamic, skills FROM session_tools WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3",
        )
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
        match row {
            Some(r) => {
                let offered: Vec<String> = decode(r.get(0))?;
                let dynamic: Vec<String> = decode(r.get(1))?;
                let skills: BTreeMap<String, Vec<String>> = decode(r.get(2))?;
                Ok(SessionTools {
                    offered,
                    dynamic,
                    skills,
                })
            }
            None => Ok(SessionTools::default()),
        }
    }

    pub async fn set_grant(
        &self,
        s: &UserScope,
        session_id: &str,
        grant: &StoredGrant,
    ) -> StoreResult<()> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        owned(&mut conn, s, session_id).await?;
        sqlx::query(
            "UPDATE sessions SET grant_id=$1, grant_parent=$2 WHERE tenant_id=$3 AND agent_id=$4 AND session_id=$5",
        )
        .bind(&grant.grant_id)
        .bind(&grant.parent)
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(session_id)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
        Ok(())
    }

    pub async fn get_grant(
        &self,
        s: &UserScope,
        session_id: &str,
    ) -> StoreResult<Option<StoredGrant>> {
        let mut conn = self.read().await?;
        owned(&mut conn, s, session_id).await?;
        let row = sqlx::query(
            "SELECT grant_id, grant_parent FROM sessions WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3",
        )
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(session_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
        match row {
            Some(r) => {
                let grant_id: Option<String> = r.get(0);
                let parent: Option<String> = r.get(1);
                Ok(grant_id.map(|gid| StoredGrant {
                    grant_id: gid,
                    parent,
                }))
            }
            None => Ok(None),
        }
    }

    pub async fn find_grant(&self, session_id: &str) -> StoreResult<Option<StoredGrant>> {
        let mut conn = self.read().await?;
        let row = sqlx::query("SELECT grant_id, grant_parent FROM sessions WHERE session_id=$1")
            .bind(session_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db)?;
        match row {
            Some(r) => {
                let grant_id: Option<String> = r.get(0);
                let parent: Option<String> = r.get(1);
                Ok(grant_id.map(|gid| StoredGrant {
                    grant_id: gid,
                    parent,
                }))
            }
            None => Ok(None),
        }
    }

    pub async fn activate_tools(
        &self,
        s: &UserScope,
        session_id: &str,
        names: &[String],
        policy: &ActivationPolicy,
    ) -> StoreResult<ActivationResult> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        owned(&mut tx, s, session_id).await?;
        let mut out = Vec::new();
        let plan = ToolActivationPlan {
            names,
            policy,
            record_skill: None,
            updated_skills: None,
        };
        let result = tx_activate_tools(&mut tx, &mut out, s, session_id, plan).await?;
        self.commit(tx, out).await?;
        Ok(result)
    }

    pub async fn activate_skill(
        &self,
        s: &UserScope,
        session_id: &str,
        skill: &str,
        names: &[String],
        policy: &ActivationPolicy,
    ) -> StoreResult<ActivationResult> {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        owned(&mut tx, s, session_id).await?;
        let mut out = Vec::new();
        let plan = ToolActivationPlan {
            names,
            policy,
            record_skill: Some((skill, names)),
            updated_skills: None,
        };
        let result = tx_activate_tools(&mut tx, &mut out, s, session_id, plan).await?;
        self.commit(tx, out).await?;
        Ok(result)
    }

    pub async fn refresh_skills<F>(
        &self,
        s: &UserScope,
        session_id: &str,
        matches: F,
        policy: &ActivationPolicy,
    ) -> StoreResult<ActivationResult>
    where
        F: Fn(&str) -> Option<Vec<String>>,
    {
        let _guard = self.write_guard(4096)?;
        let mut conn = self.begin().await?;
        let mut tx = conn.begin_with(self.begin.clone()).await.map_err(db)?;
        owned(&mut tx, s, session_id).await?;
        let row = sqlx::query(
            "SELECT offered, dynamic, skills FROM session_tools WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3",
        )
        .bind(&s.tenant_id)
        .bind(&s.agent_id)
        .bind(session_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db)?;

        let mut skills: BTreeMap<String, Vec<String>> = match row {
            Some(ref r) => decode(r.get(2))?,
            None => BTreeMap::new(),
        };

        let mut fresh = Vec::new();
        for (skill, known) in skills.iter_mut() {
            if let Some(matched) = matches(skill) {
                let added: Vec<String> = matched
                    .into_iter()
                    .filter(|name| !known.contains(name))
                    .collect();
                if !added.is_empty() {
                    known.extend(added.clone());
                    fresh.extend(added);
                }
            }
        }

        if fresh.is_empty() {
            return Ok(ActivationResult::default());
        }

        let mut out = Vec::new();
        let plan = ToolActivationPlan {
            names: &fresh,
            policy,
            record_skill: None,
            updated_skills: Some(skills),
        };
        let result = tx_activate_tools(&mut tx, &mut out, s, session_id, plan).await?;
        self.commit(tx, out).await?;
        Ok(result)
    }
}

struct ToolActivationPlan<'a> {
    names: &'a [String],
    policy: &'a ActivationPolicy,
    record_skill: Option<(&'a str, &'a [String])>,
    updated_skills: Option<BTreeMap<String, Vec<String>>>,
}

async fn tx_activate_tools(
    tx: &mut Transaction<'_, Any>,
    out: &mut Committed,
    s: &UserScope,
    session_id: &str,
    plan: ToolActivationPlan<'_>,
) -> StoreResult<ActivationResult> {
    let names = plan.names;
    let policy = plan.policy;
    let record_skill = plan.record_skill;
    let updated_skills = plan.updated_skills;
    let row = sqlx::query(
        "SELECT offered, dynamic, skills FROM session_tools WHERE tenant_id=$1 AND agent_id=$2 AND session_id=$3",
    )
    .bind(&s.tenant_id)
    .bind(&s.agent_id)
    .bind(session_id)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db)?;

    let (mut offered, mut dynamic, mut skills) = match row {
        Some(r) => {
            let off: Vec<String> = decode(r.get(0))?;
            let dyn_tools: Vec<String> = decode(r.get(1))?;
            let sk: BTreeMap<String, Vec<String>> = match updated_skills {
                Some(s) => s,
                None => decode(r.get(2))?,
            };
            (off, dyn_tools, sk)
        }
        None => (
            policy.pinned.clone(),
            Vec::new(),
            updated_skills.unwrap_or_default(),
        ),
    };

    if let Some((skill_name, skill_tools)) = record_skill {
        skills.insert(skill_name.to_string(), skill_tools.to_vec());
    }

    let pinned_set: HashSet<&str> = policy.pinned.iter().map(String::as_str).collect();
    let requested_set: HashSet<&str> = names.iter().map(String::as_str).collect();
    let mut added = Vec::new();

    for name in names {
        if !offered.contains(name) {
            offered.push(name.clone());
            added.push(name.clone());
        }
        if pinned_set.contains(name.as_str()) {
            continue;
        }
        if let Some(pos) = dynamic.iter().position(|x| x == name) {
            dynamic.remove(pos);
        }
        dynamic.push(name.clone());
    }

    let mut evicted = Vec::new();
    let room = policy.max_active.saturating_sub(policy.pinned.len());
    let mut index = 0;
    while dynamic.len() > room && index < dynamic.len() {
        let name = &dynamic[index];
        if requested_set.contains(name.as_str()) {
            index += 1;
            continue;
        }
        let removed = dynamic.remove(index);
        if let Some(pos) = offered.iter().position(|x| x == &removed) {
            offered.remove(pos);
        }
        evicted.push(removed);
    }

    if !evicted.is_empty() {
        skills
            .retain(|_, known| known.is_empty() || known.iter().any(|name| offered.contains(name)));
    }

    let offered_json = encode(&offered)?;
    let dynamic_json = encode(&dynamic)?;
    let skills_json = encode(&skills)?;

    sqlx::query(
        "INSERT INTO session_tools(tenant_id,agent_id,session_id,offered,dynamic,skills) VALUES($1,$2,$3,$4,$5,$6) \
         ON CONFLICT(tenant_id,agent_id,session_id) DO UPDATE SET offered=excluded.offered, dynamic=excluded.dynamic, skills=excluded.skills"
    )
    .bind(&s.tenant_id)
    .bind(&s.agent_id)
    .bind(session_id)
    .bind(offered_json)
    .bind(dynamic_json)
    .bind(skills_json)
    .execute(&mut **tx)
    .await
    .map_err(db)?;

    if !added.is_empty() || !evicted.is_empty() {
        event(
            tx,
            out,
            s,
            session_id,
            json!({ "type": "tools.active", "names": offered }),
        )
        .await?;
    }

    Ok(ActivationResult { added, evicted })
}

#[cfg(test)]
mod tests {
    use super::{decode, encode};
    use serde_json::{Value, json};

    #[test]
    fn stored_json_holds_no_nul_and_keeps_everything_else() {
        let kept = json!({"a": "x\\u0000y", "b": "tab\t \"q\" \u{1} 中文", "c": "\\\\"});
        assert_eq!(decode::<Value>(&encode(&kept).unwrap()).unwrap(), kept);
        let stored = encode(&json!({"text": "VDU7JVQ2\0\u{0}0001", "mix": "\\\0\\u0000"})).unwrap();
        assert_eq!(
            decode::<Value>(&stored).unwrap(),
            json!({"text": "VDU7JVQ20001", "mix": "\\\\u0000"})
        );
    }
}
