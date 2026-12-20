//! Shipping each session's neutral record to t10-sessions, and applying its lifecycle feed: the
//! `archive` capability (the workspace's `contracts/sessions/` and `contracts/agent/`, "Archive").
//!
//! The store's outbox holds a numbered row for every change, written with the change (migration
//! 0013). This ships them in order, per session, building each record from the row it points at:
//! user and assistant text, and the names of tools called, with a short result only from servers
//! marked `resultsVisible`; never thinking, tool arguments or engine state. Nothing here is on a
//! conversation's path: an archive that's slow or down only grows the lag `GET /v1/runtime` shows.
use crate::agents::Agent;
use crate::server::Host;
use agent_ti_config::ArchiveConfig;
use agent_ti_core::Message;
use agent_ti_store::{AgentStore, ArchiveHold, ArchivedHeader, OutboxRow, UserScope};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// The contract's limits.
const MAX_TEXT_BYTES: usize = 256 * 1024;
const MAX_RESULT_CHARS: usize = 2000;
const BATCH: u32 = 100;

pub struct Archive {
    cfg: ArchiveConfig,
    pool: String,
    replica: String,
    store: Arc<AgentStore>,
    http: reqwest::Client,
    token: tokio::sync::Mutex<Option<(String, Instant)>>,
    /// Set from the feed: new sessions are refused, existing ones run on.
    pub draining: AtomicBool,
    drained_reported: AtomicBool,
    /// Set once nothing waits to ship and no work is queued or running, while draining.
    pub drained: AtomicBool,
    wake: tokio::sync::Notify,
}

/// Why a session can't continue from the archive.
pub enum Continue {
    NotFound,
    /// It's already continued, by this session.
    Continued(String),
    Unavailable(String),
}

impl Archive {
    pub fn new(cfg: ArchiveConfig, pool: String, replica: String, store: Arc<AgentStore>) -> Self {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(30))
            .build()
            .expect("an HTTP client");
        Self {
            cfg,
            pool,
            replica,
            store,
            http,
            token: Default::default(),
            draining: AtomicBool::new(false),
            drained_reported: AtomicBool::new(false),
            drained: AtomicBool::new(false),
            wake: Default::default(),
        }
    }

    /// Wakes the shipper, after a commit that added rows.
    pub fn nudge(&self) {
        self.wake.notify_one();
    }

    /// Rows waiting, and how long the oldest has waited, in seconds.
    pub async fn lag(&self) -> (u64, u64) {
        match self.store.archive_lag().await {
            Ok((rows, oldest)) => {
                let now = jiff::Timestamp::now().as_millisecond();
                (
                    rows,
                    oldest.map_or(0, |at| ((now - at).max(0) / 1000) as u64),
                )
            }
            Err(_) => (0, 0),
        }
    }

    /// Whether the backlog is past its limit, when this replica stops reporting ready.
    pub async fn over_backlog(&self) -> bool {
        self.lag().await.0 >= self.cfg.backlog_limit
    }

    async fn service_token(&self) -> Result<String, String> {
        let mut cached = self.token.lock().await;
        if let Some((token, until)) = cached.as_ref()
            && *until > Instant::now() + Duration::from_secs(30)
        {
            return Ok(token.clone());
        }
        let resp = self
            .http
            .post(format!("{}/v1/token", self.cfg.auth_url))
            .json(&json!({"grant_type":"client_credentials","client_id":self.cfg.client_id,"client_secret":self.cfg.client_secret}))
            .send()
            .await
            .map_err(|e| format!("token: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("token: status {}", resp.status()));
        }
        let body: Value = resp.json().await.map_err(|e| format!("token: {e}"))?;
        let token = body["access_token"]
            .as_str()
            .ok_or("token: none in the answer")?
            .to_owned();
        let ttl = body["expires_in"].as_u64().unwrap_or(300);
        *cached = Some((token.clone(), Instant::now() + Duration::from_secs(ttl)));
        Ok(token)
    }

    /// The records of a batch, in order, as far as they can be built now. An assistant message
    /// whose tool results aren't written yet, in a turn still running, waits for them.
    async fn records(
        &self,
        agent: &Agent,
        session: &str,
        header: &ArchivedHeader,
        rows: &[OutboxRow],
    ) -> Vec<Value> {
        let mut out = Vec::new();
        for row in rows {
            let at = jiff::Timestamp::from_millisecond(row.at)
                .map(|t| t.to_string())
                .unwrap_or_else(|_| jiff::Timestamp::now().to_string());
            let data = match row.kind.as_str() {
                "session.created" => {
                    let mut d = json!({
                        "tenant": header.tenant_id, "owner": header.owner_user_id, "agent": header.agent_id,
                        "pool": self.pool, "replica": creator(session, &self.replica), "origin": origin(&header.origin),
                    });
                    if !header.name.is_empty() {
                        d["title"] = json!(truncate_chars(&header.name, 500));
                    }
                    if let Some(from) = &header.continues_from {
                        d["continues_from"] = json!(from);
                    }
                    d
                }
                "session.updated" => json!({"title": truncate_chars(&header.name, 500)}),
                "session.closed" => json!({}),
                "message" => {
                    let Some(m) = &row.message else {
                        // The message is gone, as a compaction never does: ship it empty rather
                        // than leave a gap the archive can't fill.
                        out.push(json!({"session":session,"seq":row.seq,"at":at,"kind":"message","data":{"id":format!("m{}", row.seq),"role":"assistant","text":""}}));
                        continue;
                    };
                    match self.message(agent, session, m).await {
                        Some(d) => d,
                        None => break,
                    }
                }
                _ => break,
            };
            out.push(json!({"session":session,"seq":row.seq,"at":at,"kind":row.kind,"data":data}));
        }
        out
    }

    async fn message(
        &self,
        agent: &Agent,
        session: &str,
        m: &agent_ti_store::OutboxMessage,
    ) -> Option<Value> {
        let msg: &Message = &m.message;
        let content = archived_text(msg);
        let (text, truncated) = truncate_bytes(&content, MAX_TEXT_BYTES);
        let mut d = json!({"id": format!("m{}", m.sequence), "role": msg.role, "text": text});
        if !m.turn_id.is_empty() {
            d["turn_id"] = json!(m.turn_id);
        }
        if truncated {
            d["truncated"] = json!(true);
        }
        if !msg.tool_calls.is_empty() {
            let servers: Vec<String> = msg
                .tool_calls
                .iter()
                .map(|c| agent.tool_server(&c.name))
                .collect();
            let visible: Vec<String> = msg
                .tool_calls
                .iter()
                .zip(&servers)
                .filter(|(_, s)| self.cfg.results_visible.contains(s))
                .map(|(c, _)| c.id.clone())
                .collect();
            let results = if visible.is_empty() {
                Default::default()
            } else {
                match self.store.archive_tool_results(session, &visible).await {
                    Ok(r) => r,
                    Err(_) => return None,
                }
            };
            if m.pending && visible.iter().any(|id| !results.contains_key(id)) {
                return None;
            }
            let tools: Vec<Value> = msg
                .tool_calls
                .iter()
                .zip(&servers)
                .map(|(c, server)| match results.get(&c.id) {
                    Some(result) => json!({"name": c.name, "server": server, "result": truncate_chars(result, MAX_RESULT_CHARS), "result_visible": true}),
                    None => json!({"name": c.name, "server": server}),
                })
                .collect();
            d["tools"] = json!(tools);
        }
        Some(d)
    }

    /// Ships what one pass can. Answers whether anything was stored.
    async fn ship(&self, agent: &Agent) -> Result<bool, String> {
        let sessions = self
            .store
            .archive_pending(50)
            .await
            .map_err(|e| format!("outbox: {e:?}"))?;
        let mut progress = false;
        for session in sessions {
            let Some((header, rows)) = self
                .store
                .archive_batch(&session, BATCH)
                .await
                .map_err(|e| format!("outbox: {e:?}"))?
            else {
                continue;
            };
            let records = self.records(agent, &session, &header, &rows).await;
            if records.is_empty() {
                continue;
            }
            let token = self.service_token().await?;
            let resp = self
                .http
                .post(format!("{}/v1/sessions/{}/records", self.cfg.url, session))
                .bearer_auth(token)
                .json(&json!({"records": records}))
                .send()
                .await
                .map_err(|e| format!("ship: {e}"))?;
            let status = resp.status();
            let body: Value = resp.json().await.unwrap_or(Value::Null);
            match status.as_u16() {
                200 => {
                    let through = body["stored_through"].as_i64().unwrap_or(0);
                    self.store
                        .archive_trim(&session, through)
                        .await
                        .map_err(|e| format!("trim: {e:?}"))?;
                    progress = true;
                }
                409 if body["error"] == "sequence_gap" => {
                    // The archive is behind what this store still holds: it was restored, or a
                    // row was lost. Rows already trimmed can't be sent again.
                    tracing::error!(session_id = %session, expected = %body["expected"], first = rows[0].seq, "archive is missing records this store no longer holds");
                }
                400 => {
                    tracing::error!(session_id = %session, reason = %body["message"], "archive refused a record")
                }
                _ => return Err(format!("ship: status {status}: {}", body["message"])),
            }
        }
        Ok(progress)
    }

    /// Reads the lifecycle feed once and applies it: deletions, holds and drain.
    async fn apply_feed(
        &self,
        host: &Arc<Host>,
        agent: &Arc<Agent>,
        etag: &mut String,
    ) -> Result<(), String> {
        let token = self.service_token().await?;
        let mut req = self
            .http
            .get(format!("{}/v1/lifecycle", self.cfg.url))
            .query(&[
                ("pool", self.pool.as_str()),
                ("replica", self.replica.as_str()),
            ])
            .bearer_auth(token);
        if !etag.is_empty() {
            req = req.header("if-none-match", etag.as_str());
        }
        let resp = req.send().await.map_err(|e| format!("feed: {e}"))?;
        if resp.status() == reqwest::StatusCode::NOT_MODIFIED {
            return Ok(());
        }
        if !resp.status().is_success() {
            return Err(format!("feed: status {}", resp.status()));
        }
        let tag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let feed: Value = resp.json().await.map_err(|e| format!("feed: {e}"))?;
        let holds: Vec<ArchiveHold> = feed["holds"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|h| ArchiveHold {
                tenant_id: h["tenant"].as_str().unwrap_or("").to_owned(),
                scope: h["scope"].as_str().unwrap_or("").to_owned(),
                owner_user_id: h["owner"].as_str().unwrap_or("").to_owned(),
            })
            .filter(|h| {
                !h.tenant_id.is_empty()
                    && (h.scope == "tenant" || (h.scope == "owner" && !h.owner_user_id.is_empty()))
            })
            .collect();
        self.store
            .archive_set_holds(&holds)
            .await
            .map_err(|e| format!("holds: {e:?}"))?;
        self.draining.store(feed["drain"] == true, Ordering::SeqCst);
        let mut confirmed = Vec::new();
        let mut complete = true;
        for d in feed["deletions"].as_array().into_iter().flatten() {
            let (Some(id), Some(tenant), Some(scope)) =
                (d["id"].as_str(), d["tenant"].as_str(), d["scope"].as_str())
            else {
                continue;
            };
            match self
                .delete(
                    host,
                    agent,
                    tenant,
                    scope,
                    d["owner"].as_str().unwrap_or(""),
                    d["session"].as_str().unwrap_or(""),
                )
                .await
            {
                Ok(()) => confirmed.push(id.to_owned()),
                Err(e) => {
                    complete = false;
                    tracing::warn!(deletion = id, error = %e, "deletion not applied yet");
                }
            }
        }
        if !confirmed.is_empty() {
            let token = self.service_token().await?;
            let resp = self
                .http
                .post(format!("{}/v1/lifecycle/confirm", self.cfg.url))
                .bearer_auth(token)
                .json(&json!({"replica": self.replica, "deletions": confirmed}))
                .send()
                .await
                .map_err(|e| format!("confirm: {e}"))?;
            if !resp.status().is_success() {
                return Err(format!("confirm: status {}", resp.status()));
            }
        }
        // A feed applied only in part is read again whole next time.
        *etag = if complete { tag } else { String::new() };
        Ok(())
    }

    /// Deletes what one deletion covers, cancelling any running work first.
    async fn delete(
        &self,
        host: &Arc<Host>,
        agent: &Arc<Agent>,
        tenant: &str,
        scope: &str,
        owner: &str,
        session: &str,
    ) -> Result<(), String> {
        let matching = self
            .store
            .archive_matching(tenant, scope, owner, session)
            .await
            .map_err(|e| format!("{e:?}"))?;
        for (agent_id, id, owner) in matching {
            let scope = UserScope {
                tenant_id: tenant.to_owned(),
                agent_id: agent_id.clone(),
                user_id: owner,
            };
            for _ in 0..50 {
                if !self
                    .store
                    .archive_busy(tenant, &id)
                    .await
                    .map_err(|e| format!("{e:?}"))?
                {
                    break;
                }
                crate::tasks::end_all(host, agent, &scope, &id).await;
                if let Ok(running) = self
                    .store
                    .cancel(&scope, &id, &uuid::Uuid::new_v4().to_string())
                    .await
                {
                    host.scheduler.cancel(&running);
                    host.scheduler.wake();
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if self
                .store
                .archive_busy(tenant, &id)
                .await
                .map_err(|e| format!("{e:?}"))?
            {
                return Err(format!("{id} still has work running"));
            }
            self.store
                .archive_delete(tenant, &agent_id, &id)
                .await
                .map_err(|e| format!("{e:?}"))?;
        }
        Ok(())
    }

    /// While draining: once nothing waits to ship and nothing runs, says so, once.
    async fn check_drained(&self) -> Result<(), String> {
        // A replica of a shared store needs no drain: the others serve its sessions.
        if !self.draining.load(Ordering::SeqCst)
            || self.store.dialect() == agent_ti_store::Dialect::Postgres
        {
            self.drained.store(false, Ordering::SeqCst);
            self.drained_reported.store(false, Ordering::SeqCst);
            return Ok(());
        }
        let idle = self
            .store
            .archive_idle()
            .await
            .map_err(|e| format!("{e:?}"))?;
        let shipped = self.lag().await.0 == 0;
        self.drained.store(idle && shipped, Ordering::SeqCst);
        if idle && shipped && !self.drained_reported.load(Ordering::SeqCst) {
            let token = self.service_token().await?;
            let resp = self
                .http
                .post(format!(
                    "{}/v1/replicas/{}/{}/drained",
                    self.cfg.url, self.pool, self.replica
                ))
                .bearer_auth(token)
                .send()
                .await
                .map_err(|e| format!("drained: {e}"))?;
            if resp.status().is_success() {
                self.drained_reported.store(true, Ordering::SeqCst);
                tracing::info!(agent = %self.pool, replica = %self.replica, "drained into the archive");
            } else {
                return Err(format!("drained: status {}", resp.status()));
            }
        }
        Ok(())
    }

    /// Reads a detached session's messages with the person's own token, to start a session that
    /// continues it. Someone else's, or a deleted one, is `NotFound`.
    pub async fn continue_from(&self, bearer: &str, from: &str) -> Result<Vec<Message>, Continue> {
        let get = |path: String| {
            self.http
                .get(format!("{}/v1/me/sessions/{}{}", self.cfg.url, from, path))
                .bearer_auth(bearer)
                .send()
        };
        let head = get(String::new())
            .await
            .map_err(|e| Continue::Unavailable(e.to_string()))?;
        match head.status().as_u16() {
            200 => {}
            404 | 403 => return Err(Continue::NotFound),
            s => return Err(Continue::Unavailable(format!("status {s}"))),
        }
        let header: Value = head
            .json()
            .await
            .map_err(|e| Continue::Unavailable(e.to_string()))?;
        if let Some(by) = header["continued_by"].as_str().filter(|s| !s.is_empty()) {
            return Err(Continue::Continued(by.to_owned()));
        }
        let resp = get("/messages".into())
            .await
            .map_err(|e| Continue::Unavailable(e.to_string()))?;
        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(Continue::NotFound);
        }
        if !resp.status().is_success() {
            return Err(Continue::Unavailable(format!("status {}", resp.status())));
        }
        let body: Value = resp
            .json()
            .await
            .map_err(|e| Continue::Unavailable(e.to_string()))?;
        Ok(body["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|m| {
                let role = m["role"].as_str()?;
                matches!(role, "user" | "assistant")
                    .then(|| Message::text(role, m["text"].as_str().unwrap_or("")))
            })
            .collect())
    }
}

/// The contract's origin: the trigger and automation, nothing else a store keeps there.
fn origin(v: &Value) -> Value {
    let trigger = v["trigger"]
        .as_str()
        .filter(|t| ["user", "voice", "schedule", "event", "webhook", "agent"].contains(t))
        .unwrap_or("user");
    match v["automation"].as_str() {
        Some(a) if !a.is_empty() => json!({"trigger": trigger, "automation": a}),
        _ => json!({"trigger": trigger}),
    }
}

/// The replica a session's ID names, the one that created it. On a shared store the replica
/// shipping the record may be another one, and the archive checks the ID's.
fn creator<'a>(session: &'a str, fallback: &'a str) -> &'a str {
    let mut parts = session.splitn(3, '.');
    match (parts.next(), parts.next(), parts.next()) {
        (Some(_), Some(replica), Some(_)) if !replica.is_empty() => replica,
        _ => fallback,
    }
}

fn truncate_bytes(text: &str, max: usize) -> (&str, bool) {
    if text.len() <= max {
        return (text, false);
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    (&text[..end], true)
}

fn truncate_chars(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

/// Ships and applies the feed until the process ends.
pub async fn run(host: Arc<Host>, agent: Arc<Agent>) {
    let Some(archive) = agent.archive.clone() else {
        return;
    };
    match agent.store.archive_enable().await {
        Ok(true) => {
            tracing::info!(agent = %agent.name, "archive on: every existing session is numbered for shipping")
        }
        Ok(false) => {}
        Err(e) => {
            tracing::error!(agent = %agent.name, error = ?e, "archive outbox can't be turned on")
        }
    }
    let shipper = {
        let (archive, agent) = (archive.clone(), agent.clone());
        tokio::spawn(async move {
            let mut failures = 0u32;
            let shared = agent.store.dialect() == agent_ti_store::Dialect::Postgres;
            let mut lock: Option<agent_ti_store::ShipperLock> = None;
            loop {
                // On a shared store one replica ships at a time, so records go out once, in order.
                if shared {
                    if let Some(held) = lock.as_mut()
                        && !held.held().await
                    {
                        tracing::warn!(agent = %agent.name, "lost the archive shipping lock");
                        lock = None;
                    }
                    if lock.is_none() {
                        lock = agent.store.try_ship_lock().await.ok().flatten();
                        if lock.is_some() {
                            tracing::info!(agent = %agent.name, "this replica ships the shared store's archive");
                        }
                    }
                    if lock.is_none() {
                        tokio::time::sleep(Duration::from_secs(archive.cfg.feed_seconds)).await;
                        continue;
                    }
                }
                match archive.ship(&agent).await {
                    Ok(true) => {
                        failures = 0;
                        continue;
                    }
                    Ok(false) => failures = 0,
                    Err(e) => {
                        failures += 1;
                        if failures == 1 || failures.is_multiple_of(20) {
                            tracing::warn!(agent = %agent.name, error = %e, failures, "archive unavailable; sessions keep running");
                        }
                    }
                }
                let wait = if failures == 0 {
                    Duration::from_millis(500)
                } else {
                    Duration::from_millis(250 * 2u64.saturating_pow(failures.min(10)))
                        .min(Duration::from_secs(archive.cfg.retry_max_seconds))
                };
                tokio::select! {
                    _ = archive.wake.notified() => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        })
    };
    let mut etag = String::new();
    loop {
        if let Err(e) = archive.apply_feed(&host, &agent, &mut etag).await {
            tracing::warn!(agent = %agent.name, error = %e, "lifecycle feed unavailable; keeping what was applied");
        }
        if let Err(e) = archive.check_drained().await {
            tracing::warn!(agent = %agent.name, error = %e, "drain not reported yet");
        }
        tokio::time::sleep(Duration::from_secs(archive.cfg.feed_seconds)).await;
        if shipper.is_finished() {
            tracing::error!(agent = %agent.name, "archive shipper stopped");
            return;
        }
    }
}

/// A message's text as archived. The archive keeps no image and no file's text: a user
/// message's images and files become notes in its text, so the record still says what there was
/// (`contracts/sessions/`).
fn archived_text(msg: &Message) -> String {
    let notes: Vec<String> = msg
        .images
        .iter()
        .map(|i| crate::images::omitted(&i.mime_type))
        .collect();
    [
        agent_ti_core::with_files(&msg.content, &msg.files, true),
        notes.join(" "),
    ]
    .into_iter()
    .filter(|t| !t.is_empty())
    .collect::<Vec<_>>()
    .join("\n")
}

#[cfg(test)]
mod tests {
    use super::{archived_text, creator};
    use agent_ti_core::{ImageRef, Message};

    #[test]
    fn an_archived_message_counts_its_images_and_holds_none() {
        let photo = |id: &str| ImageRef {
            id: id.into(),
            mime_type: "image/jpeg".into(),
            data: Some("/9j/4AAQ".into()),
        };
        let msg = Message {
            images: vec![photo("a"), photo("b")],
            ..Message::text("user", "这是哪个水表?")
        };
        let text = archived_text(&msg);
        assert_eq!(
            text,
            "这是哪个水表?\n[image omitted: image/jpeg] [image omitted: image/jpeg]"
        );
        assert!(!text.contains("/9j/"));
        assert_eq!(archived_text(&Message::text("user", "hi")), "hi");
    }

    #[test]
    fn an_archived_tool_result_counts_its_picture_and_holds_none() {
        let msg = Message {
            images: vec![ImageRef {
                id: "shot".into(),
                mime_type: "image/png".into(),
                data: Some("iVBORw0KGgo".into()),
            }],
            ..Message::tool(
                "call_1",
                agent_ti_core::ToolOutcome::ok("{\"path\":\".browser/shot.png\"}"),
            )
        };
        let text = archived_text(&msg);
        assert_eq!(
            text,
            "{\"path\":\".browser/shot.png\"}\n[image omitted: image/png]"
        );
        assert!(!text.contains("iVBOR"));
    }

    #[test]
    fn an_archived_message_keeps_its_files_notes_and_none_of_their_text() {
        let msg = Message {
            files: vec![agent_ti_core::FileRef {
                upload_id: "upl_1".into(),
                name: "notes.md".into(),
                path: "uploads/notes.md".into(),
                mime_type: "text/markdown".into(),
                size: 3174,
                text: Some("# 会议纪要".into()),
                excerpt: false,
            }],
            ..Message::text("user", "看看")
        };
        let text = archived_text(&msg);
        assert_eq!(
            text,
            "看看\n\n[uploaded: notes.md, 3.1 KB, text/markdown → uploads/notes.md in your workspace]"
        );
        assert!(!text.contains("会议纪要"));
    }

    #[test]
    fn session_created_names_the_replica_in_the_id() {
        assert_eq!(
            creator("ti.agent-ti-0.5a55e05f", "agent-ti-1"),
            "agent-ti-0"
        );
        assert_eq!(creator("ti.agent-ti-1.7", "agent-ti-1"), "agent-ti-1");
        assert_eq!(creator("not-an-id", "agent-ti-1"), "agent-ti-1");
    }
}
