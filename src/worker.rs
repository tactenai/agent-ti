//! The scheduler, in memory and spanning every agent's store, and the session worker: the
//! model/tool loop with each external call journaled as a step.
use crate::{
    adapters,
    agents::{Agent, ToolEntry},
    compaction,
    server::Host,
};
use agent_ti_core::*;
use agent_ti_plugin_sdk::{RequestContext, RunInfo};
use agent_ti_store::*;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Notify, task::JoinSet};
use tokio_util::sync::CancellationToken;

/// Running work, counted for the process, tenant and user limits, and the cancellation token of
/// each running command.
#[derive(Default)]
struct Running {
    total: usize,
    tenants: HashMap<String, usize>,
    users: HashMap<(String, String, String), usize>,
    /// Round-robin position of each tenant; not stored, so fairness starts afresh after a restart.
    served: HashMap<String, u64>,
    tick: u64,
    tokens: HashMap<String, CancellationToken>,
    session_tools: HashMap<(String, String, String), usize>,
    /// Background children's runs per user (`maxBackgroundRunsPerUser`).
    background: HashMap<(String, String, String), usize>,
    /// Each running command's agent, so one agent's runs can be stopped alone.
    agents: HashMap<String, String>,
    /// Runs stopped because this replica's lease may have lapsed: another replica continues
    /// them, so they end without writing anything.
    abandoned: std::collections::HashSet<String>,
    /// Agents whose lease lapsed: nothing new starts until a heartbeat gets through again.
    fenced: std::collections::HashSet<String>,
    /// The command being claimed: it may be this replica's in the store before it's in `tokens`.
    claiming: Option<String>,
}
/// How a command counts against run limits: a foreground child's holds none (its parent's run
/// does); a background child's counts toward process capacity and its owner's background runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Lease {
    Run,
    Foreground,
    Background,
}
fn lease(child: Option<&serde_json::Value>) -> Lease {
    match child {
        None => Lease::Run,
        Some(spec) if spec.get("task").is_some() => Lease::Background,
        Some(_) => Lease::Foreground,
    }
}
#[derive(Default)]
pub struct Scheduler {
    wake: Notify,
    running: Mutex<Running>,
}
impl Scheduler {
    /// New work was admitted or a run ended.
    /// Runs in progress, for metrics.
    pub fn active(&self) -> usize {
        self.running.lock().unwrap().total
    }
    pub fn wake(&self) {
        self.wake.notify_one();
    }
    pub fn set_running_tools(&self, agent: &str, tenant: &str, session: &str, count: usize) {
        let mut r = self.running.lock().unwrap();
        let key = (agent.to_string(), tenant.to_string(), session.to_string());
        if count == 0 {
            r.session_tools.remove(&key);
        } else {
            r.session_tools.insert(key, count);
        }
    }
    pub fn is_running_tools(&self, agent: &str, tenant: &str, session: &str) -> bool {
        let r = self.running.lock().unwrap();
        r.session_tools
            .get(&(agent.to_string(), tenant.to_string(), session.to_string()))
            .copied()
            .unwrap_or(0)
            > 0
    }
    /// Signals running commands whose cancel flag was just committed.
    pub fn cancel(&self, commands: &[String]) {
        let running = self.running.lock().unwrap();
        for command in commands {
            if let Some(token) = running.tokens.get(command) {
                token.cancel();
            }
        }
    }
    /// Stops every run of `agent` without a terminal write, and starts none until
    /// [`unfence`](Self::unfence). Returns how many were stopped.
    pub fn fence(&self, agent: &str) -> usize {
        let mut r = self.running.lock().unwrap();
        r.fenced.insert(agent.to_owned());
        let commands: Vec<String> = r
            .agents
            .iter()
            .filter(|(_, a)| a.as_str() == agent)
            .map(|(c, _)| c.clone())
            .collect();
        for command in &commands {
            r.abandoned.insert(command.clone());
            if let Some(token) = r.tokens.get(command) {
                token.cancel();
            }
        }
        commands.len()
    }
    pub fn unfence(&self, agent: &str) {
        self.running.lock().unwrap().fenced.remove(agent);
        self.wake();
    }
    fn is_fenced(&self, agent: &str) -> bool {
        self.running.lock().unwrap().fenced.contains(agent)
    }
    fn set_claiming(&self, command: Option<&str>) {
        self.running.lock().unwrap().claiming = command.map(str::to_owned);
    }
    /// The commands `agent` is running here, and the one being claimed.
    fn live(&self, agent: &str) -> Vec<String> {
        let r = self.running.lock().unwrap();
        r.agents
            .iter()
            .filter(|(_, a)| a.as_str() == agent)
            .map(|(c, _)| c.clone())
            .chain(r.claiming.clone())
            .collect()
    }
    fn is_abandoned(&self, command: &str) -> bool {
        self.running.lock().unwrap().abandoned.contains(command)
    }
    fn release(&self, agent: &str, w: &Work) {
        let mut r = self.running.lock().unwrap();
        r.agents.remove(&w.command_id);
        r.abandoned.remove(&w.command_id);
        let user = (
            agent.to_owned(),
            w.scope.tenant_id.clone(),
            w.scope.user_id.clone(),
        );
        if lease(w.child.as_ref()) == Lease::Background {
            r.total -= 1;
            *r.background.get_mut(&user).unwrap() -= 1;
        }
        // A foreground child's run holds no slot: its parent's does, as agent-pi's `RunTracker`.
        if w.child.is_none() {
            r.total -= 1;
            *r.tenants.get_mut(&w.scope.tenant_id).unwrap() -= 1;
            *r.users
                .get_mut(&(
                    agent.to_owned(),
                    w.scope.tenant_id.clone(),
                    w.scope.user_id.clone(),
                ))
                .unwrap() -= 1;
        }
        r.tokens.remove(&w.command_id);
        r.session_tools.remove(&(
            agent.to_string(),
            w.scope.tenant_id.clone(),
            w.session_id.clone(),
        ));
        drop(r);
        self.wake();
    }
}

fn is_child_tool(name: &str) -> bool {
    name == crate::agents::EXPERT_TOOL || name.starts_with(crate::agents::SUBAGENT_PREFIX)
}
pub(crate) fn error(e: StoreError) -> ExecutionError {
    match e {
        StoreError::Conflict => ExecutionError::Denied,
        _ => ExecutionError::Unavailable,
    }
}
/// Why a run failed, for the person who asked: what happened, and what to do about it.
fn failure_reason(e: &ExecutionError) -> &'static str {
    match e {
        ExecutionError::KeyRejected => {
            "The model service refused this deployment's API key, so this can't be answered. An administrator needs to check the model key."
        }
        ExecutionError::QuotaExceeded => {
            "This deployment's model quota is used up, so this can't be answered until it resets or an administrator raises it."
        }
        ExecutionError::ImageRefused => {
            "The model couldn't read an image in this message. Send it again without the image, or with another one."
        }
        ExecutionError::ContextOverflow | ExecutionError::ContextLimit => {
            "This conversation is too long for the model. Start a new conversation."
        }
        _ => "The model didn't answer. Try again in a moment.",
    }
}
/// Why a run failed whose own data the store refused.
const UNSAVEABLE: &str =
    "This message couldn't be saved, so it has no answer. Other messages aren't affected.";
fn first_sentence(text: &str) -> String {
    let limit = text.char_indices().nth(200).map_or(text.len(), |(i, _)| i);
    let slice = &text[..limit];
    let end = slice
        .find(['.', '!', '?', '。', '！', '？'])
        .map_or(limit, |i| {
            let mut char_indices = slice[i..].char_indices();
            let punc_len = char_indices.next().map_or(1, |(_, c)| c.len_utf8());
            i + punc_len
        });
    slice[..end]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

struct Journal {
    host: Arc<Host>,
    agent: Arc<Agent>,
    work: Work,
    model_index: AtomicUsize,
    tools: Arc<RwLock<Vec<Arc<crate::agents::OfferedTool>>>>,
    streamed: Arc<Mutex<Streamed>>,
    /// Ahead of every step ID of this run's generation (`generation_prefix`).
    prefix: String,
    /// The profile's, or a child's own.
    thinking_level: String,
    /// The tenant's customization this turn pinned, which cuts every tool offered.
    config: Option<Arc<crate::tenant_config::TenantConfig>>,
    /// The person turned memory off for this session, so no memory tool runs.
    memory_off: bool,
    /// A simulated run, which a tenant's checks are told.
    test: bool,
    /// A child's run, whose answer goes to its parent.
    child: bool,
    /// A voice call, where only some of a tenant's checks run.
    in_call: bool,
    /// The person sees nothing the model writes before the tenant's checks passed it.
    hold: bool,
    /// The run's answers so far, and how many a tenant's check sent back.
    answers: AtomicUsize,
    revisions: AtomicUsize,
}
/// How often a tenant's checks may send a turn's answer back.
const REVISIONS: usize = 2;
/// The current model message: its ID, and the text streamed of it so far.
#[derive(Default)]
struct Streamed {
    message_id: Option<String>,
    text: String,
}
/// Publishes one model message's deltas to the hub, from memory.
struct LiveText<'a> {
    journal: &'a Journal,
    message_id: String,
    /// UTF-16 code units sent so far, as JavaScript clients count them.
    offset: usize,
    thinking: bool,
    started: Instant,
    first: bool,
}
impl LiveText<'_> {
    fn first_token(&mut self) {
        if std::mem::take(&mut self.first) {
            self.journal.host.metrics.observe(
                "agent_ti_first_token_seconds",
                &[("agent", &self.journal.agent.name)],
                self.started.elapsed(),
            );
        }
    }
}
impl adapters::DeltaSink for LiveText<'_> {
    fn text(&mut self, text: &str) {
        self.first_token();
        if self.journal.hold {
            return;
        }
        let w = &self.journal.work;
        let payload = json!({"type":"text.delta","turnId":w.turn_id,"messageId":self.message_id,"generationId":format!("{}:{}",w.command_id,w.attempt),"offset":self.offset,"text":text});
        self.offset += text.encode_utf16().count();
        self.journal.streamed.lock().unwrap().text.push_str(text);
        self.journal.agent.hub.delta(&w.session_id, payload);
    }
    fn thinking(&mut self, text: &str) {
        self.first_token();
        if self.thinking && !self.journal.hold {
            let w = &self.journal.work;
            self.journal.agent.hub.delta(
                &w.session_id,
                json!({"type":"thinking.delta","turnId":w.turn_id,"text":text}),
            );
        }
    }
    fn retry(&mut self, attempt: u32, at: u64, error: &str) {
        let w = &self.journal.work;
        self.journal.agent.hub.delta(
            &w.session_id,
            json!({"type":"retry","attempt":attempt,"at":at,"error":error}),
        );
    }
}
/// `memo` for one plugin's hook, journaled as a step of the run.
struct Memo<'a> {
    journal: &'a Journal,
    plugin: &'a str,
}
impl RequestContext for Memo<'_> {
    fn user_id(&self) -> &str {
        &self.journal.work.scope.user_id
    }
    fn tenant_id(&self) -> &str {
        &self.journal.work.scope.tenant_id
    }
    fn memo<'a>(
        &'a self,
        name: &'a str,
        compute: Box<dyn FnOnce() -> Value + Send + 'a>,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            let j = self.journal;
            let id = format!("{}memo:{}:{name}", j.prefix, self.plugin);
            let op = Operation {
                id: id.clone(),
                kind: "memo".into(),
                input: json!({}),
                unsafe_effect: false,
                event: None,
            };
            match j
                .agent
                .store
                .prepare(&j.work, op)
                .await
                .map_err(|e| format!("{e:?}"))?
            {
                Prepared::Recorded(value) => Ok(value),
                _ => {
                    let value = compute();
                    j.agent
                        .store
                        .record(&j.work, &id, value.clone(), None)
                        .await
                        .map_err(|e| format!("{e:?}"))?;
                    Ok(value)
                }
            }
        })
    }
}
impl ModelPort for Journal {
    fn generate<'a>(
        &'a self,
        request: ModelRequest,
    ) -> BoxFuture<'a, Result<ModelReply, ExecutionError>> {
        Box::pin(async move {
            let index = self.model_index.fetch_add(1, Ordering::SeqCst);
            let id = format!("{}model:{index}", self.prefix);
            let message_id = format!("{}:{index}", self.work.command_id);
            *self.streamed.lock().unwrap() = Streamed {
                message_id: Some(message_id.clone()),
                text: String::new(),
            };
            // The step's digest covers the request before plugins add their per-request messages.
            let input =
                serde_json::to_value(&request).map_err(|_| ExecutionError::InvalidResponse)?;
            let op = Operation {
                id: id.clone(),
                kind: "model".into(),
                input,
                unsafe_effect: false,
                event: None,
            };
            if let Prepared::Recorded(result) = self
                .agent
                .store
                .prepare(&self.work, op)
                .await
                .map_err(error)?
            {
                return serde_json::from_value(result).map_err(|_| ExecutionError::InvalidResponse);
            }
            let mut request = request;
            for plugin in &self.agent.plugins {
                let ctx = Memo {
                    journal: self,
                    plugin: plugin.name(),
                };
                let limit = self.hook_limit();
                request.messages = crate::plugins::within(limit, "before_model_request", plugin.before_model_request(request.messages, &ctx)).await.map_err(|e| {
                    tracing::error!(agent = %self.agent.name, plugin = plugin.name(), error = %e, "before_model_request failed");
                    ExecutionError::Denied
                })?;
            }
            let profile = &self.agent.config.profiles[&self.work.profile];
            let config = &self.agent.config.models[&request.model];
            let run_token = model_token(&self.agent, config, &self.work).await;
            let call = adapters::ModelCall {
                config,
                agent: &self.agent.name,
                thinking_level: &self.thinking_level,
                timeout: Duration::from_millis(self.agent.config.durable.stream_timeout_ms),
                run_token: run_token.as_deref(),
                retry: &self.agent.config.durable.retry,
                cache_retention: self.agent.config.durable.cache_retention.as_deref(),
            };
            let mut live = LiveText {
                journal: self,
                message_id: message_id.clone(),
                offset: 0,
                thinking: profile.thinking_events,
                started: Instant::now(),
                first: true,
            };
            let reply =
                adapters::model(&self.host.client, call, &self.work, request, &mut live).await?;
            for plugin in &self.agent.plugins {
                let ctx = Memo {
                    journal: self,
                    plugin: plugin.name(),
                };
                let observed = crate::plugins::within(
                    self.hook_limit(),
                    "after_model_response",
                    plugin.after_model_response(&reply.message, &ctx),
                )
                .await;
                if let Err(e) = observed {
                    tracing::warn!(agent = %self.agent.name, plugin = plugin.name(), error = %e, "after_model_response failed");
                }
            }
            let value =
                serde_json::to_value(&reply).map_err(|_| ExecutionError::InvalidResponse)?;
            // Text before tool calls ends its own message; the final one ends with the run.
            let text = &reply.message.content;
            let said = !reply.message.tool_calls.is_empty() && !text.is_empty();
            let end = (said && !self.holds()).then(|| {
                json!({"type":"message.end","turnId":self.work.turn_id,"messageId":message_id,"text":text,"stopReason":"toolUse","utf16Length":text.encode_utf16().count()})
            });
            self.agent
                .store
                .record_spent(
                    &self.work,
                    &id,
                    value,
                    end,
                    (reply.input_tokens, reply.output_tokens),
                )
                .await
                .map_err(error)?;
            for (kind, tokens) in [
                ("input", reply.input_tokens),
                ("output", reply.output_tokens),
            ] {
                self.host.metrics.add(
                    "agent_ti_tokens_total",
                    &[("agent", &self.agent.name), ("kind", kind)],
                    tokens,
                );
            }
            Ok(reply)
        })
    }
}
impl Journal {
    fn hook_limit(&self) -> Duration {
        Duration::from_millis(self.host.config.limits.hook_timeout_ms)
    }
    /// Which server a tool's latency counts under.
    fn server_of<'t>(&'t self, tool: &'t ToolEntry) -> &'t str {
        if let Some(conn) = &tool.connector {
            return &conn.connector_name;
        }
        self.agent
            .config
            .mcp_servers
            .get(tool.server)
            .map_or("agent", |server| server.name.as_str())
    }
    /// The plugins' `before_tool_call`, in order: why the call is refused, if it is.
    async fn platform_checks(&self, call: &mut ToolCall) -> Option<String> {
        for plugin in &self.agent.plugins {
            let ctx = Memo {
                journal: self,
                plugin: plugin.name(),
            };
            let decision = crate::plugins::within(
                self.hook_limit(),
                "before_tool_call",
                plugin.before_tool_call(call, &ctx),
            )
            .await
            // A security hook that can't answer refuses.
            .unwrap_or_else(|e| {
                tracing::error!(agent = %self.agent.name, plugin = plugin.name(), error = %e, "before_tool_call failed; refusing the call");
                Some(agent_ti_plugin_sdk::ToolCallDecision::Block(format!(
                    "{} refused this call: its check failed.",
                    plugin.name()
                )))
            });
            match decision {
                Some(agent_ti_plugin_sdk::ToolCallDecision::Block(reason)) => return Some(reason),
                Some(agent_ti_plugin_sdk::ToolCallDecision::Arguments(new)) => {
                    call.arguments = new;
                }
                None => {}
            }
        }
        None
    }
    /// The tenant's own checks on a call to a tool someone owns (`crate::tenant_hooks`): why it's
    /// refused, if it is. The harness's own tools have no owner, and no tenant's check.
    async fn tenant_checks(
        &self,
        step: &str,
        tool: &ToolEntry,
        call: &mut ToolCall,
    ) -> Option<String> {
        let owner = tool.owner.as_deref()?;
        let config = crate::tenant_hooks::config_of(&self.agent, &self.config)?;
        if config.hooks == crate::tenant_hooks::Bindings::Unknown {
            return Some(crate::tenant_hooks::UNKNOWN.into());
        }
        let hooks = self.hooks(config);
        let name = format!("{owner}:{}", tool.mcp_name);
        match hooks.tool_call(step, &name, &call.arguments).await {
            crate::tenant_hooks::ToolVerdict::Stop(reason) => Some(reason),
            crate::tenant_hooks::ToolVerdict::Go(None) => None,
            // What a tenant changed can't undo a platform rule, so the platform looks again.
            crate::tenant_hooks::ToolVerdict::Go(Some(new)) => {
                call.arguments = new;
                self.platform_checks(call).await
            }
        }
    }
    fn hooks<'a>(
        &'a self,
        config: &'a crate::tenant_config::TenantConfig,
    ) -> crate::tenant_hooks::Hooks<'a> {
        crate::tenant_hooks::Hooks {
            host: &self.host,
            agent: &self.agent,
            config,
            scope: &self.work.scope,
            session_id: &self.work.session_id,
            turn_id: &self.work.turn_id,
            traceparent: self.work.traceparent.as_deref(),
            test: self.test,
        }
    }
    /// The plugins' `on_final_answer`, in order: a correction for the model, if one has it.
    async fn platform_answer(&self, answer: &Message) -> Result<Option<String>, ExecutionError> {
        for plugin in &self.agent.plugins {
            let ctx = Memo {
                journal: self,
                plugin: plugin.name(),
            };
            match crate::plugins::within(
                self.hook_limit(),
                "on_final_answer",
                plugin.on_final_answer(answer, &ctx),
            )
            .await
            {
                Ok(None) => {}
                Ok(correction) => return Ok(correction),
                Err(e) => {
                    tracing::error!(agent = %self.agent.name, plugin = plugin.name(), error = %e, "on_final_answer failed");
                    return Err(ExecutionError::Denied);
                }
            }
        }
        Ok(None)
    }
    /// The platform's checks and the tenant's on one answer, and whether a tenant's sent it back.
    async fn judge(
        &self,
        step: &str,
        answer: &Message,
        tenant: Option<&crate::tenant_config::TenantConfig>,
        last: bool,
    ) -> Result<(FinalAnswer, bool), ExecutionError> {
        use crate::tenant_hooks::{Answer, AnswerVerdict};
        if let Some(correction) = self.platform_answer(answer).await? {
            return Ok((FinalAnswer::Continue { correction }, false));
        }
        let Some(config) = tenant else {
            return Ok((FinalAnswer::Keep, false));
        };
        let left = REVISIONS.saturating_sub(self.revisions.load(Ordering::SeqCst));
        let verdict = self
            .hooks(config)
            .answer(Answer {
                step,
                text: &answer.content,
                shown: !self.hold,
                revisions_left: if last { 0 } else { left },
                in_call: self.in_call,
            })
            .await;
        Ok(match verdict {
            AnswerVerdict::Keep => (FinalAnswer::Keep, false),
            AnswerVerdict::Revise(correction) => (FinalAnswer::Continue { correction }, true),
            AnswerVerdict::Unchecked { text, source } => {
                (FinalAnswer::Replace { text, source }, false)
            }
            // What a tenant wrote can't undo a platform rule, so the platform looks again.
            AnswerVerdict::Replace { text, source } => {
                match self
                    .platform_answer(&Message::text("assistant", &text))
                    .await?
                {
                    Some(correction) => (FinalAnswer::Continue { correction }, false),
                    None => (FinalAnswer::Replace { text, source }, false),
                }
            }
        })
    }
    /// Shows an answer that was held, whole.
    fn release(&self, text: &str) {
        let w = &self.work;
        let message_id = {
            let mut streamed = self.streamed.lock().unwrap();
            streamed.text = text.to_owned();
            streamed.message_id.clone()
        };
        self.agent.hub.delta(&w.session_id, json!({"type":"text.delta","turnId":w.turn_id,"messageId":message_id,"generationId":format!("{}:{}",w.command_id,w.attempt),"offset":0,"text":text}));
    }
    /// Runs a tool of the catalog: a plugin's, a tenant connector's or an MCP server's.
    async fn call_entry(&self, step: &str, tool: &ToolEntry, mut arguments: Value) -> ToolOutcome {
        if let Some(ref handler) = tool.handler {
            let w = &self.work;
            let call = json!([w.session_id, w.turn_id, step]);
            let ctx = agent_ti_plugin_sdk::ToolContext {
                agent: self.agent.name.clone(),
                tenant_id: w.scope.tenant_id.clone(),
                user_id: w.scope.user_id.clone(),
                session_id: w.session_id.clone(),
                turn_id: w.turn_id.clone(),
                call_id: agent_ti_store::digest(&call),
            };
            return (handler)(ctx, arguments).await;
        }
        if let Some(ref conn) = tool.connector {
            if conn.tenant_id != self.work.scope.tenant_id {
                return ToolOutcome::error(format!(
                    "Tool {} belongs to another tenant.",
                    tool.name
                ));
            }
            let Some(ref tc) = self.agent.tenant_connectors else {
                return ToolOutcome::error("Tenant connectors are not configured.");
            };
            let grant_token = match self.grant_token(&tool.name).await {
                Ok(token) => token,
                Err(outcome) => return outcome,
            };
            let srv = tc.server(&conn.connector_name, &conn.connector_id, 30_000);
            return adapters::CALL_HEADERS
                .scope(
                    self.call_headers(),
                    adapters::mcp_call(
                        &self.host.client,
                        &srv,
                        &tool.mcp_name,
                        arguments,
                        Some(&grant_token),
                        None,
                    ),
                )
                .await;
        }
        let Some(server) = self.agent.config.mcp_servers.get(tool.server) else {
            return ToolOutcome::error(format!("Tool {} not found", tool.name));
        };
        let grant_token = if let agent_ti_config::McpAuth::Grant { .. } = &server.auth {
            match self.grant_token(&tool.name).await {
                Ok(token) => Some(token),
                Err(outcome) => return outcome,
            }
        } else {
            None
        };
        crate::arguments::scope_request_id(
            &tool.mcp_name,
            &tool.schema,
            &self.work.session_id,
            &mut arguments,
        );
        let meta = if server.agent_context {
            let mut m = json!({ "turn": self.work.turn_id });
            if let Some(ref tp) = self.work.traceparent {
                m["traceparent"] = json!(tp);
            }
            Some(m)
        } else {
            None
        };
        adapters::CALL_HEADERS
            .scope(
                self.call_headers(),
                adapters::mcp_call(
                    &self.host.client,
                    server,
                    &tool.mcp_name,
                    arguments,
                    grant_token.as_deref(),
                    meta,
                ),
            )
            .await
    }
    fn call_headers(&self) -> Vec<(&'static str, String)> {
        let mut headers = vec![
            ("X-Session-ID", self.work.session_id.clone()),
            ("X-Turn-ID", self.work.turn_id.clone()),
        ];
        if let Some(ref trace) = self.work.traceparent {
            headers.push(("traceparent", trace.clone()));
        }
        headers
    }
    async fn grant_token(&self, tool: &str) -> Result<String, ToolOutcome> {
        let Some(ref broker) = self.agent.grants else {
            return Err(ToolOutcome::error(format!(
                "{tool} needs an agent grant, and this agent has none configured."
            )));
        };
        broker
            .token(&self.agent.store, &self.work.session_id)
            .await
            .map_err(|e| match e {
                crate::grants::GrantError::Stopped => ToolOutcome::error(
                    "The agent's access was stopped; end this task and tell the user.",
                ),
                crate::grants::GrantError::Expired => ToolOutcome::error(
                    "The agent's access has expired; ask the user to send a message to renew it.",
                ),
                crate::grants::GrantError::Unavailable(e) => {
                    ToolOutcome::error(format!("the auth service is unavailable: {e}"))
                }
                crate::grants::GrantError::Refused(code) => ToolOutcome::error(format!(
                    "The person can't give this agent access now ({code}); stop and tell them."
                )),
            })
    }
    async fn execute_load_skill(&self, call: &ToolCall) -> ToolOutcome {
        let name = match call.arguments.get("name").and_then(Value::as_str) {
            Some(n) if !n.is_empty() => n,
            _ => {
                return ToolOutcome::error(
                    "load_skill requires a non-empty string `name` parameter.",
                );
            }
        };
        let file = call.arguments.get("file").and_then(Value::as_str);

        let skills = match self.agent.turn_pins.get(&self.work.session_id).await {
            Some(s) => s,
            None => {
                if let Some(ref ts) = self.agent.tenant_skills {
                    ts.for_tenant(Some(&self.work.scope.tenant_id)).await
                } else {
                    Arc::new(self.agent.config.skills.clone())
                }
            }
        };

        let skill = match skills.iter().find(|s| s.name == name) {
            Some(s) => s,
            None => {
                let available = skills
                    .iter()
                    .map(|s| s.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                let list = if available.is_empty() {
                    "none"
                } else {
                    &available
                };
                return ToolOutcome::error(format!("Unknown skill {name:?}. Available: {list}"));
            }
        };

        if let Some(f) = file {
            return match agent_ti_config::read_skill_file(skill, f) {
                Ok(text) => ToolOutcome::ok(text),
                Err(e) => ToolOutcome::error(e),
            };
        }

        let tenant = &self.work.scope.tenant_id;
        let matched_names = self.agent.match_tools(&skill.tools, tenant).await;
        let profile = &self.agent.config.profiles[&self.work.profile];
        let pinned = self.agent.pinned_tools(tenant, profile).await;
        let policy = agent_ti_store::ActivationPolicy {
            pinned,
            max_active: profile.max_active_tools as usize,
        };

        if let Err(e) = self
            .agent
            .store
            .activate_skill(
                &self.work.scope,
                &self.work.session_id,
                &skill.name,
                &matched_names,
                &policy,
            )
            .await
        {
            return ToolOutcome::error(format!("Failed to activate skill: {e:?}"));
        }

        let active = self
            .agent
            .store
            .get_session_tools(&self.work.scope, &self.work.session_id)
            .await
            .unwrap_or_default();
        *self.tools.write().unwrap() = self
            .agent
            .offered(
                &self.work.scope.tenant_id,
                profile,
                &active.offered,
                self.config.as_deref(),
            )
            .await;

        // A tool the tenant turned off is activated with the skill, and never offered.
        let matched_names: Vec<String> = {
            let offered = self.tools.read().unwrap();
            matched_names
                .into_iter()
                .filter(|n| offered.iter().any(|t| &t.name == n))
                .collect()
        };
        let footer = if matched_names.is_empty() && !skill.tools.is_empty() {
            "\n\n(The tools this skill uses are unavailable right now; they are enabled automatically once their server connects.)".to_string()
        } else if !matched_names.is_empty() {
            format!(
                "\n\nTools enabled for this skill: {}",
                matched_names.join(", ")
            )
        } else {
            String::new()
        };

        let files_appendix = if !skill.files.is_empty() {
            let file_names = skill.files.keys().cloned().collect::<Vec<_>>();
            format!(
                "\n\nReference files (read one with load_skill and file): {}",
                file_names.join(", ")
            )
        } else {
            String::new()
        };

        ToolOutcome::ok(format!("{}{footer}{files_appendix}", skill.body))
    }

    async fn execute_search_tools(&self, call: &ToolCall) -> ToolOutcome {
        let query = match call.arguments.get("query").and_then(Value::as_str) {
            Some(q) if !q.is_empty() => q,
            _ => {
                return ToolOutcome::error(
                    "search_tools requires a non-empty string `query` parameter.",
                );
            }
        };
        let limit = call
            .arguments
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(5)
            .clamp(1, 20) as usize;

        let hits = self
            .agent
            .search_tools(
                query,
                limit,
                &self.work.scope.tenant_id,
                &self.agent.config.profiles[&self.work.profile],
                self.config.as_deref(),
            )
            .await;
        if hits.is_empty() {
            return ToolOutcome::ok("No tools matched. Try other words.");
        }

        let names: Vec<String> = hits.iter().map(|h| h.tool.name.clone()).collect();
        let lines: Vec<String> = hits
            .iter()
            .map(|h| format!("- {}: {}", h.tool.name, first_sentence(&h.tool.description)))
            .collect();
        let reply_text = format!(
            "Enabled these tools; call them directly:\n{}",
            lines.join("\n")
        );

        let tenant = &self.work.scope.tenant_id;
        let profile = &self.agent.config.profiles[&self.work.profile];
        let pinned = self.agent.pinned_tools(tenant, profile).await;
        let policy = agent_ti_store::ActivationPolicy {
            pinned,
            max_active: profile.max_active_tools as usize,
        };

        if let Err(e) = self
            .agent
            .store
            .activate_tools(&self.work.scope, &self.work.session_id, &names, &policy)
            .await
        {
            return ToolOutcome::error(format!("Failed to activate tools: {e:?}"));
        }

        let active = self
            .agent
            .store
            .get_session_tools(&self.work.scope, &self.work.session_id)
            .await
            .unwrap_or_default();
        *self.tools.write().unwrap() = self
            .agent
            .offered(
                &self.work.scope.tenant_id,
                profile,
                &active.offered,
                self.config.as_deref(),
            )
            .await;

        ToolOutcome::ok(reply_text)
    }
}

impl ToolPort for Journal {
    fn invoke<'a>(&'a self, call: ToolCall) -> BoxFuture<'a, Result<ToolOutcome, ExecutionError>> {
        Box::pin(async move {
            let tool = self
                .tools
                .read()
                .unwrap()
                .iter()
                .find(|t| t.name == call.name)
                .cloned();
            // Model call IDs repeat across rounds with some providers, so the step ID names the round.
            let round = self.model_index.load(Ordering::SeqCst).saturating_sub(1);
            let id = format!("{}tool:{round}:{}", self.prefix, call.id);
            let call_id = call.id.clone();
            let call_name = call.name.clone();
            let turn_id = self.work.turn_id.clone();
            let finished = move |o: &ToolOutcome| {
                Some(
                    json!({"type":"tool.finished","turnId":turn_id,"callId":call_id,"name":call_name,"isError":o.is_error}),
                )
            };
            // A child's tool is safe to rerun: it finds the same child and the same submission.
            let unsafe_effect = tool.as_ref().is_some_and(|t| {
                t.name != "load_skill"
                    && t.name != "search_tools"
                    && !is_child_tool(&t.name)
                    && !crate::tasks::is_task_tool(&t.name)
            });
            let op = Operation {
                id: id.clone(),
                kind: "tool".into(),
                input: serde_json::to_value(&call).map_err(|_| ExecutionError::InvalidResponse)?,
                unsafe_effect,
                event: Some(
                    json!({"type":"tool.started","turnId":self.work.turn_id,"callId":call.id,"name":call.name}),
                ),
            };
            let outcome = match self
                .agent
                .store
                .prepare(&self.work, op)
                .await
                .map_err(error)?
            {
                Prepared::Recorded(result) => {
                    return serde_json::from_value(result)
                        .map_err(|_| ExecutionError::InvalidResponse);
                }
                Prepared::Interrupted => ToolOutcome::error(
                    "interrupted: this call was cut off by a restart and was not repeated. It may or may not have taken effect; check before trying again.",
                ),
                Prepared::Run => 'run: {
                    self.host.scheduler.set_running_tools(
                        &self.agent.name,
                        &self.work.scope.tenant_id,
                        &self.work.session_id,
                        1,
                    );
                    // memory_context is the harness's alone, and a session with memory off calls
                    // no memory tool; neither reaches the gateway.
                    let memory_refusal = if call.name == crate::memory::CONTEXT_TOOL {
                        Some(
                            "memory_context is read by the harness, not called by the model; search with memory_search.",
                        )
                    } else if self.memory_off && crate::memory::is_memory_tool(&call.name) {
                        Some(
                            "memory_off: the user turned memory off for this conversation; don't save, search or use memory in it.",
                        )
                    } else {
                        None
                    };
                    if let Some(reason) = memory_refusal {
                        let outcome = ToolOutcome::error(reason);
                        self.agent
                            .store
                            .record(
                                &self.work,
                                &id,
                                serde_json::to_value(&outcome).unwrap(),
                                finished(&outcome),
                            )
                            .await
                            .map_err(error)?;
                        return Ok(outcome);
                    }
                    let mut call = call;
                    // Before any check, so the checks read what the tool would get.
                    if let Some(tool) = &tool
                        && !tool.validator.is_valid(&call.arguments)
                        && crate::arguments::unquote(&tool.schema, &mut call.arguments)
                    {
                        tracing::info!(agent = %self.agent.name, tool = %call.name, "the model quoted a nested argument; read as JSON");
                    }
                    if let Some(reason) = self.platform_checks(&mut call).await {
                        break 'run ToolOutcome::error(reason);
                    }
                    let Some(tool) = tool else {
                        let outcome = ToolOutcome::error(format!(
                            "Unknown tool {:?}. Use one of the tools offered.",
                            call.name
                        ));
                        self.agent
                            .store
                            .record(
                                &self.work,
                                &id,
                                serde_json::to_value(&outcome).unwrap(),
                                finished(&outcome),
                            )
                            .await
                            .map_err(error)?;
                        return Ok(outcome);
                    };
                    if let Some(reason) = self.tenant_checks(&id, &tool, &mut call).await {
                        break 'run ToolOutcome::error(reason);
                    }
                    if !tool.validator.is_valid(&call.arguments) {
                        let problems: Vec<String> = tool
                            .validator
                            .iter_errors(&call.arguments)
                            .take(5)
                            .map(|e| e.to_string())
                            .collect();
                        let outcome = ToolOutcome::error(format!(
                            "Invalid arguments for {}: {}",
                            call.name,
                            problems.join("; ")
                        ));
                        self.agent
                            .store
                            .record(
                                &self.work,
                                &id,
                                serde_json::to_value(&outcome).unwrap(),
                                finished(&outcome),
                            )
                            .await
                            .map_err(error)?;
                        return Ok(outcome);
                    }
                    let tool_started = Instant::now();
                    let mut outcome = if tool.name == "load_skill" {
                        self.execute_load_skill(&call).await
                    } else if tool.name == "search_tools" {
                        self.execute_search_tools(&call).await
                    } else if crate::tasks::is_task_tool(&tool.name) && tool.handler.is_none() {
                        crate::tasks::run_tool(&self.host, &self.agent, &self.work, &id, &call)
                            .await
                    } else if is_child_tool(&tool.name) && tool.handler.is_none() {
                        crate::children::run_child(
                            self.host.clone(),
                            self.agent.clone(),
                            &self.work,
                            &id,
                            &call,
                        )
                        .await
                    } else {
                        self.call_entry(&id, &tool, call.arguments.clone()).await
                    };
                    self.host.metrics.observe(
                        "agent_ti_tool_seconds",
                        &[
                            ("agent", &self.agent.name),
                            ("server", self.server_of(&tool)),
                        ],
                        tool_started.elapsed(),
                    );
                    for plugin in &self.agent.plugins {
                        outcome = plugin.after_tool_call(&call, outcome);
                    }
                    outcome
                }
            };
            let value =
                serde_json::to_value(&outcome).map_err(|_| ExecutionError::InvalidResponse)?;
            self.host.scheduler.set_running_tools(
                &self.agent.name,
                &self.work.scope.tenant_id,
                &self.work.session_id,
                0,
            );
            self.agent
                .store
                .record(&self.work, &id, value, finished(&outcome))
                .await
                .map_err(error)?;
            Ok(outcome)
        })
    }
}

impl ExecutionHooks for Journal {
    fn on_final_answer<'a>(
        &'a self,
        answer: &'a Message,
        last: bool,
    ) -> BoxFuture<'a, Result<FinalAnswer, ExecutionError>> {
        Box::pin(async move {
            let step = format!(
                "{}answer:{}",
                self.prefix,
                self.answers.fetch_add(1, Ordering::SeqCst)
            );
            // A child answers its parent, whose own answer is checked.
            let tenant = crate::tenant_hooks::config_of(&self.agent, &self.config)
                .filter(|c| !self.child && c.hooks.on_answers(self.in_call).is_some());
            let op = Operation {
                id: step.clone(),
                kind: "answer".into(),
                input: json!({ "answer": answer.content }),
                unsafe_effect: false,
                event: None,
            };
            // Journaled, so a run that starts again follows what was decided. An answer nobody
            // but the platform's checks looks at, and which passes, needs no step.
            let mut known = match tenant {
                Some(_) => Some(
                    self.agent
                        .store
                        .prepare(&self.work, op.clone())
                        .await
                        .map_err(error)?,
                ),
                None => None,
            };
            let mut judged = None;
            if !matches!(known, Some(Prepared::Recorded(_))) {
                let verdict = self.judge(&step, answer, tenant, last).await?;
                if tenant.is_none() {
                    if verdict.0 == FinalAnswer::Keep {
                        return Ok(FinalAnswer::Keep);
                    }
                    known = Some(
                        self.agent
                            .store
                            .prepare(&self.work, op)
                            .await
                            .map_err(error)?,
                    );
                }
                judged = Some(verdict);
            }
            let (verdict, revised) = match (known, judged) {
                (Some(Prepared::Recorded(value)), _) => {
                    serde_json::from_value(value).map_err(|_| ExecutionError::InvalidResponse)?
                }
                (_, Some(verdict)) => {
                    let value = serde_json::to_value(&verdict)
                        .map_err(|_| ExecutionError::InvalidResponse)?;
                    let withdrawn = matches!(verdict.0, FinalAnswer::Continue { .. }) && !self.hold;
                    let end = withdrawn.then(|| {
                        let mut streamed = self.streamed.lock().unwrap();
                        streamed.text.clear();
                        json!({"type":"message.end","turnId":self.work.turn_id,"messageId":streamed.message_id,"text":"","stopReason":"withdrawn","utf16Length":0})
                    });
                    self.agent
                        .store
                        .record(&self.work, &step, value, end)
                        .await
                        .map_err(error)?;
                    verdict
                }
                _ => return Err(ExecutionError::InvalidResponse),
            };
            if revised {
                self.revisions.fetch_add(1, Ordering::SeqCst);
            }
            if self.holds() {
                match &verdict {
                    FinalAnswer::Keep => self.release(&answer.content),
                    FinalAnswer::Replace { text, .. } => self.release(text),
                    FinalAnswer::Continue { .. } => {}
                }
            }
            Ok(verdict)
        })
    }
    fn holds(&self) -> bool {
        self.hold && !self.child
    }
    fn post_tools(&self) -> BoxFuture<'_, Result<Vec<Message>, ExecutionError>> {
        Box::pin(async move {
            let mut steered = self
                .agent
                .store
                .claim_steered(&self.work.scope, &self.work.session_id)
                .await
                .map_err(error)?;
            crate::images::fill(
                &self.agent,
                &self.work.scope,
                &self.work.session_id,
                &mut steered,
            )
            .await
            .map_err(error)?;
            Ok(steered)
        })
    }
    fn current_tools(&self) -> BoxFuture<'_, Result<Option<Vec<ToolDescriptor>>, ExecutionError>> {
        Box::pin(async move {
            let tools = self.tools.read().unwrap();
            let descriptors = tools
                .iter()
                .map(|t| ToolDescriptor {
                    name: t.name.clone(),
                    description: t.description.clone(),
                    parameters: t.schema.clone(),
                })
                .collect();
            Ok(Some(descriptors))
        })
    }
}

/// Step IDs of a run's second generation, after an overflow compacted it, so they don't meet the
/// first one's recorded requests.
fn generation_prefix(generation: u32) -> String {
    if generation == 0 {
        String::new()
    } else {
        format!("g{generation}:")
    }
}
/// The head of the summary a new run starts from, compacting first as pi-durable does: over the
/// blocking threshold the run waits for its summary, and fails if making it fails (one that finds
/// nothing to compact goes ahead); over the background threshold a summary is made for later runs.
/// With the history it read, when the run starts from the summary that history began with.
async fn start_compacted(
    host: &Arc<Host>,
    agent: &Arc<Agent>,
    work: &Work,
    instructions: &[String],
    model_name: &str,
) -> Result<(Option<i64>, Option<Vec<Message>>), ExecutionError> {
    let model = &agent.config.models[model_name];
    let (summary, messages) = agent
        .store
        .compaction_source(&work.scope, &work.session_id)
        .await
        .map_err(error)?;
    let read_head = summary.as_ref().map(|s| s.head);
    let mut history = Vec::with_capacity(messages.len() + 1);
    if let Some(summary) = summary {
        history.push(Message::text("user", summary.message()));
    }
    history.extend(messages.into_iter().map(|(_, m)| m));
    let tokens = compaction::context_tokens(instructions, &history);
    let window = model.context_window.unwrap_or(128_000);
    match compaction::threshold(tokens, window, &agent.config.durable.compaction) {
        Some(compaction::Need::Blocking) => {
            compaction::compact(&host.client, agent, work, "threshold").await?;
        }
        Some(compaction::Need::Background) => {
            compaction::background(host.client.clone(), agent.clone(), work.clone())
        }
        None => {}
    }
    let head = compaction_head(agent, work).await?;
    Ok((head, (head == read_head).then_some(history)))
}
/// The turn's memory section, journaled as a step so a replay after a restart reads the same
/// block the run started with (`crate::memory`).
async fn memory_step(
    host: &Arc<Host>,
    agent: &Arc<Agent>,
    work: &Work,
    prefix: &str,
    metadata: &Value,
) -> Result<Option<String>, ExecutionError> {
    let step = Operation {
        id: format!("{prefix}memory"),
        kind: "memory".into(),
        input: json!({}),
        unsafe_effect: false,
        event: None,
    };
    if let Prepared::Recorded(value) = agent
        .store
        .prepare(work, step.clone())
        .await
        .map_err(error)?
    {
        return Ok(value["section"].as_str().map(str::to_owned));
    }
    let section = crate::memory::section(host, agent, work, metadata).await;
    agent
        .store
        .record(work, &step.id, json!({ "section": section }), None)
        .await
        .map_err(error)?;
    Ok(section)
}
async fn compaction_head(agent: &Agent, work: &Work) -> Result<Option<i64>, ExecutionError> {
    agent
        .store
        .compaction_head(&work.scope, &work.session_id)
        .await
        .map_err(error)
}
async fn run(
    host: Arc<Host>,
    agent: Arc<Agent>,
    work: Work,
    streamed: Arc<Mutex<Streamed>>,
    generation: u32,
) -> Result<TurnResult, ExecutionError> {
    let profile = agent
        .config
        .profiles
        .get(&work.profile)
        .ok_or(ExecutionError::Denied)?;
    let child = match &work.child {
        Some(spec) => Some(crate::children::ChildRun::of(&agent, profile, spec)?),
        None => None,
    };
    let stored = agent
        .store
        .state(&work.scope, &work.session_id)
        .await
        .map_err(error)?;
    let model_name = match &child {
        Some(c) => c.model.clone(),
        None => agent.session_model(profile, &stored.session.origin),
    };
    let model = &agent.config.models[&model_name];
    // A child's event stream never speaks.
    if profile.speech && child.is_none() {
        agent.hub.speak(&work.session_id, stored.high_water);
    }
    let config = agent
        .turn_config(
            &work.session_id,
            stored.session.parent.as_deref(),
            &work.scope.tenant_id,
            &work.scope.user_id,
        )
        .await;
    let session_skills = match agent.turn_pins.get(&work.session_id).await {
        Some(s) => s,
        None => {
            if let Some(ref ts) = agent.tenant_skills {
                ts.for_tenant(Some(&work.scope.tenant_id)).await
            } else {
                Arc::new(agent.config.skills.clone())
            }
        }
    };
    let mut instructions = match &child {
        Some(c) => agent.render_child_instructions(
            &work.profile,
            &session_skills,
            c.instructions.as_deref(),
            work.child.as_ref().is_some_and(|s| s.get("task").is_some()),
            config.as_deref(),
        ),
        None => agent.render_instructions(&work.profile, &session_skills, config.as_deref()),
    };
    let prefix = generation_prefix(generation);
    // The memory block comes after the agent's own instructions. A child gets only what its
    // parent hands it, never the person's memory.
    if child.is_none()
        && agent.config.memory.is_some()
        && let Some(text) =
            memory_step(&host, &agent, &work, &prefix, &stored.session.metadata).await?
    {
        instructions.push(text);
    }
    let spec = ExecutionSpec {
        instructions,
        model: model_name.clone(),
        max_output_tokens: model.max_output_tokens.unwrap_or(4096).min(u32::MAX as u64) as u32,
        max_tool_rounds: agent.config.limits.max_tool_rounds,
        max_parallel_tools: host.config.limits.max_parallel_tools,
        // A child works for its parent, so it always answers in text.
        end_turn_tools: if child.is_some() {
            vec![]
        } else {
            profile.end_turn_tools.clone()
        },
        first_tool: if child.is_some() {
            None
        } else {
            profile.first_tool.clone()
        },
        tool_images: model.images,
    };
    // Which summary the run starts from is a step of its own, so a replay after a restart starts
    // from the same history even when a newer summary has been placed since.
    let context_step = Operation {
        id: format!("{prefix}context"),
        kind: "context".into(),
        input: json!({}),
        unsafe_effect: false,
        event: None,
    };
    let (head, read) = match agent
        .store
        .prepare(&work, context_step.clone())
        .await
        .map_err(error)?
    {
        Prepared::Recorded(value) => (value["head"].as_i64(), None),
        _ => {
            let (head, read) =
                start_compacted(&host, &agent, &work, &spec.instructions, &model_name).await?;
            agent
                .store
                .record(&work, &context_step.id, json!({ "head": head }), None)
                .await
                .map_err(error)?;
            (head, read)
        }
    };
    let mut history = match read {
        Some(history) => history,
        None => agent.store.history_at(&work, head).await.map_err(error)?,
    };
    crate::images::prepare(&agent, &work.scope, &work.session_id, &mut history)
        .await
        .map_err(error)?;
    agent
        .list_grant_servers(&host.client, &work.session_id)
        .await;
    agent.refresh_tools_later(&host.client);
    let session_tools = agent
        .store
        .get_session_tools(&work.scope, &work.session_id)
        .await
        .unwrap_or_default();
    // A child's starting set was fixed when it was made; empty means no tools.
    let offered_names = if session_tools.offered.is_empty() && child.is_none() {
        agent.pinned_tools(&work.scope.tenant_id, profile).await
    } else {
        session_tools.offered
    };
    let offered_list = agent
        .offered(
            &work.scope.tenant_id,
            profile,
            &offered_names,
            config.as_deref(),
        )
        .await;
    // memory_context is the harness's, read above; the model searches with memory_search.
    let mut offered_list = offered_list;
    offered_list.retain(|t| t.name != crate::memory::CONTEXT_TOOL);
    let descriptors = offered_list
        .iter()
        .map(|t| ToolDescriptor {
            name: t.name.clone(),
            description: t.description.clone(),
            parameters: t.schema.clone(),
        })
        .collect();
    let tools = Arc::new(RwLock::new(offered_list));
    // A conservative byte budget until a provider supplies a tokenizer: three bytes per token.
    let budget = (model.context_window.unwrap_or(128_000) as usize)
        .saturating_mul(3)
        .min(4 * 1024 * 1024);
    let hold = crate::tenant_hooks::config_of(&agent, &config)
        .and_then(|c| c.hooks.on_answers(profile.speech))
        .unwrap_or(false);
    let journal = Journal {
        host: host.clone(),
        agent: agent.clone(),
        work,
        model_index: AtomicUsize::new(0),
        tools,
        streamed,
        prefix,
        thinking_level: child
            .as_ref()
            .map_or(&profile.thinking_level, |c| &c.thinking_level)
            .clone(),
        config,
        memory_off: crate::memory::off(&stored.session.metadata),
        test: crate::simulate::is_simulated(&stored.session.metadata),
        child: child.is_some(),
        in_call: profile.speech,
        hold,
        answers: AtomicUsize::new(0),
        revisions: AtomicUsize::new(0),
    };
    execute_with_hooks(
        &spec,
        history,
        descriptors,
        &journal,
        &journal,
        &journal,
        budget,
    )
    .await
}
/// A run whose request the provider refuses as too long compacts and runs once more, as
/// pi-durable retries an overflow once after compacting.
async fn run_compacting(
    host: Arc<Host>,
    agent: Arc<Agent>,
    work: Work,
    streamed: Arc<Mutex<Streamed>>,
) -> Result<TurnResult, ExecutionError> {
    let result = run(
        host.clone(),
        agent.clone(),
        work.clone(),
        streamed.clone(),
        0,
    )
    .await;
    match result {
        Err(ExecutionError::ContextOverflow | ExecutionError::ContextLimit)
            if agent.config.durable.compaction.enabled =>
        {
            let context_step = Operation {
                id: "context".into(),
                kind: "context".into(),
                input: json!({}),
                unsafe_effect: false,
                event: None,
            };
            let started = match agent
                .store
                .prepare(&work, context_step)
                .await
                .map_err(error)?
            {
                Prepared::Recorded(value) => value["head"].as_i64(),
                _ => None,
            };
            compaction::compact(&host.client, &agent, &work, "overflow").await?;
            // A background compaction may have placed the summary first; either way the retry
            // goes ahead only if there is a summary the first generation didn't start from.
            if compaction_head(&agent, &work).await? != started {
                run(host, agent, work, streamed, 1).await
            } else {
                result
            }
        }
        result => result,
    }
}
/// How long to wait before asking a store that failed whether it takes writes again.
const STORE_RETRY: Duration = Duration::from_secs(1);
/// How often one command's claim or ending may fail on a store that otherwise works before the
/// fault is taken to be the command's own, and it fails alone.
const COMMAND_TRIES: u32 = 5;

/// Stops `agent` admitting and starting work after a storage failure, and starts it again once the
/// store takes writes. Runs in progress go on: each commits its own steps, or fails.
fn pause(host: &Arc<Host>, agent: &Arc<Agent>) {
    if agent.paused.swap(true, Ordering::SeqCst) {
        return;
    }
    let (host, agent) = (host.clone(), agent.clone());
    tokio::spawn(async move {
        let since = Instant::now();
        while host.accepting.load(Ordering::SeqCst) && agent.accepting.load(Ordering::SeqCst) {
            tokio::time::sleep(STORE_RETRY).await;
            match agent.store.heartbeat().await {
                Ok(true) => {}
                Ok(false) => {
                    tracing::error!(agent = %agent.name, "another process took this replica's name; it stays stopped");
                    host.scheduler.fence(&agent.name);
                    agent.accepting.store(false, Ordering::SeqCst);
                    return;
                }
                Err(_) => continue,
            }
            // A claim whose commit's answer was lost left a command running that nobody runs.
            let live = host.scheduler.live(&agent.name);
            match agent.store.requeue_orphans(&live).await {
                Ok(requeued) => {
                    tracing::info!(agent = %agent.name, seconds = since.elapsed().as_secs(), requeued, "the store takes writes again; this agent admits work");
                    agent.paused.store(false, Ordering::SeqCst);
                    host.scheduler.wake();
                    return;
                }
                Err(_) => continue,
            }
        }
    });
}

/// Stores how a run ended, trying again while the store is down, so an answer already made isn't
/// lost. A run stopped meanwhile because its lease may have lapsed answers `Fenced`.
async fn finish(
    host: &Arc<Host>,
    agent: &Arc<Agent>,
    work: &Work,
    completion: &Completion,
) -> Result<(), StoreError> {
    let mut tries = 0;
    loop {
        let e = match agent.store.finish(work, completion.clone()).await {
            Err(e @ (StoreError::Unavailable | StoreError::QuotaExceeded)) => e,
            done => return done,
        };
        tries += 1;
        if tries >= COMMAND_TRIES {
            return Err(e);
        }
        tracing::warn!(agent = %agent.name, session_id = %work.session_id, error = ?e, "storing a run's end failed; trying again");
        if e == StoreError::Unavailable {
            pause(host, agent);
        }
        // Only tries made while the store works count.
        loop {
            tokio::time::sleep(STORE_RETRY / 4).await;
            if host.scheduler.is_abandoned(&work.command_id) {
                return Err(StoreError::Fenced);
            }
            if !agent.paused.load(Ordering::SeqCst) {
                break;
            }
        }
    }
}

async fn process(host: Arc<Host>, agent: Arc<Agent>, work: Work, token: CancellationToken) {
    let run_started = Instant::now();
    let done = |status: &str, messages: Vec<Message>, error: Option<String>, tokens: (u64, u64)| {
        Completion {
            status: status.into(),
            messages,
            error,
            code: None,
            input_tokens: tokens.0,
            output_tokens: tokens.1,
            message_id: None,
            partial: None,
        }
    };
    let completion = if work.cancel_requested {
        done("cancelled", vec![], None, (0, 0))
    } else if let Some(reply) = &work.reply {
        let answer = Message {
            source: Some(reply.source.clone()),
            ..Message::text("assistant", &reply.text)
        };
        done("completed", vec![answer], None, (0, 0))
    } else {
        let streamed = Arc::new(Mutex::new(Streamed::default()));
        let ack = crate::progress::Ack::begin(&host, &agent, &work);
        let mut completion = tokio::select! {
            result = run_compacting(host.clone(), agent.clone(), work.clone(), streamed.clone()) => match result {
                Ok(r) => done("completed", r.messages, None, (r.input_tokens, r.output_tokens)),
                Err(e) => {
                    tracing::warn!(agent = %agent.name, session_id = %work.session_id, error = ?e, "run failed");
                    // The reason stays in the conversation as a record, which the model never sees.
                    let reason = failure_reason(&e);
                    let record = Message::record(agent_ti_store::FAILURE_SOURCE, reason);
                    Completion {
                        code: Some(format!("{e:?}")),
                        ..done("failed", vec![record], Some(reason.into()), (0, 0))
                    }
                }
            },
            _ = token.cancelled() => done("cancelled", vec![], None, (0, 0)),
        };
        if let Some(ack) = ack {
            let (input, output) = ack.finish().await;
            completion.input_tokens += input;
            completion.output_tokens += output;
        }
        let streamed = std::mem::take(&mut *streamed.lock().unwrap());
        completion.message_id = streamed.message_id;
        completion.partial = Some(streamed.text);
        completion
    };
    let text = completion
        .messages
        .last()
        .filter(|m| m.role == "assistant")
        .map(|m| m.content.clone())
        .unwrap_or_default();
    let status = completion.status.clone();
    let reason = completion.error.clone();
    let metrics = &host.metrics;
    metrics.add(
        "agent_ti_runs_total",
        &[("agent", &agent.name), ("status", &status)],
        1,
    );
    metrics.observe(
        "agent_ti_run_seconds",
        &[("agent", &agent.name)],
        run_started.elapsed(),
    );
    if host.scheduler.is_abandoned(&work.command_id) {
        tracing::warn!(agent = %agent.name, session_id = %work.session_id, "run stopped: this replica's lease may have lapsed, so another continues it");
        host.scheduler.release(&agent.name, &work);
        return;
    }
    let finished = match finish(&host, &agent, &work, &completion).await {
        // What the run made can't be stored: the run fails alone, keeping what it spent.
        Err(StoreError::Invalid | StoreError::Unavailable | StoreError::QuotaExceeded) => {
            tracing::error!(agent = %agent.name, session_id = %work.session_id, "a run's messages couldn't be stored; it failed alone");
            let failed = Completion {
                status: "failed".into(),
                messages: vec![],
                error: Some(UNSAVEABLE.into()),
                partial: None,
                ..completion
            };
            finish(&host, &agent, &work, &failed).await
        }
        done => done,
    };
    match finished {
        Ok(()) => {
            let answered_by = work.reply.as_ref().map_or("model", |r| r.source.as_str());
            let info = RunInfo {
                agent: &agent.name,
                session_id: &work.session_id,
                turn_id: &work.turn_id,
                tenant_id: &work.scope.tenant_id,
                user_id: &work.scope.user_id,
                profile: &work.profile,
                answered_by,
                status: &status,
                reason: reason.as_deref(),
                text: &text,
            };
            // As agent-pi, `after_run` is for the user's runs, not a child's.
            if work.child.is_none() {
                for plugin in &agent.plugins {
                    plugin.after_run(&info);
                }
            }
        }
        Err(StoreError::Fenced) => {
            tracing::warn!(agent = %agent.name, session_id = %work.session_id, "run ended without writing: another replica took it over");
        }
        Err(e) => {
            tracing::error!(agent = %agent.name, session_id = %work.session_id, error = ?e, "a run's end couldn't be stored; it's queued again");
            // Released before a new pause, whose end then queues it as a command nobody runs.
            while agent.paused.load(Ordering::SeqCst) && host.accepting.load(Ordering::SeqCst) {
                tokio::time::sleep(STORE_RETRY / 4).await;
            }
            host.scheduler.release(&agent.name, &work);
            pause(&host, &agent);
            return;
        }
    }
    host.scheduler.release(&agent.name, &work);
}

/// Claims the oldest runnable command of the least recently served tenant, within the process,
/// tenant and user run limits, until nothing more can start; then waits to be woken. A periodic
/// scan catches anything a wake missed.
pub async fn schedule(host: Arc<Host>) {
    let mut tasks = JoinSet::new();
    let limits = &host.config.limits;
    // How often each command's claim failed, on a store that had just answered.
    let mut failed_claims: HashMap<String, u32> = HashMap::new();
    while host.accepting.load(Ordering::SeqCst) {
        while tasks.try_join_next().is_some() {}
        let mut best: Option<(Arc<Agent>, Candidate, u64)> = None;
        // Children run outside every run limit, so a parent waiting on its child never holds
        // the slot the child needs; `maxSubagentsPerSession` bounds them instead.
        let full = host.scheduler.running.lock().unwrap().total >= limits.max_concurrent_runs;
        {
            for agent in host.agents.values() {
                if !agent.admits() || host.scheduler.is_fenced(&agent.name) {
                    continue;
                }
                let candidates = match agent.store.runnable(256).await {
                    Ok(c) => c,
                    Err(e) => {
                        tracing::error!(agent = %agent.name, error = ?e, "scheduler storage failure; this agent admits no work until the store is back");
                        pause(&host, agent);
                        continue;
                    }
                };
                let r = host.scheduler.running.lock().unwrap();
                for c in candidates {
                    let user = (agent.name.clone(), c.tenant_id.clone(), c.user_id.clone());
                    if c.task
                        && (full
                            || r.background.get(&user).copied().unwrap_or(0)
                                >= agent.config.limits.max_background_runs_per_user)
                    {
                        continue;
                    }
                    if !c.child
                        && (full
                            || r.tenants.get(&c.tenant_id).copied().unwrap_or(0)
                                >= limits.max_concurrent_runs_per_tenant
                            || r.users.get(&user).copied().unwrap_or(0)
                                >= agent.config.limits.max_concurrent_runs_per_user)
                    {
                        continue;
                    }
                    let served = r.served.get(&c.tenant_id).copied().unwrap_or(0);
                    if best
                        .as_ref()
                        .is_none_or(|(_, b, s)| (served, c.ordinal) < (*s, b.ordinal))
                    {
                        best = Some((agent.clone(), c, served));
                    }
                }
            }
        }
        let Some((agent, candidate, _)) = best else {
            tokio::select! { _ = host.scheduler.wake.notified() => {}, _ = tokio::time::sleep(Duration::from_secs(1)) => {} }
            continue;
        };
        // Named before the check: a pause that begins now either sees this claim or stops it.
        host.scheduler.set_claiming(Some(&candidate.command_id));
        if !agent.admits() {
            host.scheduler.set_claiming(None);
            continue;
        }
        let claimed = agent.store.claim(&candidate.command_id).await;
        if !matches!(claimed, Ok(Some(_))) {
            host.scheduler.set_claiming(None);
        }
        let work = match claimed {
            Ok(Some(work)) => {
                failed_claims.remove(&candidate.command_id);
                work
            }
            Ok(None) => {
                failed_claims.remove(&candidate.command_id);
                continue;
            }
            Err(StoreError::QuotaExceeded) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
            // This message's own data can't be stored: it fails alone, and the others run.
            Err(StoreError::Invalid)
                if agent
                    .store
                    .refuse(&candidate.command_id, UNSAVEABLE)
                    .await
                    .is_ok() =>
            {
                tracing::error!(agent = %agent.name, command_id = %candidate.command_id, "a message couldn't be stored; it failed alone");
                continue;
            }
            Err(e) => {
                let tries = failed_claims
                    .entry(candidate.command_id.clone())
                    .or_default();
                *tries += 1;
                // The store works but for this one message, which would hold up every other.
                if *tries >= COMMAND_TRIES
                    && agent
                        .store
                        .refuse(&candidate.command_id, UNSAVEABLE)
                        .await
                        .is_ok()
                {
                    failed_claims.remove(&candidate.command_id);
                    tracing::error!(agent = %agent.name, command_id = %candidate.command_id, error = ?e, "a message couldn't be started; it failed alone");
                    continue;
                }
                tracing::error!(agent = %agent.name, error = ?e, "claim failed; this agent admits no work until the store is back");
                pause(&host, &agent);
                continue;
            }
        };
        let token = CancellationToken::new();
        {
            let mut r = host.scheduler.running.lock().unwrap();
            if lease(work.child.as_ref()) == Lease::Background {
                r.total += 1;
                *r.background
                    .entry((
                        agent.name.clone(),
                        work.scope.tenant_id.clone(),
                        work.scope.user_id.clone(),
                    ))
                    .or_default() += 1;
            }
            if work.child.is_none() {
                r.total += 1;
                *r.tenants.entry(work.scope.tenant_id.clone()).or_default() += 1;
                *r.users
                    .entry((
                        agent.name.clone(),
                        work.scope.tenant_id.clone(),
                        work.scope.user_id.clone(),
                    ))
                    .or_default() += 1;
            }
            r.tick += 1;
            let tick = r.tick;
            r.served.insert(work.scope.tenant_id.clone(), tick);
            r.tokens.insert(work.command_id.clone(), token.clone());
            r.agents.insert(work.command_id.clone(), agent.name.clone());
            r.claiming = None;
        }
        tasks.spawn(process(host.clone(), agent, work, token));
    }
    if tokio::time::timeout(Duration::from_secs(20), async {
        while tasks.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
    }
}

/// How often a replica on a shared store renews its lease and looks for lapsed ones.
const HEARTBEAT: Duration = Duration::from_secs(5);
/// A replica that hasn't renewed for this long stops its runs, well before the lease (15 s) lets
/// another replica take them over, so two never run one session's work.
const FENCE_AFTER: Duration = Duration::from_secs(10);

/// Keeps one agent's lease on a shared store: renews it, stops this replica's runs when it can't,
/// and puts lapsed replicas' runs back on the queue for whichever replica claims them next.
pub async fn keep_lease(host: Arc<Host>, agent: Arc<Agent>) {
    let mut renewed = Instant::now();
    let mut fenced = false;
    let mut tick = tokio::time::interval(HEARTBEAT);
    while host.accepting.load(Ordering::SeqCst) {
        tick.tick().await;
        // First: a process that was paused past the point where others may take its runs stops
        // them before anything else, even if a heartbeat would now get through.
        if !fenced && renewed.elapsed() >= FENCE_AFTER {
            let n = host.scheduler.fence(&agent.name);
            fenced = true;
            tracing::error!(agent = %agent.name, runs = n, "lease not renewed in time; stopped this replica's runs for another to continue");
        }
        match agent.store.heartbeat().await {
            Ok(true) => {
                renewed = Instant::now();
                if fenced {
                    match agent.store.requeue_mine().await {
                        Ok(n) => {
                            tracing::info!(agent = %agent.name, commands = n, "lease renewed; this replica's stopped runs are queued again");
                            fenced = false;
                            host.scheduler.unfence(&agent.name);
                        }
                        Err(e) => {
                            tracing::warn!(agent = %agent.name, error = ?e, "requeue after a lapsed lease failed")
                        }
                    }
                }
            }
            Ok(false) => {
                tracing::error!(agent = %agent.name, "another process took this replica's name on the shared store; stopping its runs");
                host.scheduler.fence(&agent.name);
                fenced = true;
                agent.accepting.store(false, Ordering::SeqCst);
            }
            Err(e) => tracing::warn!(agent = %agent.name, error = ?e, "lease heartbeat failed"),
        }
        match agent.store.requeue_expired().await {
            Ok(n) if n > 0 => {
                tracing::info!(agent = %agent.name, commands = n, "taking over runs of a replica whose lease lapsed");
                host.scheduler.wake();
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(agent = %agent.name, error = ?e, "looking for lapsed leases failed")
            }
        }
    }
}

/// Follows other replicas' notices on a shared store: their commits reach this replica's streams,
/// read from the store in order, and their cancels reach the runs here. After a lost connection
/// it reconnects and catches every followed session up, so no event is missed.
pub async fn follow_notices(host: Arc<Host>, agent: Arc<Agent>) {
    while host.accepting.load(Ordering::SeqCst) {
        let mut notices = match agent.store.notices().await {
            Ok(Some(n)) => n,
            Ok(None) => return,
            Err(e) => {
                tracing::warn!(agent = %agent.name, error = ?e, "listening for other replicas failed; retrying");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        for session in agent.hub.followed() {
            catch_up(&agent, &session).await;
        }
        loop {
            match notices.next().await {
                Ok(agent_ti_store::Notice::Events { session, sequence }) => {
                    if agent
                        .hub
                        .delivered(&session)
                        .is_some_and(|at| at < sequence)
                    {
                        catch_up(&agent, &session).await;
                    }
                }
                Ok(agent_ti_store::Notice::Cancel(commands)) => {
                    host.scheduler.cancel(&commands);
                    host.scheduler.wake();
                }
                Err(e) => {
                    tracing::warn!(agent = %agent.name, error = ?e, "lost the other replicas' notices; reconnecting");
                    break;
                }
            }
        }
    }
}

/// Delivers a followed session's committed events this process hasn't, in order.
async fn catch_up(agent: &Agent, session: &str) {
    while let Some(after) = agent.hub.delivered(session) {
        match agent.store.events_since(session, after, 500).await {
            Ok(events) if !events.is_empty() => agent.hub.committed(
                events
                    .into_iter()
                    .map(|e| (session.to_owned(), e))
                    .collect(),
            ),
            Ok(_) => return,
            Err(e) => {
                tracing::warn!(agent = %agent.name, session_id = %session, error = ?e, "catching a stream up failed");
                return;
            }
        }
    }
}

/// The run's token for a model call, when the model's identity headers send one.
pub(crate) async fn model_token(
    agent: &Agent,
    config: &agent_ti_config::ModelConfig,
    work: &Work,
) -> Option<String> {
    if !config.identity_headers.contains_key("runToken") {
        return None;
    }
    agent
        .grants
        .as_ref()?
        .model_token(&agent.store, &work.session_id)
        .await
}

#[cfg(test)]
mod failure_reasons {
    use super::*;

    #[test]
    fn each_failure_says_what_to_do() {
        let key = failure_reason(&ExecutionError::KeyRejected);
        assert!(
            key.contains("API key") && key.contains("administrator"),
            "{key}"
        );
        assert!(failure_reason(&ExecutionError::QuotaExceeded).contains("quota"));
        assert!(failure_reason(&ExecutionError::ImageRefused).contains("image"));
        assert!(failure_reason(&ExecutionError::ContextOverflow).contains("too long"));
        assert_eq!(
            failure_reason(&ExecutionError::ContextLimit),
            failure_reason(&ExecutionError::ContextOverflow)
        );
        assert!(failure_reason(&ExecutionError::Unavailable).contains("Try again"));
        // Never the bare name the run's code carries.
        assert!(!failure_reason(&ExecutionError::Unavailable).contains("Unavailable"));
    }
}
