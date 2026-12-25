//! The model adapter, over Chat Completions or Anthropic's Messages API, and the HTTP MCP client.
use crate::{mcp_protocol, messages_wire};
use agent_ti_config::{Api, McpAuth, McpServerConfig, ModelConfig};
use agent_ti_core::*;
use agent_ti_store::Work;
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};

pub async fn bounded(response: reqwest::Response, limit: usize) -> Result<Vec<u8>, ExecutionError> {
    if !response.status().is_success()
        || response.content_length().is_some_and(|n| n > limit as u64)
    {
        return Err(ExecutionError::Unavailable);
    }
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(part) = stream.next().await {
        let part = part.map_err(|_| ExecutionError::Unavailable)?;
        if body.len() + part.len() > limit {
            return Err(ExecutionError::InvalidResponse);
        }
        body.extend_from_slice(&part);
    }
    Ok(body)
}
fn model_message(m: &Message) -> Value {
    let mut value = json!({"role":m.role,"content":m.content});
    // A user message with images is content parts: its text, then each image as a data URL.
    let images: Vec<Value> = m
        .images
        .iter()
        .filter_map(|i| {
            let data = i.data.as_ref()?;
            Some(json!({"type":"image_url","image_url":{"url":format!("data:{};base64,{data}", i.mime_type)}}))
        })
        .collect();
    if m.role == "user" && !images.is_empty() {
        let mut parts = Vec::with_capacity(images.len() + 1);
        if !m.content.is_empty() {
            parts.push(json!({"type":"text","text":m.content}));
        }
        parts.extend(images);
        value["content"] = Value::Array(parts);
    }
    if let Some(id) = &m.tool_call_id {
        value["tool_call_id"] = json!(id);
    }
    if !m.tool_calls.is_empty() {
        value["tool_calls"] = Value::Array(
            m.tool_calls
                .iter()
                .map(|c| json!({"id":c.id,"type":"function","function":{"name":c.name,"arguments":messages_wire::tool_input(&c.arguments).to_string()}}))
                .collect(),
        );
    }
    value
}
/// The Chat Completions messages for a request. A tool message takes only text there, so a tool
/// result's pictures are named in its text (`[image 1 follows]`) and go, all of one round's, in
/// one user message right after that round's tool messages.
fn chat_messages(messages: &[Message]) -> Vec<Value> {
    let mut out = Vec::with_capacity(messages.len());
    let mut pending: Vec<Value> = vec![];
    for (i, m) in messages.iter().enumerate() {
        let mut value = model_message(m);
        if m.role == "tool" {
            let mut notes = vec![];
            for image in &m.images {
                if let Some(data) = &image.data {
                    pending.push(json!({"type":"image_url","image_url":{"url":format!("data:{};base64,{data}", image.mime_type)}}));
                    notes.push(format!("[image {} follows]", pending.len()));
                }
            }
            if !notes.is_empty() {
                let text = notes.join(" ");
                value["content"] = json!(if m.content.is_empty() {
                    text
                } else {
                    format!("{}\n{text}", m.content)
                });
            }
        }
        out.push(value);
        let round_ends = messages.get(i + 1).is_none_or(|next| next.role != "tool");
        if round_ends && !pending.is_empty() {
            let mut parts = vec![
                json!({"type":"text","text":"The pictures the tool results above name, in order."}),
            ];
            parts.append(&mut pending);
            out.push(json!({"role":"user","content":parts}));
        }
    }
    out
}
/// What a model request is sent with, beyond the messages.
pub struct ModelCall<'a> {
    pub config: &'a ModelConfig,
    pub agent: &'a str,
    pub thinking_level: &'a str,
    /// agent-pi's `durable.stream.timeoutMs`: one model request, not the whole run.
    pub timeout: Duration,
    /// The run's token for the model gateway, sent only where `identityHeaders` names `runToken`.
    pub run_token: Option<&'a str>,
    /// `durable.retry`: how often, and how far apart, a failed request is tried again.
    pub retry: &'a agent_ti_config::Retry,
    /// `durable.stream.cacheRetention`, the prompt-cache hint, which the Messages API sends.
    pub cache_retention: Option<&'a str>,
}
/// Text and reasoning as they arrive, in batches.
pub trait DeltaSink: Send {
    fn text(&mut self, text: &str);
    fn thinking(&mut self, text: &str);
    /// The request failed and is tried again at `at` (milliseconds since the epoch).
    fn retry(&mut self, _attempt: u32, _at: u64, _error: &str) {}
}
/// Why one attempt at a model request failed.
struct Failure {
    error: ExecutionError,
    /// Worth trying again: the provider was unreachable, busy, or broke off its answer.
    retryable: bool,
    /// The provider's `Retry-After`.
    after: Option<Duration>,
    detail: String,
}
impl Failure {
    fn fatal(error: ExecutionError, detail: impl Into<String>) -> Self {
        Failure {
            error,
            retryable: false,
            after: None,
            detail: detail.into(),
        }
    }
    fn transient(detail: impl Into<String>) -> Self {
        Failure {
            error: ExecutionError::Unavailable,
            retryable: true,
            after: None,
            detail: detail.into(),
        }
    }
}
/// pi-ai's `retryDelayMs`: the base delay doubled for each attempt after the first, at most the
/// policy's maximum. A provider's `Retry-After` is honored within the same maximum.
fn retry_delay(policy: &agent_ti_config::Retry, attempt: u32, after: Option<Duration>) -> Duration {
    let doubled = policy
        .base_delay_ms
        .saturating_mul(1u64 << attempt.saturating_sub(1).min(20));
    let delay = Duration::from_millis(doubled.min(policy.max_delay_ms));
    after
        .map_or(delay, |after| after.max(delay))
        .min(Duration::from_millis(policy.max_delay_ms))
}
/// Statuses a provider or gateway answers when trying again later may work.
fn retryable_status(status: reqwest::StatusCode) -> bool {
    matches!(
        status.as_u16(),
        408 | 425 | 429 | 500 | 502 | 503 | 504 | 529
    )
}
/// agent-pi's floor on delta latency: a batch goes out at most every 100 ms, or at 16 KiB.
const FLUSH_EVERY: Duration = Duration::from_millis(100);
const FLUSH_BYTES: usize = 16 * 1024;
const MAX_REPLY_BYTES: usize = 1024 * 1024;

/// One model request, tried again as `call.retry` says while it fails in a way worth retrying and
/// before any of its answer reached the client: text already shown can't be taken back.
pub async fn model(
    client: &reqwest::Client,
    call: ModelCall<'_>,
    w: &Work,
    request: ModelRequest,
    sink: &mut dyn DeltaSink,
) -> Result<ModelReply, ExecutionError> {
    let body = match call.config.api {
        Api::ChatCompletions => chat_body(&call, &request),
        Api::AnthropicMessages => messages_wire::body(
            &call.config.model_id,
            &request,
            call.thinking_level,
            call.cache_retention,
        ),
    };
    let mut attempt = 0;
    loop {
        attempt += 1;
        let mut delivered = false;
        let failure = match model_attempt(client, &call, w, &body, sink, &mut delivered).await {
            Ok(reply) => return Ok(reply),
            Err(failure) => failure,
        };
        if !failure.retryable || delivered || attempt > call.retry.max_retries {
            if failure.retryable {
                tracing::warn!(agent = call.agent, session_id = %w.session_id, attempt, error = %failure.detail, "model request failed");
            }
            return Err(failure.error);
        }
        let delay = retry_delay(call.retry, attempt, failure.after);
        let at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .saturating_add(delay)
            .as_millis() as u64;
        tracing::info!(agent = call.agent, session_id = %w.session_id, attempt, delay_ms = delay.as_millis() as u64, error = %failure.detail, "model request retried");
        sink.retry(attempt, at, &failure.detail);
        tokio::time::sleep(delay).await;
    }
}
/// The Chat Completions request body.
fn chat_body(call: &ModelCall<'_>, request: &ModelRequest) -> Value {
    let config = call.config;
    let mut body = json!({"model":config.model_id,"messages":chat_messages(&request.messages),"stream":true,"max_tokens":request.max_output_tokens});
    if config.reasoning && call.thinking_level != "off" {
        body["reasoning_effort"] = json!(match call.thinking_level {
            "minimal" | "low" => "low",
            "medium" => "medium",
            _ => "high",
        });
    } else if config.model_id.to_lowercase().contains("qwen") {
        body["enable_thinking"] = json!(false);
    }
    if !request.tools.is_empty() {
        body["tools"] = Value::Array(
            request.tools.iter().map(|t| json!({"type":"function","function":{"name":t.name,"description":t.description,"parameters":t.parameters}})).collect(),
        );
        if request.answer_only {
            body["tool_choice"] = json!("none");
        }
    }
    body
}
/// An answer being read: Chat Completions chunks or Messages events.
enum Wire {
    Chat(Reply),
    Messages(messages_wire::Reply),
}
impl Wire {
    fn line(
        &mut self,
        line: &str,
        text: &mut String,
        thinking: &mut String,
    ) -> Result<(), ExecutionError> {
        match self {
            Wire::Chat(r) => r.line(line, text, thinking),
            Wire::Messages(r) => r.line(line, text, thinking),
        }
    }
    fn finished(&self) -> bool {
        match self {
            Wire::Chat(r) => r.finished,
            Wire::Messages(r) => r.finished,
        }
    }
    /// A Messages stream's error event, as the attempt's failure.
    fn failure(&mut self) -> Option<Failure> {
        let Wire::Messages(r) = self else { return None };
        let e = r.error.take()?;
        Some(if context_overflow(&e.message) {
            Failure::fatal(ExecutionError::ContextOverflow, "context overflow")
        } else if e.transient {
            Failure::transient(e.message)
        } else {
            Failure::fatal(ExecutionError::Unavailable, e.message)
        })
    }
    fn finish(self) -> Result<ModelReply, ExecutionError> {
        match self {
            Wire::Chat(r) => r.finish(),
            Wire::Messages(r) => r.finish(),
        }
    }
}
/// One try at a model request. `delivered` is set once any of its answer has gone to `sink`.
async fn model_attempt(
    client: &reqwest::Client,
    call: &ModelCall<'_>,
    w: &Work,
    body: &Value,
    sink: &mut dyn DeltaSink,
    delivered: &mut bool,
) -> Result<ModelReply, Failure> {
    let config = call.config;
    let invalid = |detail: &str| Failure::fatal(ExecutionError::InvalidResponse, detail);
    let path = match config.api {
        Api::ChatCompletions => "chat/completions",
        Api::AnthropicMessages => "messages",
    };
    let mut req = client
        .post(format!("{}/{path}", config.base_url.trim_end_matches('/')))
        .timeout(call.timeout)
        .json(body);
    if config.api == Api::AnthropicMessages {
        req = req.header("anthropic-version", messages_wire::ANTHROPIC_VERSION);
    }
    if let Some(env) = &config.api_key_env {
        let key = std::env::var(env)
            .map_err(|_| Failure::fatal(ExecutionError::Denied, format!("{env} is not set")))?;
        req = req.bearer_auth(key);
    }
    for (field, header) in &config.identity_headers {
        let value = match field.as_str() {
            "agent" => call.agent,
            "sessionId" => &w.session_id,
            "turnId" => &w.turn_id,
            "userId" => &w.scope.user_id,
            "tenantId" => &w.scope.tenant_id,
            "runToken" => match call.run_token {
                Some(token) => token,
                None => continue,
            },
            _ => continue,
        };
        req = req.header(header, value);
    }
    if let Some(trace) = &w.traceparent {
        req = req.header("traceparent", trace);
    }
    let response = req
        .send()
        .await
        .map_err(|e| Failure::transient(format!("request failed: {e}")))?;
    if !response.status().is_success() {
        let status = response.status();
        let after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(Duration::from_secs);
        // The gateway marks an answer a retry can't fix: a rejected key, a used-up quota.
        let no_retry = response
            .headers()
            .get("x-should-retry")
            .and_then(|v| v.to_str().ok())
            == Some("false");
        let body = response.text().await.unwrap_or_default();
        if status == reqwest::StatusCode::PAYLOAD_TOO_LARGE || context_overflow(&body) {
            return Err(Failure::fatal(
                ExecutionError::ContextOverflow,
                "context overflow",
            ));
        }
        let mut detail = format!("{status}: {}", body.chars().take(200).collect::<String>());
        // A model that can't read an image, or one it can't read, says so in a 400: the run ends
        // with that, never retried, so the person knows to resend without it.
        if status == reqwest::StatusCode::BAD_REQUEST && body.to_lowercase().contains("image") {
            detail = format!("the model couldn't read an image ({detail})");
            return Err(Failure::fatal(ExecutionError::ImageRefused, detail));
        }
        // Credentials refused, by the provider behind the gateway (its 502 marked not worth
        // retrying) or by whatever answered directly.
        if matches!(status.as_u16(), 401 | 403)
            || (no_retry && status == reqwest::StatusCode::BAD_GATEWAY)
        {
            return Err(Failure::fatal(ExecutionError::KeyRejected, detail));
        }
        if no_retry && status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            return Err(Failure::fatal(ExecutionError::QuotaExceeded, detail));
        }
        return Err(if retryable_status(status) && !no_retry {
            Failure {
                after,
                ..Failure::transient(detail)
            }
        } else {
            Failure::fatal(ExecutionError::Unavailable, detail)
        });
    }
    let mut stream = response.bytes_stream();
    let mut reply = match config.api {
        Api::ChatCompletions => Wire::Chat(Reply::default()),
        Api::AnthropicMessages => Wire::Messages(messages_wire::Reply::default()),
    };
    let mut json_answer = false;
    let mut buffer: Vec<u8> = Vec::new();
    let (mut text, mut thinking) = (String::new(), String::new());
    let mut read = 0;
    let mut last_flush = tokio::time::Instant::now() - FLUSH_EVERY;
    let mut flush = |text: &mut String, thinking: &mut String, last: &mut tokio::time::Instant| {
        if !thinking.is_empty() {
            sink.thinking(thinking);
            thinking.clear();
            *delivered = true;
        }
        if !text.is_empty() {
            sink.text(text);
            text.clear();
            *delivered = true;
        }
        *last = tokio::time::Instant::now();
    };
    loop {
        let waiting = !text.is_empty() || !thinking.is_empty();
        let part = tokio::select! {
            part = stream.next() => part,
            _ = tokio::time::sleep_until(last_flush + FLUSH_EVERY), if waiting => {
                flush(&mut text, &mut thinking, &mut last_flush);
                continue;
            }
        };
        let Some(part) = part else { break };
        let part = part.map_err(|e| Failure::transient(format!("answer broke off: {e}")))?;
        read += part.len();
        if read > MAX_REPLY_BYTES {
            return Err(invalid("answer too long"));
        }
        buffer.extend_from_slice(&part);
        // A plain JSON answer is parsed whole at the end.
        if json_answer || buffer.first().is_some_and(|b| *b == b'{') {
            json_answer = true;
            continue;
        }
        while let Some(end) = buffer.iter().position(|b| *b == b'\n') {
            let line: Vec<u8> = buffer.drain(..=end).collect();
            let line = std::str::from_utf8(&line).map_err(|_| invalid("answer isn't UTF-8"))?;
            reply
                .line(line.trim_end(), &mut text, &mut thinking)
                .map_err(|e| Failure::fatal(e, "unreadable stream event"))?;
            if let Some(failure) = reply.failure() {
                return Err(failure);
            }
        }
        if tokio::time::Instant::now() >= last_flush + FLUSH_EVERY
            || text.len() + thinking.len() >= FLUSH_BYTES
        {
            flush(&mut text, &mut thinking, &mut last_flush);
        }
    }
    if json_answer {
        return parse_model(&buffer).map_err(|e| Failure::fatal(e, "unreadable answer"));
    }
    let rest = std::str::from_utf8(&buffer)
        .map_err(|_| invalid("answer isn't UTF-8"))?
        .to_owned();
    reply
        .line(rest.trim_end(), &mut text, &mut thinking)
        .map_err(|e| Failure::fatal(e, "unreadable stream event"))?;
    flush(&mut text, &mut thinking, &mut last_flush);
    if let Some(failure) = reply.failure() {
        return Err(failure);
    }
    if !reply.finished() {
        return Err(Failure::transient("the stream ended before the answer did"));
    }
    reply
        .finish()
        .map_err(|e| Failure::fatal(e, "answer too long"))
}
/// A chat-completions answer assembled from its stream.
#[derive(Default)]
struct Reply {
    text: String,
    calls: BTreeMap<u64, (String, String, String)>,
    usage: (u64, u64),
    finished: bool,
    truncated: bool,
}
impl Reply {
    /// One SSE line; new text and reasoning are appended to `text` and `thinking`.
    fn line(
        &mut self,
        line: &str,
        text: &mut String,
        thinking: &mut String,
    ) -> Result<(), ExecutionError> {
        let Some(data) = line.strip_prefix("data:").map(str::trim) else {
            return Ok(());
        };
        if data == "[DONE]" || data.is_empty() {
            return Ok(());
        }
        let v: Value = serde_json::from_str(data).map_err(|_| ExecutionError::InvalidResponse)?;
        let choice = &v["choices"][0];
        let delta = &choice["delta"];
        if let Some(t) = delta["content"].as_str() {
            self.text.push_str(t);
            text.push_str(t);
        }
        if let Some(t) = delta["reasoning_content"]
            .as_str()
            .or(delta["reasoning"].as_str())
        {
            thinking.push_str(t);
        }
        for c in delta["tool_calls"].as_array().into_iter().flatten() {
            let index = c["index"].as_u64().ok_or(ExecutionError::InvalidResponse)?;
            if index >= 32 {
                return Err(ExecutionError::InvalidResponse);
            }
            let item = self.calls.entry(index).or_default();
            if let Some(id) = c["id"].as_str() {
                item.0.push_str(id);
            }
            if let Some(name) = c["function"]["name"].as_str() {
                item.1.push_str(name);
            }
            if let Some(args) = c["function"]["arguments"].as_str() {
                item.2.push_str(args);
            }
        }
        if choice["finish_reason"].is_string() {
            self.finished = true;
            self.truncated = choice["finish_reason"] == "length";
        }
        if let Some(n) = v["usage"]["prompt_tokens"].as_u64() {
            self.usage.0 = n;
        }
        if let Some(n) = v["usage"]["completion_tokens"].as_u64() {
            self.usage.1 = n;
        }
        Ok(())
    }
    fn finish(self) -> Result<ModelReply, ExecutionError> {
        if !self.finished || self.text.len() > 256 * 1024 {
            return Err(ExecutionError::InvalidResponse);
        }
        let tool_calls = self
            .calls
            .into_values()
            .map(|(id, name, args)| {
                // Arguments that aren't JSON go to the tool as given, where validation reports them to the model.
                let arguments = if args.trim().is_empty() {
                    json!({})
                } else {
                    serde_json::from_str(&args).unwrap_or(Value::String(args))
                };
                ToolCall {
                    id,
                    name,
                    arguments,
                }
            })
            .collect();
        Ok(ModelReply {
            message: Message {
                tool_calls,
                ..Message::text("assistant", self.text)
            },
            input_tokens: self.usage.0,
            output_tokens: self.usage.1,
            truncated: self.truncated,
        })
    }
}
/// A whole answer: a chat-completions or Messages JSON object, or a chat-completions SSE stream.
pub fn parse_model(data: &[u8]) -> Result<ModelReply, ExecutionError> {
    let source = std::str::from_utf8(data).map_err(|_| ExecutionError::InvalidResponse)?;
    let mut reply = Reply::default();
    if source.trim_start().starts_with('{') {
        let v: Value = serde_json::from_str(source).map_err(|_| ExecutionError::InvalidResponse)?;
        if v["type"] == "message" {
            return messages_wire::parse(&v);
        }
        let m = &v["choices"][0]["message"];
        if !m.is_object() {
            return Err(ExecutionError::InvalidResponse);
        }
        reply.text = m["content"].as_str().unwrap_or("").into();
        for (index, c) in m["tool_calls"].as_array().into_iter().flatten().enumerate() {
            let field = |v: &Value| v.as_str().unwrap_or("").to_owned();
            reply.calls.insert(
                index as u64,
                (
                    field(&c["id"]),
                    field(&c["function"]["name"]),
                    field(&c["function"]["arguments"]),
                ),
            );
        }
        reply.usage = (
            v["usage"]["prompt_tokens"].as_u64().unwrap_or(0),
            v["usage"]["completion_tokens"].as_u64().unwrap_or(0),
        );
        reply.finished = true;
        reply.truncated = v["choices"][0]["finish_reason"] == "length";
    } else {
        let (mut text, mut thinking) = (String::new(), String::new());
        for line in source.lines() {
            reply.line(line, &mut text, &mut thinking)?;
        }
    }
    reply.finish()
}

/// A tool as an MCP server lists it.
#[derive(Clone, Debug)]
pub struct McpTool {
    pub name: String,
    pub description: String,
    pub input_schema: Value,
    /// The module that owns the tool, when the server serves several (the tool gateway's
    /// `/mcp/modules` puts it in `_meta`, as `t10/module`).
    pub owner: Option<String>,
}
tokio::task_local! {
    /// What belongs to one tool call: its turn, session and trace, for the tool gateway's spans
    /// and audit record. A connection may be shared, so it doesn't belong on the client.
    pub static CALL_HEADERS: Vec<(&'static str, String)>;
}
struct McpClient<'a> {
    client: &'a reqwest::Client,
    server: &'a McpServerConfig,
    session: Option<reqwest::header::HeaderValue>,
    /// The server speaks the current version, `2026-07-28`: no handshake, no session.
    current: bool,
    timeout: Duration,
    grant_token: Option<&'a str>,
    /// The last request reached the server and it answered with success.
    answered: bool,
    /// The last request named a session the server no longer has, or a version it no longer
    /// speaks, so it wasn't run.
    stale: bool,
}
/// Why an exchange failed.
struct CallError {
    status: Option<reqwest::StatusCode>,
    /// The JSON-RPC error's.
    code: Option<i64>,
    message: String,
}
impl CallError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            status: None,
            code: None,
            message: message.into(),
        }
    }
    /// The server answered, and said no for a reason that isn't who is asking or how often.
    fn refused(&self) -> bool {
        match self.status {
            Some(status) => {
                status.is_client_error() && ![401, 403, 408, 429].contains(&status.as_u16())
            }
            None => self.code.is_some(),
        }
    }
}
/// Servers that speak only the current version, by URL, as their last connection found: the next
/// one asks in that version first.
static CURRENT_ONLY: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Default::default);
/// The parameters each server's tools mark for headers, by URL and tool, as last listed.
type Marks = HashMap<String, HashMap<String, Vec<mcp_protocol::Mark>>>;
static MARKS: LazyLock<Mutex<Marks>> = LazyLock::new(Default::default);
/// Open MCP sessions by server and credential, reused between tool calls as agent-pi keeps a
/// client per grant: a call is then one request, not `initialize`, `initialized` and the call.
/// A grant's renewed token opens a session of its own; idle ones are dropped.
static SESSIONS: LazyLock<Mutex<HashMap<String, KeptSession>>> = LazyLock::new(Default::default);
const KEPT_SESSIONS: usize = 256;
const SESSION_IDLE: Duration = Duration::from_secs(300);
struct KeptSession {
    /// `None` for a server that runs without sessions.
    id: Option<reqwest::header::HeaderValue>,
    current: bool,
    used: Instant,
}
fn session_key(server: &McpServerConfig, grant_token: Option<&str>) -> String {
    format!("{}\0{}", server.url, grant_token.unwrap_or(""))
}
fn kept_session(key: &str) -> Option<(Option<reqwest::header::HeaderValue>, bool)> {
    let mut sessions = SESSIONS.lock().unwrap();
    let kept = sessions.get_mut(key)?;
    if kept.used.elapsed() > SESSION_IDLE {
        sessions.remove(key);
        return None;
    }
    kept.used = Instant::now();
    Some((kept.id.clone(), kept.current))
}
/// Keeps the client's session after a call the server answered, and drops it after one that
/// failed on the way, so the next call starts a new one.
fn settle_session(key: String, c: &McpClient<'_>) {
    let mut sessions = SESSIONS.lock().unwrap();
    if !c.answered {
        sessions.remove(&key);
        return;
    }
    sessions.retain(|_, s| s.used.elapsed() <= SESSION_IDLE);
    if sessions.len() >= KEPT_SESSIONS
        && !sessions.contains_key(&key)
        && let Some(oldest) = sessions
            .iter()
            .min_by_key(|(_, s)| s.used)
            .map(|(k, _)| k.clone())
    {
        sessions.remove(&oldest);
    }
    sessions.insert(
        key,
        KeptSession {
            id: c.session.clone(),
            current: c.current,
            used: Instant::now(),
        },
    );
}
impl McpClient<'_> {
    fn request(&self, body: &Value) -> reqwest::RequestBuilder {
        // Operator credentials stay in the host. Never forward caller bearer tokens.
        let mut r = self
            .client
            .post(&self.server.url)
            .timeout(self.timeout)
            .header("accept", "application/json, text/event-stream")
            .json(body);
        if self.current {
            r = r.header("mcp-protocol-version", mcp_protocol::CURRENT);
            let (method, params) = (body["method"].as_str().unwrap_or_default(), &body["params"]);
            for (name, value) in mcp_protocol::request_headers(method, params) {
                r = r.header(name, value);
            }
            if method == "tools/call" {
                let marks = MARKS
                    .lock()
                    .unwrap()
                    .get(&self.server.url)
                    .and_then(|tools| tools.get(params["name"].as_str().unwrap_or_default()))
                    .cloned()
                    .unwrap_or_default();
                for (name, value) in mcp_protocol::mark_headers(&marks, &params["arguments"]) {
                    r = r.header(name, value);
                }
            }
        } else {
            r = r.header("mcp-protocol-version", "2025-03-26");
        }
        for (name, value) in &self.server.headers {
            r = r.header(name, value);
        }
        if let McpAuth::Bearer { token, .. } = &self.server.auth {
            r = r.bearer_auth(token);
        } else if let McpAuth::Grant { token_header } = &self.server.auth
            && let Some(token) = self.grant_token
        {
            let header = token_header.as_deref().unwrap_or("Authorization");
            let value = if header.eq_ignore_ascii_case("authorization") {
                format!("Bearer {token}")
            } else {
                token.to_string()
            };
            r = r.header(header, value);
            // Only grant servers get these: they're t10's own, and the gateway strips them before
            // a tenant's server.
            for (name, value) in CALL_HEADERS.try_with(Clone::clone).unwrap_or_default() {
                r = r.header(name, value);
            }
        }
        if let Some(s) = &self.session {
            r = r.header("mcp-session-id", s);
        }
        r
    }
    /// One JSON-RPC exchange over Streamable HTTP; the response may be JSON or an SSE stream.
    async fn call(&mut self, id: u64, method: &str, params: Value) -> Result<Value, CallError> {
        let params = if self.current {
            mcp_protocol::with_client_meta(params)
        } else {
            params
        };
        let response = self
            .request(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .send()
            .await
            .map_err(|e| {
                CallError::new(if e.is_timeout() {
                    "the tool server timed out"
                } else {
                    "the tool server is unreachable"
                })
            })?;
        let status = response.status();
        self.answered = status.is_success();
        // MCP answers 404 for a session it ended; some servers say 400.
        self.stale = self.session.is_some()
            && matches!(
                status,
                reqwest::StatusCode::NOT_FOUND | reqwest::StatusCode::BAD_REQUEST
            );
        if !self.current
            && let Some(s) = response.headers().get("mcp-session-id")
        {
            self.session = Some(s.clone());
        }
        if status.is_client_error() {
            let mut error = refusal(response).await;
            self.stale |= mcp_protocol::version_refused(error.code, &error.message, self.current);
            // Who may list is told by the status, whatever else the body says.
            let who = matches!(status.as_u16(), 401 | 403);
            if !self.current || error.code.is_none() || who {
                error.message = format!("the tool server answered HTTP {status}");
            }
            return Err(error);
        }
        let sse = response
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.starts_with("text/event-stream"));
        let bytes = bounded(response, 1024 * 1024)
            .await
            .map_err(|_| CallError::new(format!("the tool server answered HTTP {status}")))?;
        let text = String::from_utf8(bytes)
            .map_err(|_| CallError::new("the tool server's answer is not UTF-8"))?;
        let message = if sse {
            text.lines()
                .filter_map(|l| l.strip_prefix("data:").map(str::trim))
                .filter_map(|l| serde_json::from_str::<Value>(l).ok())
                .find(|v| v["id"] == json!(id))
                .ok_or_else(|| CallError::new("the tool server's stream has no answer"))?
        } else {
            serde_json::from_str(&text)
                .map_err(|_| CallError::new("the tool server's answer is not JSON"))?
        };
        if let Some(error) = message.get("error") {
            let error = CallError {
                status: None,
                code: Some(error["code"].as_i64().unwrap_or_default()),
                message: error["message"]
                    .as_str()
                    .unwrap_or("the tool server returned an error")
                    .to_owned(),
            };
            self.stale |= mcp_protocol::version_refused(error.code, &error.message, self.current);
            return Err(error);
        }
        message
            .get("result")
            .cloned()
            .ok_or_else(|| CallError::new("the tool server's answer has no result"))
    }
    /// Connects in the version the server speaks: `initialize` first, so a server of an older
    /// version sees what it always saw, and `server/discover` when that's refused.
    async fn open<'a>(
        client: &'a reqwest::Client,
        server: &'a McpServerConfig,
        timeout: Duration,
        grant_token: Option<&'a str>,
    ) -> Result<McpClient<'a>, CallError> {
        let mut c = McpClient {
            client,
            server,
            session: None,
            current: false,
            timeout,
            grant_token,
            answered: false,
            stale: false,
        };
        let known = CURRENT_ONLY.lock().unwrap().contains(&server.url);
        if known {
            match c.discover().await {
                Err(e) if e.refused() => {
                    CURRENT_ONLY.lock().unwrap().remove(&server.url);
                }
                other => return other.map(|()| c),
            }
        }
        match c.initialize().await {
            Err(e) if e.refused() && !known => {
                // The refusal says more than what a server that has never heard of it answers.
                c.discover().await.map_err(|_| e)?;
                CURRENT_ONLY.lock().unwrap().insert(server.url.clone());
                Ok(c)
            }
            other => other.map(|()| c),
        }
    }
    async fn initialize(&mut self) -> Result<(), CallError> {
        self.current = false;
        let result = self.call(1, "initialize", json!({"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"agent-ti","version":env!("CARGO_PKG_VERSION")}}))
            .await?;
        if result["protocolVersion"] == mcp_protocol::CURRENT {
            // It has no handshake, so a server that answers one in it means the other way.
            return Err(CallError {
                status: None,
                code: Some(mcp_protocol::UNSUPPORTED_VERSION),
                message: "the tool server answered initialize in a version without it".into(),
            });
        }
        let response = self
            .request(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .send()
            .await
            .map_err(|e| CallError::new(e.to_string()))?;
        if !response.status().is_success() {
            return Err(CallError::new(format!(
                "initialized: HTTP {}",
                response.status()
            )));
        }
        Ok(())
    }
    async fn discover(&mut self) -> Result<(), CallError> {
        self.current = true;
        self.session = None;
        let result = self.call(1, "server/discover", json!({})).await?;
        let speaks = result["supportedVersions"]
            .as_array()
            .is_some_and(|all| all.iter().any(|v| v == mcp_protocol::CURRENT));
        if speaks {
            Ok(())
        } else {
            Err(CallError {
                status: None,
                code: Some(mcp_protocol::UNSUPPORTED_VERSION),
                message: "the tool server speaks no version of MCP this client does".into(),
            })
        }
    }
    /// Every tool, and what they mark for headers, kept for the calls. A tool whose marks break
    /// the specification's rules is left out: a server of the current version would refuse it.
    async fn list(&mut self) -> Result<Vec<McpTool>, CallError> {
        let mut tools = Vec::new();
        let mut marked = HashMap::new();
        let mut cursor: Option<String> = None;
        for page in 0..20 {
            let params = cursor.as_ref().map_or(json!({}), |c| json!({"cursor":c}));
            let result = self.call(2 + page, "tools/list", params).await?;
            for t in result["tools"].as_array().into_iter().flatten() {
                let Some(name) = t["name"].as_str() else {
                    continue;
                };
                if self.current {
                    match mcp_protocol::marks(&t["inputSchema"]) {
                        Ok(marks) if marks.is_empty() => {}
                        Ok(marks) => {
                            marked.insert(name.to_owned(), marks);
                        }
                        Err(reason) => {
                            tracing::warn!(server = %self.server.name, tool = name, %reason, "tool left out");
                            continue;
                        }
                    }
                }
                let description = t["description"]
                    .as_str()
                    .or(t["title"].as_str())
                    .unwrap_or(name)
                    .trim();
                tools.push(McpTool {
                    name: name.into(),
                    description: description.into(),
                    input_schema: if t["inputSchema"].is_object() {
                        t["inputSchema"].clone()
                    } else {
                        json!({"type":"object"})
                    },
                    owner: t["_meta"]["t10/module"]
                        .as_str()
                        .filter(|o| !o.is_empty())
                        .map(str::to_owned),
                });
            }
            cursor = result["nextCursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        let mut all = MARKS.lock().unwrap();
        if marked.is_empty() {
            all.remove(&self.server.url);
        } else {
            all.insert(self.server.url.clone(), marked);
        }
        Ok(tools)
    }
    async fn call_tool(&mut self, params: Value) -> Result<Value, CallError> {
        let result = self.call(2, "tools/call", params.clone()).await;
        let mismatch = |e: &CallError| e.code == Some(mcp_protocol::HEADER_MISMATCH);
        if !self.current || !result.as_ref().is_err_and(mismatch) {
            return result;
        }
        // The tool marks other parameters than this process knows of, and didn't run. A tenant's
        // connector is never listed here first.
        self.list().await?;
        self.call(2, "tools/call", params).await
    }
}
/// What a 4xx answer's body says.
async fn refusal(response: reqwest::Response) -> CallError {
    const MOST: usize = 64 * 1024;
    let status = response.status();
    let mut body = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(Ok(part)) = stream.next().await {
        body.extend_from_slice(&part);
        if body.len() > MOST {
            body.truncate(MOST);
            break;
        }
    }
    let error = serde_json::from_slice::<Value>(&body).unwrap_or_default()["error"].take();
    CallError {
        status: Some(status),
        code: error["code"].as_i64(),
        message: error["message"].as_str().map_or_else(
            || String::from_utf8_lossy(&body).into_owned(),
            str::to_owned,
        ),
    }
}
pub async fn mcp_list(
    client: &reqwest::Client,
    server: &McpServerConfig,
    grant_token: Option<&str>,
) -> Result<Vec<McpTool>, String> {
    async {
        McpClient::open(client, server, Duration::from_secs(10), grant_token)
            .await?
            .list()
            .await
    }
    .await
    .map_err(|e: CallError| e.message)
}
/// Calls a tool. A failure of the call (an MCP error, `isError`, a timeout, an unreachable server)
/// is a result with `is_error` for the model, not an error of the run.
pub async fn mcp_call(
    client: &reqwest::Client,
    server: &McpServerConfig,
    name: &str,
    args: Value,
    grant_token: Option<&str>,
    meta: Option<Value>,
) -> ToolOutcome {
    match mcp_result(client, server, name, args, grant_token, meta).await {
        Ok(result) => outcome_of(&result),
        Err(message) => ToolOutcome::error(message),
    }
}
/// `mcp_call`, answering the tool's result as the server sent it. An `isError` result is one.
pub async fn mcp_result(
    client: &reqwest::Client,
    server: &McpServerConfig,
    name: &str,
    args: Value,
    grant_token: Option<&str>,
    meta: Option<Value>,
) -> Result<Value, String> {
    let timeout = Duration::from_millis(server.call_timeout_ms);
    let mut params = json!({"name": name, "arguments": args});
    if let Some(m) = meta {
        params["_meta"] = m;
    }
    let key = session_key(server, grant_token);
    let result = async {
        if let Some((session, current)) = kept_session(&key) {
            let mut c = McpClient {
                client,
                server,
                session,
                current,
                timeout,
                grant_token,
                answered: false,
                stale: false,
            };
            let result = c.call_tool(params.clone()).await;
            // A session the server has ended didn't run the call, nor did a version it no longer
            // speaks, so it goes again on a new connection.
            if !c.stale {
                settle_session(key, &c);
                return result.map(|r| (r, c.current));
            }
            SESSIONS.lock().unwrap().remove(&key);
        }
        let mut c = McpClient::open(client, server, timeout, grant_token).await?;
        let result = c.call_tool(params).await;
        settle_session(key, &c);
        result.map(|r| (r, c.current))
    }
    .await;
    let (result, current) = result.map_err(|e| e.message)?;
    match mcp_protocol::not_final(&result).filter(|_| current) {
        Some(message) => Err(message.to_string()),
        None => Ok(result),
    }
}

/// Image types a tool result may hand the model, as a prompt may.
const TOOL_IMAGE_TYPES: [&str; 4] = ["image/png", "image/jpeg", "image/webp", "image/gif"];
/// The most one tool image may hold, decoded.
const TOOL_IMAGE_BYTES: usize = 5 * 1024 * 1024;

/// A tool's MCP result as the model reads it: its text blocks joined, other blocks as their JSON,
/// and its pictures as images, never as base64 text. A picture of another type, or over the
/// limit, becomes a note.
pub fn outcome_of(result: &Value) -> ToolOutcome {
    let blocks = result["content"].as_array().cloned().unwrap_or_default();
    let mut text: Vec<String> = vec![];
    let mut images = vec![];
    for b in &blocks {
        match b["type"].as_str() {
            Some("text") => text.push(b["text"].as_str().unwrap_or("").to_owned()),
            Some("image") => {
                let mime = b["mimeType"].as_str().unwrap_or("");
                let data = b["data"].as_str().unwrap_or("");
                let decoded = data.len() / 4 * 3;
                if TOOL_IMAGE_TYPES.contains(&mime)
                    && !data.is_empty()
                    && decoded <= TOOL_IMAGE_BYTES
                {
                    images.push(ImageRef {
                        id: String::new(),
                        mime_type: mime.to_owned(),
                        data: Some(data.to_owned()),
                    });
                } else {
                    text.push(omitted_image(if mime.is_empty() { "image" } else { mime }));
                }
            }
            _ => text.push(b.to_string()),
        }
    }
    let content =
        if text.is_empty() && images.is_empty() && result.get("structuredContent").is_some() {
            result["structuredContent"].to_string()
        } else {
            text.join("\n")
        };
    ToolOutcome {
        content,
        is_error: result["isError"] == true,
        images,
    }
}

/// pi-ai's `isContextOverflow` for an error body: a provider's way of saying the request is longer
/// than the model's context window, and not a rate limit.
pub fn context_overflow(body: &str) -> bool {
    static OVERFLOW: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(concat!(
            r"(?i)prompt (?:is )?too long|prompt exceeds max length|request_too_large|",
            r"input is too long for requested model|exceeds the context window|",
            r"exceeds (?:the )?(?:model'?s )?maximum context length(?: of [\d,]+ tokens?|\s*\([\d,]+\))|",
            r"input token count.*exceeds the maximum|maximum prompt length is \d+|",
            r"reduce the length of the messages|maximum context length is \d+ tokens|",
            r"exceeds (?:the )?maximum allowed input length of [\d,]+ tokens?|",
            r"input \(\d+ tokens\) is longer than the model'?s context length \(\d+ tokens\)|",
            r"exceeds the limit of \d+|exceeds the available context size|greater than the context length|",
            r"context window exceeds limit|exceeded model token limit|too large for model with \d+ maximum context length|",
            r"prompt has [\d,]+ tokens?, but the configured context size is [\d,]+ tokens?|",
            r"model_context_window_exceeded|prompt too long; exceeded (?:max )?context length|",
            r"range of input length should be|context[_ ]length[_ ]exceeded|too many tokens|token limit exceeded"
        ))
        .unwrap()
    });
    static NOT: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
            r"(?i)^(Throttling error|Service unavailable):|rate limit|too many requests",
        )
        .unwrap()
    });
    let mut end = body.len().min(64 * 1024);
    while !body.is_char_boundary(end) {
        end -= 1;
    }
    let body = &body[..end];
    !NOT.is_match(body) && OVERFLOW.is_match(body)
}

#[cfg(test)]
mod tool_image_tests {
    use super::*;

    // A picture of a type the model can't read, or past 5 MB, is a note; others are images, and
    // none is text.
    #[test]
    fn a_tool_results_pictures_become_images_or_notes() {
        let big = "A".repeat(8 * 1024 * 1024);
        let out = outcome_of(&json!({"content": [
            {"type": "text", "text": "done"},
            {"type": "image", "data": "iVBORw0KGgo=", "mimeType": "image/png"},
            {"type": "image", "data": "PHN2Zz4=", "mimeType": "image/svg+xml"},
            {"type": "image", "data": big, "mimeType": "image/png"},
        ]}));
        assert_eq!(out.images.len(), 1);
        assert_eq!(out.images[0].data.as_deref(), Some("iVBORw0KGgo="));
        assert_eq!(
            out.content,
            "done\n[image omitted: image/svg+xml]\n[image omitted: image/png]"
        );
    }

    // Chat Completions: the tool message names the picture, and one user message after the
    // round's tool messages carries it.
    #[test]
    fn chat_completions_sends_a_rounds_pictures_after_its_tool_messages() {
        let shot = Message {
            images: vec![ImageRef {
                id: String::new(),
                mime_type: "image/png".into(),
                data: Some("iVBORw0KGgo=".into()),
            }],
            ..Message::tool("c1", ToolOutcome::ok("saved"))
        };
        let out = chat_messages(&[
            Message::text("user", "look"),
            shot,
            Message::tool("c2", ToolOutcome::ok("other")),
            Message::text("assistant", "seen"),
        ]);
        assert_eq!(out.len(), 5);
        assert_eq!(out[1]["content"], "saved\n[image 1 follows]");
        assert_eq!(out[2]["role"], "tool");
        assert_eq!(out[3]["role"], "user");
        assert_eq!(
            out[3]["content"][1]["image_url"]["url"],
            "data:image/png;base64,iVBORw0KGgo="
        );
        assert_eq!(out[4]["role"], "assistant");
    }
}
