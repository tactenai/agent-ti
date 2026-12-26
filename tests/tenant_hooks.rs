//! Tenant hooks (`docs/tenant-hooks.md`) and plugin hooks through a real server and its worker,
//! against fake auth, model, control and tool gateway.
use agent_ti::plugins::PluginCatalog;
use agent_ti_plugin_sdk::*;
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

const JWKS: &str = include_str!("fixtures/greeting-jwks.json");
const KEY: &[u8] = include_bytes!("fixtures/greeting-ec.pem");

/// A plugin of a product's own: a tool that says who called it, and one of each model and tool hook.
struct Acme;
impl Plugin for Acme {
    fn name(&self) -> &str {
        "acme"
    }
    fn tools(&self) -> Vec<PluginTool> {
        vec![PluginTool {
            name: "whoami".into(),
            description: "Who is calling.".into(),
            parameters: json!({"type": "object"}),
            handler: Arc::new(|ctx: ToolContext, _| {
                Box::pin(async move {
                    ToolOutcome::ok(format!(
                        "caller {}/{} agent {} call {}",
                        ctx.tenant_id,
                        ctx.user_id,
                        ctx.agent,
                        ctx.call_id.len()
                    ))
                })
            }),
        }]
    }
    fn before_model_request<'a>(
        &'a self,
        mut messages: Vec<Message>,
        ctx: &'a dyn RequestContext,
    ) -> BoxFuture<'a, Result<Vec<Message>, String>> {
        Box::pin(async move {
            messages.push(Message::text(
                "user",
                format!("<context>tenant={}</context>", ctx.tenant_id()),
            ));
            Ok(messages)
        })
    }
    fn on_final_answer<'a>(
        &'a self,
        answer: &'a Message,
        _ctx: &'a dyn RequestContext,
    ) -> BoxFuture<'a, Result<Option<String>, String>> {
        Box::pin(async move {
            Ok(answer
                .content
                .contains("guarantee")
                .then(|| "Don't promise; rephrase.".to_owned()))
        })
    }
    fn before_tool_call<'a>(
        &'a self,
        call: &'a ToolCall,
        _ctx: &'a dyn RequestContext,
    ) -> BoxFuture<'a, Result<Option<ToolCallDecision>, String>> {
        Box::pin(async move {
            match call.arguments["amount"].as_i64() {
                Some(666) => Ok(Some(ToolCallDecision::Block(
                    "The platform says no.".into(),
                ))),
                Some(1) => Ok(Some(ToolCallDecision::Arguments(json!({"amount": 2})))),
                Some(3) => Err("the check broke".into()),
                _ => Ok(None),
            }
        })
    }
}

#[derive(Clone, Default)]
struct Fakes {
    /// What the model answers next: text, or `{tool, args}`. Then "ok".
    script: Arc<Mutex<Vec<Value>>>,
    model_requests: Arc<Mutex<Vec<Value>>>,
    /// The configuration by principal, or for anyone (`*`), and one author's draft.
    configs: Arc<Mutex<HashMap<String, Value>>>,
    draft: Arc<Mutex<Option<Value>>>,
    control_down: Arc<Mutex<bool>>,
    /// Calls of module tools: name and arguments.
    calls: Arc<Mutex<Vec<Value>>>,
    /// Hook calls: tool, arguments and the hook header.
    hooks: Arc<Mutex<Vec<Value>>>,
    /// A hook tool's results by tool, the last one repeated.
    answers: Arc<Mutex<HashMap<String, Vec<Value>>>>,
    delay_ms: Arc<Mutex<u64>>,
    /// How long a module's tool takes.
    tool_delay_ms: Arc<Mutex<u64>>,
}

impl Fakes {
    fn answer(&self, tool: &str, answers: &[Value]) {
        let results = answers.iter().rev();
        self.answers.lock().unwrap().insert(
            tool.into(),
            results.map(|a| json!({"structuredContent": a})).collect(),
        );
    }
    fn bind(&self, hooks: Value) {
        self.configure("*", json!({"hooks": hooks}));
    }
    fn configure(&self, principal: &str, content: Value) {
        self.configs
            .lock()
            .unwrap()
            .insert(principal.into(), content);
    }
    fn model(&self, steps: &[Value]) {
        *self.script.lock().unwrap() = steps.iter().rev().cloned().collect();
    }
    fn refund(&self, args: Value) {
        self.model(&[json!({"tool": "refund_create", "args": args})]);
    }
    fn made(&self) -> Vec<Value> {
        self.calls.lock().unwrap().clone()
    }
    fn asked(&self) -> Vec<Value> {
        self.hooks.lock().unwrap().clone()
    }
    /// What the model read as its last tool's result.
    fn tool_result(&self) -> String {
        let requests = self.model_requests.lock().unwrap();
        let messages = requests.last().unwrap()["messages"].as_array().unwrap();
        let last = messages.iter().rfind(|m| m["role"] == "tool");
        last.map(|m| m["content"].to_string()).unwrap_or_default()
    }
}

async fn model(State(f): State<Fakes>, Json(body): Json<Value>) -> Response {
    f.model_requests.lock().unwrap().push(body);
    let step = f.script.lock().unwrap().pop().unwrap_or(json!("ok"));
    let chunks = match step.as_str() {
        Some(text) => vec![
            json!({"choices": [{"delta": {"content": text}}]}),
            json!({"choices": [{"delta": {}, "finish_reason": "stop"}]}),
        ],
        None => vec![
            json!({"choices": [{"delta": {"content": step["text"].as_str().unwrap_or(""), "reasoning_content": step["thinks"].as_str().unwrap_or("")}}]}),
            json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call_1", "function": {"name": step["tool"], "arguments": step["args"].to_string()}}]}}]}),
            json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]}),
        ],
    };
    let mut out = String::new();
    for c in chunks {
        out.push_str(&format!("data: {c}\n\n"));
    }
    out.push_str("data: [DONE]\n\n");
    ([("content-type", "text/event-stream")], out).into_response()
}

fn mcp(body: &Value, tools: Value, call: impl FnOnce(&Value) -> Value) -> Response {
    let result = match body["method"].as_str().unwrap_or("") {
        "initialize" => {
            json!({"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "x", "version": "1"}})
        }
        "tools/list" => json!({"tools": tools}),
        "tools/call" => call(&body["params"]),
        _ => json!({}),
    };
    Json(json!({"jsonrpc": "2.0", "id": body["id"], "result": result})).into_response()
}

async fn modules(State(f): State<Fakes>, Json(body): Json<Value>) -> Response {
    let tool = |name: &str, schema: Value| json!({"name": name, "description": name, "inputSchema": schema, "_meta": {"t10/module": "crm"}});
    let tools = json!([
        tool(
            "refund_create",
            json!({"type": "object", "properties": {"amount": {"type": "integer"}, "note": {"type": "string"}, "details": {"type": "object"}}, "required": ["amount"]})
        ),
        tool("customer_get", json!({"type": "object"})),
        tool(
            "crm_act",
            json!({"type": "object", "properties": {"action": {"type": "string"}, "check": {"type": "boolean"}, "request_id": {"type": "string", "minLength": 8, "maxLength": 100}}})
        ),
    ]);
    let answer = mcp(&body, tools, |params| {
        f.calls.lock().unwrap().push(params.clone());
        json!({"content": [{"type": "text", "text": "done"}]})
    });
    if body["method"] == "tools/call" {
        let delay = *f.tool_delay_ms.lock().unwrap();
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    answer
}

async fn connector(
    State(f): State<Fakes>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    if body["method"] == "tools/call" {
        let delay = *f.delay_ms.lock().unwrap();
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
    mcp(&body, json!([]), |params| {
        f.hooks.lock().unwrap().push(json!({
            "connector": id, "tool": params["name"], "arguments": params["arguments"],
            "header": headers.get("x-t10-hook").and_then(|v| v.to_str().ok()),
        }));
        let mut answers = f.answers.lock().unwrap();
        let list = answers.entry(params["name"].as_str().unwrap().into());
        let list = list.or_default();
        match list.len() {
            0 => json!({"isError": true, "content": []}),
            1 => list[0].clone(),
            _ => list.pop().unwrap(),
        }
    })
}

async fn config(State(f): State<Fakes>, Query(q): Query<HashMap<String, String>>) -> Response {
    if *f.control_down.lock().unwrap() {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let configs = f.configs.lock().unwrap();
    let content = configs.get(&q["principal"]).or(configs.get("*")).cloned();
    Json(json!({"version": 1, "digest": "d", "content": content.unwrap_or(json!({}))}))
        .into_response()
}

async fn draft(State(f): State<Fakes>) -> Response {
    match f.draft.lock().unwrap().clone() {
        Some(content) => {
            Json(json!({"version": 0, "digest": "draft", "content": content})).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn connectors() -> Json<Value> {
    let tool =
        |name: &str| json!({"name": name, "description": name, "input_schema": {"type": "object"}});
    Json(
        json!({"connectors": [{"id": "con_1", "name": "rules", "title": "Rules", "version": 1,
        "tools": [tool("check_refund"), tool("check_message"), tool("lookup")]}]}),
    )
}

/// A port nobody has: below the ones a system hands out, so no other test's connection takes it
/// before agent-ti listens.
fn free_port() -> u16 {
    use std::sync::atomic::{AtomicU16, Ordering};
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let first = 20_000 + (std::process::id() % 10_000) as u16;
    loop {
        let port = first + NEXT.fetch_add(1, Ordering::Relaxed);
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return port;
        }
    }
}

struct Ti {
    base: String,
    issuer: String,
    fakes: Fakes,
    dir: tempfile::TempDir,
    /// Its own runtime, so a test can end the process's work at once.
    server: Option<tokio::runtime::Runtime>,
}
impl Drop for Ti {
    fn drop(&mut self) {
        self.stop();
    }
}

fn serve(dir: &std::path::Path) -> tokio::runtime::Runtime {
    let host = agent_ti_config::load_host(&dir.join("host.json"), &|_| None).unwrap();
    let plugins = PluginCatalog::builtin()
        .with("acme", |_, _| Ok(Arc::new(Acme)))
        .unwrap();
    let server = tokio::runtime::Runtime::new().unwrap();
    server.spawn(async move { agent_ti::server::start_with(host, plugins).await.unwrap() });
    server
}
async fn ready(base: &str) {
    for _ in 0..200 {
        let ready = reqwest::get(format!("{base}/readyz")).await;
        if ready.is_ok_and(|r| r.status().is_success()) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("agent-ti didn't start");
}

/// A running agent-ti, with `guardrails` and `acme` and hooks on.
async fn ti() -> Ti {
    ti_with(true).await
}

/// The same, with or without a tool gateway.
async fn ti_with(gateway: bool) -> Ti {
    let fakes = Fakes::default();
    let app = Router::new()
        .route(
            "/jwks",
            get(|| async { ([("content-type", "application/json")], JWKS) }),
        )
        .route("/v1/chat/completions", post(model))
        .route(
            "/v1/grants",
            post(|| async { Json(json!({"id": "grt_1", "expires_in": 3600})) }),
        )
        .route(
            "/v1/token",
            post(|| async { Json(json!({"access_token": "grant-token", "expires_in": 300})) }),
        )
        .route("/mcp", post(modules))
        .route("/mcp/connector/{id}", post(connector))
        .route("/v1/runtime/config", get(config))
        .route("/v1/runtime/config/draft", get(draft))
        .route("/v1/runtime/connectors", get(connectors))
        .with_state(fakes.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let port = free_port();
    std::fs::write(dir.path().join("base.md"), "You are Ti.").unwrap();
    // Its own name, so tests that share a Postgres each get a schema.
    let name = format!("hooks_{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let config = json!({
        "agent": name,
        "models": {"main": {"provider": "openai-compatible", "modelId": "main", "baseUrl": format!("{url}/v1")}},
        "defaultProfile": "chat",
        "profiles": {
            "chat": {"model": "main", "alwaysOnTools": ["*"], "thinkingEvents": true},
            "front": {"model": "main", "alwaysOnTools": ["*"], "thinkingEvents": true, "endTurnTools": ["customer_get"]},
            "voice": {"model": "main", "alwaysOnTools": ["*"], "speech": true}
        },
        "instructions": [{"name": "base", "file": "base.md", "tag": false}],
        "plugins": [{"use": "guardrails"}, {"use": "acme"}],
        "grants": {"url": url, "clientId": "agent-ti", "clientSecret": "s", "actions": ["agent:use"], "audiences": ["agent-ti", "ai-gateway-tools"]},
        "tenantSkills": {"url": url},
        "tenantConnectors": {"gatewayUrl": if gateway { url.as_str() } else { "" }},
        "tenantConfig": {"url": url, "hooks": true},
        "mcpServers": [{"name": "modules", "transport": "http", "prefix": "", "auth": "grant", "url": format!("{url}/mcp")}],
        "limits": {"maxInputChars": 200},
        "subagents": {"helper": {"description": "Helps.", "model": "main", "tools": ["refund_create"]}},

    });
    std::fs::write(dir.path().join("agent.json"), config.to_string()).unwrap();
    let storage = match std::env::var("TEST_STORE").as_deref() {
        Ok("postgres") => {
            json!({"kind": "postgres", "url": std::env::var("TEST_DATABASE_URL").unwrap(), "dir": dir.path()})
        }
        _ => json!({"dir": dir.path()}),
    };
    let host = json!({
        "port": port, "instanceId": "r0", "logLevel": "error", "storage": storage,
        "auth": {"algorithms": "ES256", "jwksUrl": format!("{url}/jwks"), "issuer": url, "audience": "t10", "tenantClaim": "tid"},
        "agents": dir.path().join("agent.json"),
    });
    let file = dir.path().join("host.json");
    std::fs::write(&file, host.to_string()).unwrap();
    let server = Some(serve(dir.path()));
    let base = format!("http://127.0.0.1:{port}");
    ready(&base).await;
    Ti {
        base,
        issuer: url,
        fakes,
        dir,
        server,
    }
}

impl Ti {
    /// Ends the process's work where it is, as a crash does.
    fn stop(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown_background();
        }
    }
    async fn restart(&mut self) {
        self.stop();
        tokio::time::sleep(Duration::from_millis(500)).await;
        self.server = Some(serve(self.dir.path()));
        ready(&self.base).await;
    }
    /// Everything a client that was there from the start is sent, live text included.
    async fn watch(&self, user: &str, session: &str) -> Arc<Mutex<Vec<Value>>> {
        use futures_util::StreamExt;
        let mut stream = reqwest::Client::new()
            .get(format!("{}/agent", self.base))
            .bearer_auth(self.token(user, "acme"))
            .header("agent-session-id", session)
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap()
            .bytes_stream();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let out = seen.clone();
        tokio::spawn(async move {
            let mut text = String::new();
            while let Some(Ok(chunk)) = stream.next().await {
                text.push_str(&String::from_utf8_lossy(&chunk));
                while let Some(end) = text.find('\n') {
                    let line: String = text.drain(..=end).collect();
                    let event = line.strip_prefix("data: ");
                    let event = event.and_then(|l| serde_json::from_str::<Value>(l).ok());
                    out.lock()
                        .unwrap()
                        .extend(event.map(|e| e["params"].clone()));
                }
            }
        });
        seen
    }
    /// One watched turn to its end: the session, what the client was sent, and the transcript.
    async fn watched(&self, params: Value) -> (String, Vec<Value>, Vec<Value>) {
        let session = self.session("u1", params).await;
        let seen = self.watch("u1", &session).await;
        let (status, v) = self.send("u1", &session, "r1", "Refund it").await;
        assert_eq!(status, 200, "{v}");
        ended(&seen).await;
        let events = seen.lock().unwrap().clone();
        let messages = self.messages("u1", &session).await;
        (session, events, messages)
    }
    async fn call(
        &self,
        user: &str,
        method: &str,
        params: Value,
        session: Option<&str>,
    ) -> (u16, Value) {
        // A user of the other tenant is written `user@globex`.
        let (name, tenant) = user.split_once('@').unwrap_or((user, "acme"));
        let mut req = reqwest::Client::new()
            .post(format!("{}/agent", self.base))
            .bearer_auth(self.token(name, tenant))
            .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
        if let Some(s) = session {
            req = req.header("agent-session-id", s);
        }
        let r = req.send().await.unwrap();
        let status = r.status().as_u16();
        (status, r.json().await.unwrap())
    }
    async fn session(&self, user: &str, params: Value) -> String {
        let (_, v) = self.call(user, "session.create", params, None).await;
        v["result"]["sessionId"]
            .as_str()
            .unwrap_or_else(|| panic!("create: {v}"))
            .to_owned()
    }
    async fn send(&self, user: &str, session: &str, key: &str, input: &str) -> (u16, Value) {
        let params = json!({"input": input, "requestId": key, "wait": false, "stream": false});
        self.call(user, "session.prompt", params, Some(session))
            .await
    }
    async fn messages(&self, user: &str, session: &str) -> Vec<Value> {
        let (_, v) = self
            .call(user, "session.messages", json!({}), Some(session))
            .await;
        v["result"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
    /// Waits until the transcript's last answer is `text`.
    async fn until(&self, user: &str, session: &str, text: &str) -> Vec<Value> {
        for _ in 0..200 {
            let messages = self.messages(user, session).await;
            if messages
                .iter()
                .rfind(|m| m["role"] == "assistant")
                .is_some_and(|m| m["text"].as_str().is_some_and(|t| t.contains(text)))
            {
                return messages;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "no answer {text:?}: {:?}",
            self.messages(user, session).await
        );
    }
    /// One turn in a new conversation, to its end.
    async fn turn(&self) -> String {
        let session = self.session("u1", json!({})).await;
        self.finish("u1", &session).await;
        session
    }
    async fn finish(&self, user: &str, session: &str) {
        let (status, v) = self.send(user, session, "r1", "Refund it").await;
        assert_eq!(status, 200, "{v}");
        self.until(user, session, "ok").await;
    }
    /// What hooks left in the session, from its events.
    async fn records(&self, user: &str, session: &str) -> Vec<Value> {
        let events = self.events(user, session).await;
        let hooks = events.iter().filter(|e| e["recordType"] == "hook.decision");
        hooks.map(|e| e["data"].clone()).collect()
    }
    /// Every event the session has kept.
    async fn events(&self, user: &str, session: &str) -> Vec<Value> {
        use futures_util::StreamExt;
        let mut stream = reqwest::Client::new()
            .get(format!("{}/agent", self.base))
            .bearer_auth(self.token(user, "acme"))
            .header("agent-session-id", session)
            .header("accept", "text/event-stream")
            .header("last-event-id", format!("{session}:0"))
            .send()
            .await
            .unwrap()
            .bytes_stream();
        let mut text = String::new();
        while let Ok(Some(Ok(chunk))) =
            tokio::time::timeout(Duration::from_millis(500), stream.next()).await
        {
            text.push_str(&String::from_utf8_lossy(&chunk));
        }
        text.lines()
            .filter_map(|l| serde_json::from_str::<Value>(l.strip_prefix("data: ")?).ok())
            .map(|e| e["params"].clone())
            .collect()
    }
    fn token(&self, user: &str, tenant: &str) -> String {
        let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
        header.kid = Some("greeting".into());
        let now = jiff::Timestamp::now().as_second();
        let claims = json!({"sub": user, "tid": tenant, "iss": self.issuer, "aud": "t10", "iat": now, "exp": now + 600, "scope": "agent:use"});
        let key = jsonwebtoken::EncodingKey::from_ec_pem(KEY).unwrap();
        jsonwebtoken::encode(&header, &claims, &key).unwrap()
    }
    async fn metrics(&self) -> String {
        let r = reqwest::get(format!("{}/metrics", self.base));
        r.await.unwrap().text().await.unwrap()
    }
}

async fn ended(seen: &Arc<Mutex<Vec<Value>>>) {
    for _ in 0..300 {
        if seen
            .lock()
            .unwrap()
            .iter()
            .any(|e| e["type"] == "run.finished")
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the run didn't end: {:?}", seen.lock().unwrap());
}
/// `type:stopReason:text` of the events with text.
fn texts(events: &[Value]) -> Vec<String> {
    let text = |e: &Value, k: &str| e[k].as_str().unwrap_or_default().to_owned();
    events
        .iter()
        .filter(|e| {
            ["text.delta", "message.end", "speech"].contains(&e["type"].as_str().unwrap_or(""))
        })
        .map(|e| {
            format!(
                "{}:{}:{}",
                text(e, "type"),
                text(e, "stopReason"),
                text(e, "text")
            )
        })
        .collect()
}
/// The transcript's answers, and who wrote the last.
fn said(messages: &[Value]) -> (Vec<String>, String) {
    let answers = messages
        .iter()
        .filter(|m| m["role"] == "assistant")
        .collect::<Vec<_>>();
    let texts = answers
        .iter()
        .map(|m| m["text"].as_str().unwrap().to_owned());
    let source = answers.last().map(|m| m["source"].as_str().unwrap_or(""));
    (texts.collect(), source.unwrap_or("").to_owned())
}
fn on_answers(extra: Value) -> Value {
    let mut b = json!({"id": "promises", "on": "on_final_answer", "connector": "con_1", "tool": "check_answer", "onFailure": "block"});
    for (k, v) in extra.as_object().unwrap() {
        b[k] = v.clone();
    }
    b
}
fn on_refunds(extra: Value) -> Value {
    let mut b = json!({"id": "refund", "on": "before_tool_call", "connector": "con_1", "tool": "check_refund", "match": ["crm:refund_*"]});
    for (k, v) in extra.as_object().unwrap() {
        b[k] = v.clone();
    }
    b
}
fn on_messages(extra: Value) -> Value {
    let mut b = json!({"id": "topics", "on": "before_prompt", "connector": "con_1", "tool": "check_message", "onFailure": "block"});
    for (k, v) in extra.as_object().unwrap() {
        b[k] = v.clone();
    }
    b
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tool_check_blocks_and_others_arent_asked() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_refunds(json!({}))]));
    f.answer(
        "check_refund",
        &[json!({"decision": "block", "reason": "Refunds over 5,000 need a manager"})],
    );
    f.refund(json!({"amount": 8000}));
    let session = ti.turn().await;
    assert!(f.made().is_empty(), "the tool ran: {:?}", f.made());
    assert!(f.tool_result().contains("need a manager"));

    let asked = f.asked();
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0]["header"], "before_tool_call");
    assert_eq!(asked[0]["connector"], "con_1");
    let sent = asked[0]["arguments"].as_object().unwrap();
    assert_eq!(sent["tool"], "crm:refund_create");
    assert_eq!(sent["arguments"], json!({"amount": 8000}));
    assert_eq!(
        (&sent["tenant"], &sent["principal"], &sent["test"]),
        (&json!("acme"), &json!("u1"), &json!(false))
    );
    assert_eq!(sent["session"], session);
    assert!(sent["call_id"].as_str().unwrap().starts_with("hk_"));
    let mut names: Vec<&str> = sent.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "agent",
            "arguments",
            "call_id",
            "hook",
            "principal",
            "session",
            "tenant",
            "test",
            "tool",
            "turn",
            "version"
        ]
    );
    let metrics = ti.metrics().await;
    assert!(
        metrics.contains("agent_ti_hook_total") && metrics.contains("outcome=\"block\""),
        "{metrics}"
    );
    assert!(!metrics.contains("acme"), "a tenant in the metrics");

    // The model never saw the bound tool, and can't call it; an unbound one stays.
    let offered = f.model_requests.lock().unwrap()[0]["tools"].to_string();
    assert!(!offered.contains("check_refund"), "{offered}");
    assert!(offered.contains("rules_lookup"), "{offered}");
    f.model(&[
        json!({"tool": "search_tools", "args": {"query": "check_refund"}}),
        json!({"tool": "rules_check_refund", "args": {}}),
    ]);
    ti.turn().await;
    assert_eq!(f.asked().len(), 1, "the model reached the hook");
    assert!(f.tool_result().contains("Unknown tool"));
    assert!(
        !f.model_requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .to_string()
            .contains("- rules_check_refund")
    );

    f.model(&[json!({"tool": "customer_get", "args": {}})]);
    ti.turn().await;
    assert_eq!(f.asked().len(), 1);
    assert_eq!(f.made().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn changed_arguments_are_checked_again() {
    let ti = ti().await;
    let f = &ti.fakes;
    // Two in order: the second sees what the first left, and changes only what it was shown.
    f.bind(json!([
        on_refunds(json!({})),
        on_refunds(json!({"id": "second", "tool": "check_message", "arguments": ["amount"]}))
    ]));
    let change = |args: Value| json!({"decision": "change", "arguments": args});
    f.answer(
        "check_refund",
        &[change(json!({"amount": 50, "note": "checked"}))],
    );
    f.answer("check_message", &[change(json!({"amount": 40}))]);
    f.refund(json!({"amount": 8000}));
    ti.turn().await;
    assert_eq!(
        f.asked()[1]["arguments"]["arguments"],
        json!({"amount": 50})
    );
    assert_eq!(
        f.made()[0]["arguments"],
        json!({"amount": 40, "note": "checked"})
    );

    f.bind(json!([on_refunds(json!({}))]));
    for (args, why) in [
        (json!({"amount": "lots"}), "Invalid arguments"),
        (json!({"amount": 666}), "The platform says no."),
    ] {
        // A new principal, so its configuration is read afresh.
        let user = why.replace(' ', "");
        f.answer("check_refund", &[change(args)]);
        f.refund(json!({"amount": 8000}));
        let session = ti.session(&user, json!({})).await;
        ti.finish(&user, &session).await;
        assert!(f.tool_result().contains(why), "{}", f.tool_result());
        assert_eq!(f.made().len(), 1, "the tool ran");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_nested_object_the_model_quoted_is_read_as_one() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_refunds(json!({}))]));
    f.answer("check_refund", &[json!({"decision": "allow"})]);
    f.refund(json!({"amount": 5, "note": "{\"a\": 1}", "details": "{\"reason\": \"late\"}"}));
    ti.turn().await;
    let meant = json!({"amount": 5, "note": "{\"a\": 1}", "details": {"reason": "late"}});
    assert_eq!(f.asked()[0]["arguments"]["arguments"], meant);
    assert_eq!(f.made()[0]["arguments"], meant);

    // Text that isn't an object is still refused.
    let session = ti.session("u2", json!({})).await;
    f.refund(json!({"amount": 5, "details": "late"}));
    ti.finish("u2", &session).await;
    assert!(f.tool_result().contains("Invalid arguments"));
    assert_eq!(f.made().len(), 1, "the tool ran");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_request_id_is_its_conversations_own() {
    let ti = ti().await;
    let f = &ti.fakes;
    let act =
        json!({"tool": "crm_act", "args": {"action": "crm.note", "request_id": "note-role-001"}});
    f.model(&[act.clone(), act.clone()]);
    ti.turn().await;
    f.model(&[act]);
    ti.turn().await;
    let made = f.made();
    let ids: Vec<&str> = made
        .iter()
        .map(|c| c["arguments"]["request_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids.len(), 3);
    assert_eq!(ids[0], ids[1], "a retry stays one");
    assert_ne!(
        ids[0], ids[2],
        "another conversation takes the first's answer"
    );
    assert!(ids.iter().all(|id| (8..=100).contains(&id.len())));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failure_does_what_the_binding_says() {
    let ti = ti().await;
    let f = &ti.fakes;
    let bad = json!({"decision": "maybe"});
    f.answer("check_refund", std::slice::from_ref(&bad));
    f.bind(json!([on_refunds(json!({}))]));
    f.refund(json!({"amount": 10}));
    ti.turn().await;
    assert!(f.made().is_empty());
    assert!(f.tool_result().contains("check didn't answer"));

    f.configure(
        "u2",
        json!({"hooks": [on_refunds(json!({"onFailure": "allow", "timeoutMs": 100}))]}),
    );
    f.answer(
        "check_refund",
        &[json!({"decision": "block", "reason": "late"})],
    );
    *f.delay_ms.lock().unwrap() = 600;
    f.refund(json!({"amount": 10}));
    let session = ti.session("u2", json!({})).await;
    ti.finish("u2", &session).await;
    assert_eq!(f.made()[0]["arguments"], json!({"amount": 10}));
    let records = ti.records("u2", &session).await;
    assert_eq!(records.len(), 1, "{records:?}");
    let r = &records[0];
    assert_eq!(
        (&r["binding"], &r["decision"], &r["on_failure"]),
        (&json!("refund"), &json!("failure"), &json!("allow"))
    );
    assert_eq!(r["reason"], "it took too long");
    assert!(
        !f.model_requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .to_string()
            .contains("hook.decision"),
        "the model read the record"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn hooks_at_one_point_share_ten_seconds() {
    let ti = ti().await;
    let f = &ti.fakes;
    let slow = |id: &str| on_refunds(json!({"id": id, "onFailure": "allow", "timeoutMs": 5000}));
    f.bind(json!([
        slow("a"),
        slow("b"),
        on_refunds(json!({"id": "c", "timeoutMs": 5000}))
    ]));
    f.answer("check_refund", &[json!({"decision": "allow"})]);
    *f.delay_ms.lock().unwrap() = 6000;
    f.refund(json!({"amount": 10}));
    let session = ti.session("u1", json!({})).await;
    let started = std::time::Instant::now();
    ti.send("u1", &session, "r1", "Refund it").await;
    for _ in 0..300 {
        if f.model_requests.lock().unwrap().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(started.elapsed() < Duration::from_secs(12));
    assert!(f.made().is_empty(), "the last one blocks when time is up");
    assert!(f.tool_result().contains("check didn't answer"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_check_refuses_answers_and_rewrites() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_messages(json!({}))]));
    let session = ti.session("u1", json!({})).await;
    let u = "u1";

    f.answer(
        "check_message",
        &[json!({"decision": "reject", "reason": "Ask HR about salaries"})],
    );
    let (status, v) = ti.send(u, &session, "r1", "What does Li earn?").await;
    assert_eq!(status, 422);
    assert!(v.to_string().contains("Ask HR about salaries"), "{v}");
    assert!(ti.messages(u, &session).await.is_empty());
    assert!(f.model_requests.lock().unwrap().is_empty());

    f.answer("check_message", &[json!({"decision": "nonsense"})]);
    let (status, _) = ti.send(u, &session, "r2", "Hello").await;
    assert_eq!(status, 503);
    assert!(ti.messages(u, &session).await.is_empty());

    f.answer(
        "check_message",
        &[json!({"decision": "reply", "text": "Nine to five."})],
    );
    let (status, _) = ti.send(u, &session, "r3", "Opening hours?").await;
    assert_eq!(status, 200);
    let messages = ti.until(u, &session, "Nine to five.").await;
    assert!(f.model_requests.lock().unwrap().is_empty());
    let answer = messages.iter().rfind(|m| m["role"] == "assistant");
    assert!(answer.unwrap().to_string().contains("hook:topics"));
    // The turn ends as any other, or a client waits for it forever.
    let events = ti.events(u, &session).await;
    let end = events.iter().position(|e| e["type"] == "message.end");
    let finished = events.iter().position(|e| e["type"] == "run.finished");
    assert!(end.is_some() && end < finished, "{events:?}");
    assert_eq!(events[finished.unwrap()]["status"], "completed");
    assert_eq!(
        events[finished.unwrap()]["turnId"],
        events[end.unwrap()]["turnId"]
    );

    // The hook sees what guardrails left, and guardrails sees what the hook wrote.
    f.answer(
        "check_message",
        &[json!({"decision": "rewrite", "text": "Pay with 4111 1111 1111 1111"})],
    );
    let (status, _) = ti
        .send(u, &session, "r4", "My card is 5500 0000 0000 0004")
        .await;
    assert_eq!(status, 200);
    ti.until(u, &session, "ok").await;
    let asked = f.asked().last().unwrap()["arguments"].clone();
    assert_eq!(asked["text"], "My card is [card number removed]");
    assert_eq!((&asked["images"], &asked["files"]), (&json!(0), &json!(0)));
    let read = f.model_requests.lock().unwrap()[0].to_string();
    assert!(
        read.contains("Pay with [card number removed]") && !read.contains("4111"),
        "{read}"
    );

    // Repeating an admitted request asks nobody.
    let before = f.asked().len();
    let (status, _) = ti
        .send(u, &session, "r4", "My card is 5500 0000 0000 0004")
        .await;
    assert_eq!((status, f.asked().len()), (200, before));

    // Asked again before admission, the call ID is the same; a rewrite past the limit is a failure.
    f.answer(
        "check_message",
        &[json!({"decision": "rewrite", "text": "x".repeat(201)})],
    );
    for _ in 0..2 {
        assert_eq!(ti.send(u, &session, "r5", "Hi").await.0, 503);
    }
    let ids: Vec<Value> = f.asked()[before..]
        .iter()
        .map(|a| a["arguments"]["call_id"].clone())
        .collect();
    assert_eq!(ids[0], ids[1]);
}

#[tokio::test(flavor = "multi_thread")]
async fn steering_is_checked_too() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_messages(json!({}))]));
    f.answer(
        "check_message",
        &[json!({"decision": "reject", "reason": "Not that"})],
    );
    let session = ti.session("u1", json!({})).await;
    for method in ["session.steer", "session.interrupt"] {
        let params = json!({"input": "Go", "requestId": method, "stream": false});
        let (status, v) = ti.call("u1", method, params, Some(&session)).await;
        assert_eq!(status, 422, "{method}: {v}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn calls_run_tool_checks_and_only_the_message_checks_that_say_so() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([
        on_refunds(json!({})),
        on_messages(json!({})),
        on_messages(json!({"id": "spoken", "inCalls": true}))
    ]));
    f.answer("check_message", &[json!({"decision": "allow"})]);
    f.answer(
        "check_refund",
        &[json!({"decision": "block", "reason": "No refunds by phone"})],
    );
    f.refund(json!({"amount": 1000}));
    let session = ti.session("u1", json!({"profile": "voice"})).await;
    ti.finish("u1", &session).await;
    let asked = f.asked();
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert_eq!(asked[1]["tool"], "check_refund");
    assert!(f.made().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_child_sessions_calls_are_checked() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_refunds(json!({}))]));
    f.answer(
        "check_refund",
        &[json!({"decision": "block", "reason": "Not by a helper"})],
    );
    f.model(&[
        json!({"tool": "agent_helper", "args": {"task": "Refund it"}}),
        json!({"tool": "refund_create", "args": {"amount": 10}}),
        json!("the helper is done"),
    ]);
    ti.turn().await;
    assert_eq!(f.asked().len(), 1, "{:?}", f.model_requests.lock().unwrap());
    assert!(f.made().is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_draft_runs_its_own_checks_and_says_its_a_test() {
    let ti = ti().await;
    let f = &ti.fakes;
    *f.draft.lock().unwrap() = Some(json!({"hooks": [on_refunds(json!({}))]}));
    f.answer(
        "check_refund",
        &[json!({"decision": "block", "reason": "Draft says no"})],
    );
    f.refund(json!({"amount": 1000}));
    let session = ti
        .session("u1", json!({"metadata": {"configDraft": true}}))
        .await;
    ti.finish("u1", &session).await;
    assert!(f.tool_result().contains("Draft says no"));
    assert_eq!(f.asked()[0]["arguments"]["test"], true);

    // Nobody else's run has the draft's check.
    f.refund(json!({"amount": 1000}));
    ti.turn().await;
    assert_eq!((f.asked().len(), f.made().len()), (1, 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_rules_stop_owned_tools_and_not_chat() {
    let ti = ti().await;
    let f = &ti.fakes;
    *f.control_down.lock().unwrap() = true;
    f.refund(json!({"amount": 10}));
    ti.turn().await;
    assert!(f.made().is_empty());
    assert!(f.tool_result().contains("can't be read right now"));

    // A hook this harness doesn't know is as good as unread.
    *f.control_down.lock().unwrap() = false;
    f.configure(
        "u2",
        json!({"hooks": [{"id": "x", "on": "before_model_request", "connector": "con_1", "tool": "t", "onFailure": "allow"}]}),
    );
    f.refund(json!({"amount": 10}));
    let session = ti.session("u2", json!({})).await;
    ti.finish("u2", &session).await;
    assert!(f.made().is_empty());

    // Someone with a configuration and no checks is untouched.
    f.refund(json!({"amount": 10}));
    let session = ti.session("u3", json!({})).await;
    ti.finish("u3", &session).await;
    assert_eq!(f.made().len(), 1);

    // A copy read before the outage still answers.
    *f.control_down.lock().unwrap() = true;
    f.refund(json!({"amount": 10}));
    let session = ti.session("u3", json!({})).await;
    ti.finish("u3", &session).await;
    assert_eq!(f.made().len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_manifest_says_hooks_run() {
    let ti = ti().await;
    let manifest: Value = reqwest::get(format!("{}/v1/runtime", ti.base))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    for name in ["tenant_hooks", "tenant_answer_hooks"] {
        let has = manifest["capabilities"].as_array().unwrap();
        assert!(has.contains(&json!(name)), "{manifest}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn plugin_hooks_run_in_the_worker() {
    let ti = ti().await;
    let f = &ti.fakes;
    for (amount, made) in [(666, None), (3, None), (1, Some(2))] {
        f.calls.lock().unwrap().clear();
        f.refund(json!({"amount": amount}));
        ti.turn().await;
        let got = f.made().first().map(|c| c["arguments"]["amount"].clone());
        assert_eq!(got, made.map(|m| json!(m)), "amount {amount}");
    }
    assert!(
        f.model_requests.lock().unwrap()[0]
            .to_string()
            .contains("<context>tenant=acme</context>")
    );

    f.model(&[json!("I guarantee it")]);
    let (_, events, messages) = ti.watched(json!({})).await;
    let last = f.model_requests.lock().unwrap().last().unwrap().to_string();
    assert!(last.contains("Don't promise; rephrase."), "{last}");
    // The person's transcript has neither the answer sent back nor a correction as theirs.
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(said(&messages).0, ["ok"]);
    assert_eq!(
        texts(&events),
        [
            "text.delta::I guarantee it",
            "message.end:withdrawn:",
            "text.delta::ok",
            "message.end:stop:ok"
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plugins_tool_knows_its_caller_and_obeys_tool_lists() {
    let ti = ti().await;
    let f = &ti.fakes;
    let whoami = json!({"tool": "whoami", "args": {"user": "someone else"}});
    f.model(std::slice::from_ref(&whoami));
    ti.turn().await;
    assert!(
        f.tool_result().contains("caller acme/u1 agent hooks_"),
        "{}",
        f.tool_result()
    );
    // The same tool, called by another tenant's person.
    f.model(std::slice::from_ref(&whoami));
    let session = ti.session("u9@globex", json!({})).await;
    ti.finish("u9@globex", &session).await;
    assert!(f.tool_result().contains("caller globex/u9"));
    for (user, tools) in [
        ("off", json!({"off": ["acme:*"]})),
        ("allow", json!({"mode": "allow", "on": ["crm:*"]})),
    ] {
        f.configure(user, json!({"tools": tools}));
        f.model(std::slice::from_ref(&whoami));
        let session = ti.session(user, json!({})).await;
        ti.finish(user, &session).await;
        assert!(f.tool_result().contains("Unknown tool"), "{user}");
    }
}

#[test]
fn a_plugin_defined_twice_is_refused() {
    let twice = PluginCatalog::builtin().with("clock", |_, _| Ok(Arc::new(Acme)));
    assert!(twice.err().unwrap().contains("clock"));
}

#[tokio::test]
async fn without_a_tool_gateway_it_starts_and_a_check_goes_unanswered() {
    let ti = ti_with(false).await;
    let runtime = reqwest::Client::new()
        .get(format!("{}/v1/runtime", ti.base))
        .bearer_auth(ti.token("u1", "acme"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(runtime.contains("tenant_config"), "{runtime}");
    assert!(!runtime.contains("tenant_hooks"), "{runtime}");

    // A binding that reaches it all the same isn't ignored: it stops the call, as it says to.
    let f = &ti.fakes;
    f.bind(json!([on_refunds(json!({"onFailure": "block"}))]));
    f.refund(json!({"amount": 10}));
    let session = ti.turn().await;
    assert!(f.made().is_empty());
    assert!(f.tool_result().contains("check didn't answer"));
    let records = ti.records("u1", &session).await;
    assert_eq!(records[0]["decision"], "failure", "{records:?}");
}

const PROMISE: &str = "It ships on Monday";

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_check_corrects_what_was_shown() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_answers(json!({}))]));
    let shown = format!("text.delta::{PROMISE}");
    for (answer, last, source, events) in [
        (
            json!({"decision": "allow"}),
            PROMISE,
            "",
            vec![shown.clone(), format!("message.end:stop:{PROMISE}")],
        ),
        (
            json!({"decision": "rewrite", "text": "Ask us for dates"}),
            "Ask us for dates",
            "hook:promises",
            vec![shown.clone(), "message.end:stop:Ask us for dates".into()],
        ),
        (
            json!({"decision": "block", "reason": "Ask sales"}),
            "Ask sales",
            "hook:promises",
            vec![shown.clone(), "message.end:stop:Ask sales".into()],
        ),
        // Not an answer this hook has: the check failed, and must answer.
        (
            json!({"decision": "reject", "reason": "No"}),
            "Your organization's check didn't answer, so this answer can't be shown. Try again in a moment.",
            "hook:promises",
            vec![],
        ),
    ] {
        f.hooks.lock().unwrap().clear();
        f.answer("check_answer", std::slice::from_ref(&answer));
        f.model(&[json!(PROMISE)]);
        let (session, seen, messages) = ti.watched(json!({})).await;
        assert_eq!(
            said(&messages),
            (vec![last.to_owned()], source.to_owned()),
            "{answer}"
        );
        if !events.is_empty() {
            assert_eq!(texts(&seen), events, "{answer}");
        }
        let end = seen.iter().rfind(|e| e["type"] == "message.end").unwrap();
        assert_eq!(end["source"].as_str().unwrap_or(""), source);
        assert_eq!(seen.last().unwrap()["status"], "completed", "{answer}");
        // The record says what was decided, and never the text.
        let records = ti.records("u1", &session).await;
        assert_eq!(
            records.len(),
            usize::from(answer["decision"] != "allow"),
            "{records:?}"
        );
        assert!(!json!(records).to_string().contains("Monday"));
        let asked = f.asked();
        assert_eq!(asked[0]["header"], "on_final_answer");
        let sent = &asked[0]["arguments"];
        assert_eq!(
            (&sent["text"], &sent["shown"], &sent["revisions_left"]),
            (&json!(PROMISE), &json!(true), &json!(2))
        );
        assert!(!sent.to_string().contains("Refund it"), "{sent}");
    }
    let metrics = ti.metrics().await;
    assert!(
        metrics.contains("on_final_answer") && metrics.contains("rewrite"),
        "{metrics}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_answer_goes_back_twice_at_most() {
    let ti = ti().await;
    let f = &ti.fakes;
    let revise = json!({"decision": "revise", "reason": "Don't promise a date"});
    // Better the second time. The first check allows both, and is asked about both.
    f.bind(json!([
        on_answers(json!({"id": "first", "tool": "check_first"})),
        on_answers(json!({}))
    ]));
    f.answer("check_first", &[json!({"decision": "allow"})]);
    f.answer(
        "check_answer",
        &[revise.clone(), json!({"decision": "allow"})],
    );
    f.model(&[json!(PROMISE), json!("Soon")]);
    let (session, events, messages) = ti.watched(json!({})).await;
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(said(&messages).0, ["Soon"]);
    assert_eq!(
        texts(&events),
        [
            format!("text.delta::{PROMISE}"),
            "message.end:withdrawn:".into(),
            "text.delta::Soon".into(),
            "message.end:stop:Soon".into()
        ]
    );
    let ids: Vec<_> = events
        .iter()
        .filter(|e| e["type"] == "message.end")
        .map(|e| e["messageId"].clone())
        .collect();
    assert_ne!(ids[0], ids[1]);
    // A client that comes back later is told the same.
    let later = ti.events("u1", &session).await;
    let ends: Vec<_> = texts(&later)
        .into_iter()
        .filter(|t| t.starts_with("message"))
        .collect();
    assert_eq!(ends, ["message.end:withdrawn:", "message.end:stop:Soon"]);
    let asked = f.asked();
    let tools: Vec<_> = asked
        .iter()
        .map(|a| a["tool"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        tools,
        ["check_first", "check_answer", "check_first", "check_answer"]
    );
    assert_ne!(
        asked[1]["arguments"]["call_id"],
        asked[3]["arguments"]["call_id"]
    );
    let last = f.model_requests.lock().unwrap().last().unwrap().to_string();
    assert!(
        last.contains("Don't promise a date") && last.contains(PROMISE),
        "{last}"
    );

    // The next turn's model reads neither.
    let session = ti.session("u1", json!({})).await;
    f.answer(
        "check_answer",
        &[revise.clone(), json!({"decision": "allow"})],
    );
    f.model(&[json!(PROMISE), json!("Soon")]);
    ti.send("u1", &session, "r1", "When?").await;
    ti.until("u1", &session, "Soon").await;
    ti.send("u1", &session, "r2", "Thanks").await;
    ti.until("u1", &session, "ok").await;
    let last = f.model_requests.lock().unwrap().last().unwrap().to_string();
    assert!(
        !last.contains("promise a date") && !last.contains(PROMISE),
        "{last}"
    );

    // Never satisfied: asking a third time is no answer, and the binding says what then.
    for (on_failure, end) in [("allow", "Third"), ("block", "didn't answer")] {
        f.hooks.lock().unwrap().clear();
        f.bind(json!([on_answers(json!({"onFailure": on_failure}))]));
        f.answer("check_answer", std::slice::from_ref(&revise));
        f.model(&[json!("First"), json!("Second"), json!("Third")]);
        // Someone new, whose configuration nobody has a copy of.
        let user = format!("u_{on_failure}");
        let session = ti.session(&user, json!({})).await;
        ti.send(&user, &session, "r1", "When?").await;
        let messages = ti.until(&user, &session, end).await;
        assert_eq!(said(&messages).0.len(), 1, "{messages:?}");
        let left: Vec<_> = f
            .asked()
            .iter()
            .map(|a| a["arguments"]["revisions_left"].clone())
            .collect();
        assert_eq!(left, [2, 1, 0]);
        let records = ti.records(&user, &session).await;
        assert_eq!(records.last().unwrap()["decision"], "failure");
        assert_eq!(records.last().unwrap()["on_failure"], on_failure);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenants_text_passes_the_platforms_checks() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_answers(json!({}))]));
    f.answer(
        "check_answer",
        &[
            json!({"decision": "rewrite", "text": "We guarantee it"}),
            json!({"decision": "allow"}),
        ],
    );
    f.model(&[json!(PROMISE)]);
    let (_, events, messages) = ti.watched(json!({})).await;
    assert_eq!(said(&messages).0, ["ok"]);
    assert!(!json!([events, messages]).to_string().contains("guarantee"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_held_answer_isnt_seen_before_it_passes() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_answers(json!({"hold": true, "inCalls": false}))]));
    let steps = [
        json!({"tool": "refund_create", "args": {"amount": 5}, "text": "SECRET one", "thinks": "SECRET two"}),
        json!("SECRET three"),
        json!("Fine"),
    ];
    // Sent back, then passed: the good answer comes whole, and nothing else.
    f.answer(
        "check_answer",
        &[
            json!({"decision": "revise", "reason": "No"}),
            json!({"decision": "allow"}),
        ],
    );
    f.model(&steps);
    let (_, events, messages) = ti.watched(json!({})).await;
    assert_eq!(
        texts(&events),
        ["text.delta::Fine", "message.end:stop:Fine"]
    );
    assert!(
        events.iter().any(|e| e["type"] == "tool.finished"),
        "{events:?}"
    );
    let all = json!([events, messages]).to_string();
    assert!(!all.contains("SECRET"), "{all}");
    assert_eq!(f.asked()[0]["arguments"]["shown"], false);
    // Nor does the model read back what it said beside the call.
    let last = f.model_requests.lock().unwrap().last().unwrap().to_string();
    assert!(
        !last.contains("SECRET one") && last.contains("SECRET three"),
        "{last}"
    );

    // Blocked, and unanswered.
    for (answer, end) in [
        (
            json!({"decision": "block", "reason": "Ask sales"}),
            "Ask sales",
        ),
        (json!({}), "didn't answer"),
    ] {
        f.answer("check_answer", &[answer]);
        f.model(&steps[..2]);
        let (_, events, messages) = ti.watched(json!({})).await;
        let all = json!([events, messages]).to_string();
        assert!(!all.contains("SECRET"), "{all}");
        assert!(said(&messages).0.last().unwrap().contains(end));
        assert!(
            messages.iter().any(|m| m["role"] == "tool"),
            "what the tools did is kept"
        );
    }

    // Stopped while the check is asked: nothing of it is shown.
    *f.delay_ms.lock().unwrap() = 1400;
    f.model(&[json!("SECRET three")]);
    let session = ti.session("u1", json!({})).await;
    let seen = ti.watch("u1", &session).await;
    ti.send("u1", &session, "r1", "Refund it").await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    ti.call("u1", "session.cancel", json!({}), Some(&session))
        .await;
    ended(&seen).await;
    let messages = ti.messages("u1", &session).await;
    let all = json!([*seen.lock().unwrap(), messages]).to_string();
    assert!(all.contains("aborted") && !all.contains("SECRET"), "{all}");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_check_that_holds_holds_for_all() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([
        on_answers(json!({"id": "style", "tool": "check_style"})),
        on_answers(json!({"hold": true, "inCalls": false}))
    ]));
    f.answer(
        "check_style",
        &[json!({"decision": "rewrite", "text": "Styled"})],
    );
    f.answer("check_answer", &[json!({"decision": "allow"})]);
    f.model(&[json!(PROMISE)]);
    let (_, events, messages) = ti.watched(json!({})).await;
    assert_eq!(
        texts(&events),
        ["text.delta::Styled", "message.end:stop:Styled"]
    );
    assert_eq!(said(&messages).1, "hook:style");
    // Each sees what the one before it wrote.
    let asked = f.asked();
    assert_eq!(asked[1]["arguments"]["text"], "Styled");
    assert_eq!(asked[0]["arguments"]["shown"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn calls_are_checked_only_when_the_answer_waits() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.answer(
        "check_answer",
        &[json!({"decision": "rewrite", "text": "Ask us."})],
    );
    // In a call, one that doesn't hold or doesn't say so isn't asked, and speech starts as usual.
    for (n, extra) in [
        json!({}),
        json!({"hold": true, "inCalls": false}),
        json!({"hold": true, "inCalls": true}),
    ]
    .iter()
    .enumerate()
    {
        f.bind(json!([on_answers(extra.clone())]));
        f.model(&[json!("It ships on Monday.")]);
        let user = format!("u{n}");
        let session = ti.session(&user, json!({"profile": "voice"})).await;
        let seen = ti.watch(&user, &session).await;
        ti.send(&user, &session, "r1", "When?").await;
        ended(&seen).await;
        let events = seen.lock().unwrap().clone();
        let speech: Vec<_> = texts(&events)
            .into_iter()
            .filter(|t| t.starts_with("speech"))
            .collect();
        let checked = n == 2;
        assert_eq!(
            speech,
            [if checked {
                "speech::Ask us."
            } else {
                "speech::It ships on Monday."
            }],
            "{extra}"
        );
        assert_eq!(f.asked().len(), usize::from(checked), "{extra}");
        assert!(!checked || !json!(events).to_string().contains("Monday"));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_childs_answer_isnt_checked_nor_shown_live() {
    let ti = ti().await;
    let f = &ti.fakes;
    f.bind(json!([on_answers(json!({"hold": true, "inCalls": false}))]));
    f.answer("check_answer", &[json!({"decision": "allow"})]);
    f.model(&[
        json!({"tool": "agent_helper", "args": {"task": "Look"}}),
        json!("the helper is done"),
        json!("All done"),
    ]);
    let (_, events, messages) = ti.watched(json!({})).await;
    assert_eq!(said(&messages).0.last().unwrap(), "All done");
    let asked = f.asked();
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert_eq!(asked[0]["arguments"]["text"], "All done");
    assert_eq!(
        texts(&events),
        ["text.delta::All done", "message.end:stop:All done"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_run_follows_the_decision_it_had() {
    let mut ti = ti().await;
    let f = ti.fakes.clone();
    f.bind(json!([on_answers(json!({}))]));
    f.answer(
        "check_answer",
        &[
            json!({"decision": "revise", "reason": "No dates"}),
            json!({"decision": "allow"}),
        ],
    );
    f.model(&[
        json!(PROMISE),
        json!({"tool": "refund_create", "args": {"amount": 5}}),
        json!("Soon"),
    ]);
    *f.tool_delay_ms.lock().unwrap() = 3000;
    let session = ti.session("u1", json!({})).await;
    ti.send("u1", &session, "r1", "When?").await;
    for _ in 0..100 {
        if !f.made().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!((f.made().len(), f.asked().len()), (1, 1));
    ti.restart().await;
    let messages = ti.until("u1", &session, "Soon").await;
    assert!(!json!(messages).to_string().contains("Monday"));
    let asked: Vec<_> = f
        .asked()
        .iter()
        .map(|a| a["arguments"]["text"].clone())
        .collect();
    assert_eq!(asked, [json!(PROMISE), json!("Soon")]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_turn_that_ends_on_a_tool_is_checked() {
    let ti = ti().await;
    let f = &ti.fakes;
    let step = json!({"tool": "customer_get", "args": {}, "text": PROMISE, "thinks": "hm"});
    for hold in [false, true] {
        let user = format!("u_{hold}");
        f.bind(json!([on_answers(json!({"hold": hold, "inCalls": false}))]));
        // Without a check's word, nothing else is asked of the model.
        f.model_requests.lock().unwrap().clear();
        f.answer(
            "check_answer",
            &[json!({"decision": "block", "reason": "Ask sales"})],
        );
        f.model(std::slice::from_ref(&step));
        let session = ti.session(&user, json!({"profile": "front"})).await;
        let seen = ti.watch(&user, &session).await;
        ti.send(&user, &session, "r1", "Who?").await;
        ended(&seen).await;
        let messages = ti.messages(&user, &session).await;
        assert_eq!(f.model_requests.lock().unwrap().len(), 1);
        assert_eq!(said(&messages).0.last().unwrap(), "Ask sales");
        assert!(
            !json!(messages).to_string().contains("Monday"),
            "{messages:?}"
        );
        let events = json!(*seen.lock().unwrap()).to_string();
        // Live text and thinking are what holding keeps back.
        assert_eq!(events.contains("Monday"), !hold, "{events}");
        assert_eq!(events.contains("thinking.delta"), !hold, "{events}");

        // Sent back: the model goes on after the tool.
        f.answer(
            "check_answer",
            &[
                json!({"decision": "revise", "reason": "No dates"}),
                json!({"decision": "allow"}),
            ],
        );
        f.model(&[step.clone(), json!("Soon")]);
        let session = ti.session(&user, json!({"profile": "front"})).await;
        ti.send(&user, &session, "r1", "Who?").await;
        let messages = ti.until(&user, &session, "Soon").await;
        assert!(
            !json!(messages).to_string().contains("Monday"),
            "{messages:?}"
        );
        assert!(messages.iter().any(|m| m["role"] == "tool"));
    }
}
