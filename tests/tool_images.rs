//! Pictures in tool results (`docs/api.md`, "Images"): a real server against fake auth, model and
//! workspace server. A screenshot a tool answers reaches a model that reads images with that
//! round's tool results, a text-only model gets a note, no image ever reaches the model as base64
//! text, and the transcript shows the picture by count, type and ID, readable with `session.image`.
use axum::{
    Json, Router,
    extract::State,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine;
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const JWKS: &str = include_str!("fixtures/greeting-jwks.json");
const KEY: &[u8] = include_bytes!("fixtures/greeting-ec.pem");

#[derive(Clone, Default)]
struct Fakes {
    model_requests: Arc<Mutex<Vec<Value>>>,
    /// The model's next answer calls browser_screenshot, once.
    call_tool: Arc<Mutex<bool>>,
}

fn stream(chunks: &[Value]) -> Response {
    let mut body = String::new();
    for c in chunks {
        body.push_str(&format!("data: {c}\n\n"));
    }
    body.push_str("data: [DONE]\n\n");
    ([("content-type", "text/event-stream")], body).into_response()
}

async fn model(State(f): State<Fakes>, Json(body): Json<Value>) -> Response {
    f.model_requests.lock().unwrap().push(body);
    if std::mem::take(&mut *f.call_tool.lock().unwrap()) {
        return stream(&[
            json!({"choices": [{"delta": {"tool_calls": [{"index": 0, "id": "call_1", "function": {"name": "browser_screenshot", "arguments": "{}"}}]}}]}),
            json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]}),
        ]);
    }
    stream(&[
        json!({"choices": [{"delta": {"content": "好的。"}}]}),
        json!({"choices": [{"delta": {}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 10, "completion_tokens": 2}}),
    ])
}

fn png() -> String {
    let mut bytes = vec![0x89, b'P', b'N', b'G', 0x0d, 0x0a, 0x1a, 0x0a];
    bytes.extend([7u8; 40]);
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

async fn workspace(Json(body): Json<Value>) -> Response {
    let id = body["id"].clone();
    let result = match body["method"].as_str().unwrap_or("") {
        "initialize" => {
            json!({"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "workspace", "version": "1"}})
        }
        "tools/list" => {
            json!({"tools": [{"name": "browser_screenshot", "description": "Take a picture", "inputSchema": {"type": "object"}}]})
        }
        "tools/call" => json!({"content": [
            {"type": "text", "text": "<workspace_result tool=\"browser_screenshot\">{\"path\":\".browser/shot.png\"}</workspace_result>"},
            {"type": "image", "data": png(), "mimeType": "image/png"},
        ]}),
        _ => json!({}),
    };
    Json(json!({"jsonrpc": "2.0", "id": id, "result": result})).into_response()
}

async fn start_fakes() -> (Fakes, String) {
    let fakes = Fakes::default();
    let app = Router::new()
        .route(
            "/jwks",
            get(|| async { ([("content-type", "application/json")], JWKS).into_response() }),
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
        .route("/mcp", post(workspace))
        .with_state(fakes.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (fakes, url)
}

async fn boot(fakes_url: &str, dir: &std::path::Path, input: Value) -> String {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    std::fs::write(dir.join("instructions.md"), "You are Ti.").unwrap();
    let main = json!({"provider": "openai-compatible", "modelId": "main", "baseUrl": format!("{fakes_url}/v1"), "contextWindow": 128000, "maxOutputTokens": 256, "input": input});
    let config = json!({
        "agent": "ti",
        "auth": {"kind": "jwt"},
        "models": {"main": main},
        "defaultProfile": "chat",
        "profiles": {"chat": {"model": "main", "thinkingLevel": "off", "alwaysOnTools": ["*"]}},
        "instructions": [{"name": "base", "file": "instructions.md", "tag": false}],
        "grants": {"url": fakes_url, "clientId": "agent-ti", "clientSecret": "s", "actions": ["agent:use", "workspace:use"], "audiences": ["agent-ti", "ai-gateway-tools"]},
        "mcpServers": [{"name": "workspace", "transport": "http", "prefix": "", "auth": "grant", "url": format!("{fakes_url}/mcp")}],
        "http": {"path": "/agent"},
    });
    std::fs::write(dir.join("agent.json"), config.to_string()).unwrap();
    let host = json!({
        "port": port, "instanceId": "r0", "logLevel": "error",
        "storage": {"kind": "sqlite", "dir": dir.to_string_lossy()},
        "auth": {"algorithms": "ES256", "jwksUrl": format!("{fakes_url}/jwks"), "issuer": fakes_url, "audience": "t10", "tenantClaim": "tid"},
        "agents": dir.join("agent.json").to_string_lossy(),
    });
    let file = dir.join("host.json");
    std::fs::write(&file, host.to_string()).unwrap();
    let host = agent_ti_config::load_host(&file, &|_| None).unwrap();
    tokio::spawn(async move { agent_ti::server::start(host).await.unwrap() });
    let base = format!("http://127.0.0.1:{port}");
    for _ in 0..200 {
        if reqwest::get(format!("{base}/readyz"))
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return base;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("agent-ti didn't start");
}

fn token_for(issuer: &str) -> String {
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some("greeting".into());
    let now = jiff::Timestamp::now().as_second();
    let claims = json!({"sub": "u1", "tid": "acme", "iss": issuer, "aud": "t10", "iat": now, "exp": now + 600, "scope": "agent:use"});
    jsonwebtoken::encode(
        &header,
        &claims,
        &jsonwebtoken::EncodingKey::from_ec_pem(KEY).unwrap(),
    )
    .unwrap()
}

async fn rpc(
    base: &str,
    issuer: &str,
    method: &str,
    params: Value,
    session: Option<&str>,
) -> Value {
    let mut req = reqwest::Client::new()
        .post(format!("{base}/agent"))
        .bearer_auth(token_for(issuer))
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
    if let Some(s) = session {
        req = req.header("agent-session-id", s);
    }
    req.send().await.unwrap().json().await.unwrap()
}

/// Asks for a screenshot and waits for the answer: the transcript, and the model request that
/// followed the tool's result.
async fn screenshot_turn(input: Value) -> (String, String, String, Vec<Value>, Value) {
    let (fakes, url) = start_fakes().await;
    let dir = tempfile::tempdir().unwrap();
    let base = boot(&url, dir.path(), input).await;
    std::mem::forget(dir);
    let created = rpc(&base, &url, "session.create", json!({}), None).await;
    let session = created["result"]["sessionId"].as_str().unwrap().to_owned();
    *fakes.call_tool.lock().unwrap() = true;
    let sent = rpc(
        &base,
        &url,
        "session.prompt",
        json!({"input": "看看这个页面", "requestId": "k1", "wait": false}),
        Some(&session),
    )
    .await;
    assert_eq!(sent["result"]["accepted"], true, "{sent}");
    for _ in 0..200 {
        let v = rpc(&base, &url, "session.messages", json!({}), Some(&session)).await;
        let messages = v["result"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["text"] == "好的。")
        {
            let after = fakes.model_requests.lock().unwrap().last().unwrap().clone();
            return (base, url, session, messages, after);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no answer");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_screenshot_reaches_a_model_that_reads_images() {
    let (base, issuer, session, messages, request) =
        screenshot_turn(json!(["text", "image"])).await;
    let sent = request["messages"].as_array().unwrap();
    let tool = sent
        .iter()
        .position(|m| m["role"] == "tool")
        .expect("tool message");
    let text = sent[tool]["content"].as_str().unwrap();
    assert!(
        text.contains(".browser/shot.png") && text.ends_with("[image 1 follows]"),
        "{text}"
    );
    let next = &sent[tool + 1];
    assert_eq!(next["role"], "user");
    let url = next["content"][1]["image_url"]["url"].as_str().unwrap();
    assert_eq!(url, format!("data:image/png;base64,{}", png()));

    // The transcript names the picture, never its bytes, and session.image reads it back.
    let result = messages.iter().find(|m| m["role"] == "tool").unwrap();
    assert_eq!(result["images"], 1);
    assert_eq!(result["imageTypes"], json!(["image/png"]));
    assert!(!result.to_string().contains(&png()));
    let id = result["imageIds"][0].as_str().unwrap();
    let image = rpc(
        &base,
        &issuer,
        "session.image",
        json!({"imageId": id}),
        Some(&session),
    )
    .await;
    assert_eq!(image["result"]["data"], png(), "{image}");
    assert_eq!(image["result"]["mimeType"], "image/png");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_text_only_model_gets_a_note() {
    let (_, _, _, _, request) = screenshot_turn(json!(["text"])).await;
    let body = request.to_string();
    assert!(
        !body.contains(&png()),
        "image bytes reached a text-only model"
    );
    let sent = request["messages"].as_array().unwrap();
    let tool = sent.iter().find(|m| m["role"] == "tool").unwrap();
    assert!(
        tool["content"]
            .as_str()
            .unwrap()
            .ends_with("[image omitted: image/png]"),
        "{tool}"
    );
}
