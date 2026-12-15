//! A model call the gateway marks not worth retrying (`X-Should-Retry: false`), as for a rejected
//! provider key: the turn fails at once, says why, and keeps saying it; the next turn's model
//! request holds nothing of it. A real server against a fake auth service and model.
use axum::{
    Json, Router,
    extract::State,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

const JWKS: &str = include_str!("fixtures/greeting-jwks.json");
const KEY: &[u8] = include_bytes!("fixtures/greeting-ec.pem");
static ISSUER: std::sync::OnceLock<String> = std::sync::OnceLock::new();

#[derive(Clone, Default)]
struct Fakes {
    model_requests: Arc<Mutex<Vec<Value>>>,
}

async fn model(State(f): State<Fakes>, Json(body): Json<Value>) -> Response {
    let n = {
        let mut requests = f.model_requests.lock().unwrap();
        requests.push(body);
        requests.len()
    };
    if n == 1 {
        // The gateway's answer when the provider refused its key: a 502 a retry won't fix.
        let body = json!({"error": {"message": "all providers failed for stream: provider returned HTTP 401: expired key", "type": "provider_error"}});
        return (
            axum::http::StatusCode::BAD_GATEWAY,
            [
                ("content-type", "application/json"),
                ("x-should-retry", "false"),
            ],
            body.to_string(),
        )
            .into_response();
    }
    let body = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices": [{"delta": {"content": "Hello again."}}]}),
        json!({"choices": [{"delta": {}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 10, "completion_tokens": 2}})
    );
    ([("content-type", "text/event-stream")], body).into_response()
}

async fn start_fakes() -> (Fakes, String) {
    let fakes = Fakes::default();
    let app = Router::new()
        .route(
            "/jwks",
            get(|| async { ([("content-type", "application/json")], JWKS).into_response() }),
        )
        .route("/v1/chat/completions", post(model))
        .with_state(fakes.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (fakes, url)
}

/// Starts agent-ti whose model entry declares `input`, or none.
async fn boot(fakes_url: &str, dir: &std::path::Path) -> String {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    std::fs::write(dir.join("instructions.md"), "You are Ti.").unwrap();
    let main = json!({"provider": "openai-compatible", "modelId": "main", "baseUrl": format!("{fakes_url}/v1"), "contextWindow": 128000, "maxOutputTokens": 256});
    let config = json!({
        "agent": "ti",
        "auth": {"kind": "jwt"},
        "models": {"main": main},
        "defaultProfile": "chat",
        "profiles": {"chat": {"model": "main", "thinkingLevel": "off"}},
        "instructions": [{"name": "base", "file": "instructions.md", "tag": false}],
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
    let client = reqwest::Client::new();
    for _ in 0..200 {
        if client
            .get(format!("{base}/readyz"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
        {
            return base;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("agent-ti didn't start");
}

fn token_for(user: &str) -> String {
    let issuer = ISSUER.get().unwrap();
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some("greeting".into());
    let now = jiff::Timestamp::now().as_second();
    let claims = json!({"sub": user, "tid": "acme", "iss": issuer, "aud": "t10", "iat": now, "exp": now + 600, "scope": "agent:use"});
    jsonwebtoken::encode(
        &header,
        &claims,
        &jsonwebtoken::EncodingKey::from_ec_pem(KEY).unwrap(),
    )
    .unwrap()
}

/// The HTTP status and the JSON-RPC answer.
async fn rpc(
    base: &str,
    user: &str,
    method: &str,
    params: Value,
    session: Option<&str>,
) -> (u16, Value) {
    let mut req = reqwest::Client::new()
        .post(format!("{base}/agent"))
        .bearer_auth(token_for(user))
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}));
    if let Some(s) = session {
        req = req.header("agent-session-id", s);
    }
    let response = req.send().await.unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

async fn prompt(base: &str, session: &str, key: &str, input: Value) -> (u16, Value) {
    rpc(
        base,
        "u1",
        "session.prompt",
        json!({"input": input, "requestId": key, "wait": false}),
        Some(session),
    )
    .await
}

/// Waits until the transcript holds `answers` assistant messages, and returns it.
async fn answered(base: &str, session: &str, answers: usize) -> Vec<Value> {
    for _ in 0..200 {
        let (_, v) = rpc(base, "u1", "session.messages", json!({}), Some(session)).await;
        let messages = v["result"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        if messages.iter().filter(|m| m["role"] == "assistant").count() >= answers {
            return messages;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no answer");
}

/// What the model was sent in its last request, as text.
fn last_request(fakes: &Fakes) -> String {
    fakes.model_requests.lock().unwrap().last().unwrap()["messages"].to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rejected_key_fails_the_turn_at_once_and_says_why() {
    let (fakes, url) = start_fakes().await;
    ISSUER.set(url.clone()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let base = boot(&url, dir.path()).await;
    let (_, created) = rpc(&base, "u1", "session.create", json!({}), None).await;
    let session = created["result"]["sessionId"].as_str().unwrap().to_owned();

    let started = std::time::Instant::now();
    let (status, _) = prompt(&base, &session, "p1", json!("Say hello.")).await;
    assert_eq!(status, 200);
    let messages = answered(&base, &session, 1).await;
    // One model request, no retry, and the run ended at once.
    assert_eq!(fakes.model_requests.lock().unwrap().len(), 1);
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "took {:?}",
        started.elapsed()
    );
    // The transcript keeps the reason as the turn's answer.
    let failure = messages
        .iter()
        .rev()
        .find(|m| m["role"] == "assistant")
        .unwrap();
    assert_eq!(failure["stopReason"], "error", "{failure}");
    assert_eq!(failure["text"], "");
    let reason = failure["error"].as_str().unwrap();
    assert!(
        reason.contains("API key") && reason.contains("administrator"),
        "{reason}"
    );
    let request = messages.iter().position(|m| m["role"] == "user").unwrap();
    let answer = messages
        .iter()
        .position(|m| m["role"] == "assistant")
        .unwrap();
    assert!(request < answer, "{messages:?}");

    // Read again later: still there.
    let again = answered(&base, &session, 1).await;
    assert!(again.iter().any(|m| m["stopReason"] == "error"));

    // The next turn: the model sees the person's messages, and nothing of the failure.
    let (status, _) = prompt(&base, &session, "p2", json!("Try again.")).await;
    assert_eq!(status, 200);
    let messages = answered(&base, &session, 2).await;
    assert!(
        messages
            .iter()
            .any(|m| m["role"] == "assistant" && m["text"] == "Hello again.")
    );
    let sent = last_request(&fakes);
    assert!(
        sent.contains("Say hello.") && sent.contains("Try again."),
        "{sent}"
    );
    assert!(
        !sent.contains("API key") && !sent.contains("administrator"),
        "{sent}"
    );
}
