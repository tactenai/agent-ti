//! A store that stops working for a while: the agent stops taking work, says so on `/readyz`, and
//! carries on by itself once the store is back, with the answer it had already made. A real server
//! on SQLite, whose file the test breaks and mends, against a fake auth service and model.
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
    let asked = body["messages"].to_string();
    f.model_requests.lock().unwrap().push(body);
    let answer = if asked.contains("bad one") {
        "unstorable"
    } else {
        "Hello."
    };
    let body = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices": [{"delta": {"content": answer}}]}),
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

async fn ready(base: &str) -> bool {
    reqwest::get(format!("{base}/readyz"))
        .await
        .unwrap()
        .status()
        .is_success()
}
async fn until_ready(base: &str, wanted: bool) {
    for _ in 0..300 {
        if ready(base).await == wanted {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("readiness never became {wanted}");
}
async fn session(base: &str) -> String {
    let (_, created) = rpc(base, "u1", "session.create", json!({}), None).await;
    created["result"]["sessionId"].as_str().unwrap().to_owned()
}
fn texts(messages: &[Value]) -> Vec<&str> {
    messages
        .iter()
        .filter(|m| m["role"] == "assistant")
        .map(|m| m["text"].as_str().unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_store_that_fails_for_a_while_stops_the_agent_only_that_long() {
    let (fakes, url) = start_fakes().await;
    ISSUER.set(url.clone()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let base = boot(&url, dir.path()).await;
    let store = sqlx::SqlitePool::connect(&format!(
        "sqlite://{}",
        dir.path().join("ti.sqlite").display()
    ))
    .await
    .unwrap();
    let sql = async |statement: &str| {
        sqlx::raw_sql(statement).execute(&store).await.unwrap();
    };

    // The queue can't be read: no new work, until it can.
    let first = session(&base).await;
    sql("ALTER TABLE commands RENAME TO commands_gone").await;
    until_ready(&base, false).await;
    let (status, _) = prompt(&base, &first, "p1", json!("Hi.")).await;
    assert_eq!(status, 503);
    // Longer than one check of the store: it stays stopped while the store is down.
    tokio::time::sleep(Duration::from_millis(2_500)).await;
    assert!(!ready(&base).await);
    sql("ALTER TABLE commands_gone RENAME TO commands").await;
    until_ready(&base, true).await;
    let (status, _) = prompt(&base, &first, "p2", json!("Hi.")).await;
    assert_eq!(status, 200);
    assert_eq!(texts(&answered(&base, &first, 1).await), ["Hello."]);

    // The answer can't be stored at first: it's kept and stored later, not asked for again.
    let asked = fakes.model_requests.lock().unwrap().len();
    let second = session(&base).await;
    sql("CREATE TRIGGER broken BEFORE INSERT ON messages WHEN json_extract(NEW.payload,'$.role')='assistant' BEGIN SELECT RAISE(ABORT,'down'); END").await;
    prompt(&base, &second, "p3", json!("Hi.")).await;
    until_ready(&base, false).await;
    sql("DROP TRIGGER broken").await;
    assert_eq!(texts(&answered(&base, &second, 1).await), ["Hello."]);
    assert_eq!(fakes.model_requests.lock().unwrap().len(), asked + 1);
    until_ready(&base, true).await;

    // One answer the store never takes: its run fails alone, and the agent goes on.
    let bad = session(&base).await;
    sql("CREATE TRIGGER picky BEFORE INSERT ON messages WHEN NEW.payload LIKE '%unstorable%' BEGIN SELECT RAISE(ABORT,'no'); END").await;
    prompt(&base, &bad, "p4", json!("The bad one.")).await;
    let mut status = String::new();
    for _ in 0..300 {
        status = sqlx::query_scalar("SELECT status FROM commands WHERE session_id=$1")
            .bind(&bad)
            .fetch_one(&store)
            .await
            .unwrap();
        if status == "failed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(status, "failed");
    until_ready(&base, true).await;
    let other = session(&base).await;
    let (code, _) = prompt(&base, &other, "p5", json!("Hi.")).await;
    assert_eq!(code, 200);
    assert_eq!(texts(&answered(&base, &other, 1).await), ["Hello."]);
}
