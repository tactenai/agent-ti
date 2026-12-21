//! Both MCP versions, as a client: servers of the versions before `2026-07-28`, and ones that
//! speak only that.
use agent_ti::{adapters, mcp_protocol};
use agent_ti_config::{McpAuth, McpServerConfig};
use agent_ti_core::ToolOutcome;
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

struct Seen {
    method: String,
    headers: HeaderMap,
    params: Value,
}
#[derive(Clone)]
struct Server {
    /// Whether it speaks only the current version. It can change while it runs.
    current: Arc<Mutex<bool>>,
    /// How the current one refuses `initialize`.
    refusal: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
    config: McpServerConfig,
}

impl Server {
    async fn start(current: bool, refusal: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Self {
            current: Arc::new(Mutex::new(current)),
            refusal,
            seen: Default::default(),
            config: McpServerConfig {
                name: "srv".into(),
                prefix: String::new(),
                url: format!("http://{}/mcp", listener.local_addr().unwrap()),
                headers: Default::default(),
                include: vec![],
                exclude: vec![],
                auth: McpAuth::Grant { token_header: None },
                agent_context: false,
                call_timeout_ms: 5_000,
                max_description_chars: 1000,
            },
        };
        let app = Router::new()
            .route("/mcp", post(handle))
            .with_state(server.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        server
    }
    async fn call(&self, tool: &str, args: Value) -> ToolOutcome {
        let client = reqwest::Client::new();
        let meta = Some(json!({"agent-pi/hops": 1}));
        adapters::mcp_call(&client, &self.config, tool, args, Some("token"), meta).await
    }
    async fn list(&self) -> Vec<String> {
        let tools = adapters::mcp_list(&reqwest::Client::new(), &self.config, None).await;
        tools.unwrap().into_iter().map(|t| t.name).collect()
    }
    fn count(&self, method: &str) -> usize {
        let seen = self.seen.lock().unwrap();
        seen.iter().filter(|s| s.method == method).count()
    }
}

fn answer(status: u16, id: &Value, value: Value) -> Response {
    let mut body = json!({"jsonrpc": "2.0", "id": id});
    body.as_object_mut()
        .unwrap()
        .extend(value.as_object().unwrap().clone());
    (StatusCode::from_u16(status).unwrap(), Json(body)).into_response()
}

async fn handle(State(server): State<Server>, headers: HeaderMap, body: Bytes) -> Response {
    let m: Value = serde_json::from_slice(&body).unwrap();
    let (id, method, params) = (&m["id"], m["method"].as_str().unwrap(), &m["params"]);
    server.seen.lock().unwrap().push(Seen {
        method: method.into(),
        headers: headers.clone(),
        params: params.clone(),
    });
    if id.is_null() {
        return StatusCode::ACCEPTED.into_response();
    }
    let current = *server.current.lock().unwrap();
    if current {
        // The docs server's own reader holds the client to the headers' rules.
        match mcp_protocol::read(&body, &headers) {
            mcp_protocol::Incoming::Refused(status, error) => {
                return (StatusCode::from_u16(status).unwrap(), Json(error)).into_response();
            }
            mcp_protocol::Incoming::Request(r) if !r.current => {
                let code = if server.refusal == 400 {
                    -32022
                } else {
                    -32601
                };
                let error = json!({"error": {"code": code, "message": "no"}});
                return answer(server.refusal, id, error);
            }
            _ => {}
        }
    } else if headers
        .get("mcp-protocol-version")
        .is_some_and(|v| v == mcp_protocol::CURRENT)
    {
        let message = "Bad Request: Unsupported protocol version";
        return answer(
            400,
            id,
            json!({"error": {"code": -32000, "message": message}}),
        );
    }
    let object = |properties: Value| json!({"type": "object", "properties": properties});
    let result = match (method, params["name"].as_str().unwrap_or_default()) {
        ("initialize", _) => json!({"protocolVersion": "2025-03-26", "capabilities": {}}),
        ("server/discover", _) => {
            json!({"resultType": "complete", "supportedVersions": [mcp_protocol::CURRENT], "capabilities": {}})
        }
        ("tools/list", _) => json!({"tools": [
            {"name": "查询", "inputSchema": object(json!({}))},
            {"name": "pick_region", "inputSchema": object(json!({"region": {"type": "string", "x-mcp-header": "Region"}}))},
            {"name": "bad_mark", "inputSchema": object(json!({"n": {"type": "number", "x-mcp-header": "N"}}))},
        ]}),
        ("tools/call", "ask") => json!({
            "resultType": "input_required", "requestState": "s",
            "inputRequests": {"a": {"method": "elicitation/create", "params": {"message": "Which account?"}}},
        }),
        ("tools/call", "pick_region")
            if current
                && headers.get("mcp-param-region").map(|v| v.to_str().unwrap())
                    != params["arguments"]["region"].as_str() =>
        {
            let error = json!({"error": {"code": -32020, "message": "Mcp-Param-Region"}});
            return answer(400, id, error);
        }
        ("tools/call", name) => {
            json!({"content": [{"type": "text", "text": format!("ran {name}")}]})
        }
        _ => return answer(200, id, json!({"error": {"code": -32601, "message": "no"}})),
    };
    answer(200, id, json!({"result": result}))
}

#[tokio::test]
async fn an_old_server_sees_what_it_always_saw() {
    let server = Server::start(false, 400).await;
    assert_eq!(server.list().await, ["查询", "pick_region", "bad_mark"]);
    assert!(
        !server
            .call("pick_region", json!({"region": "eu"}))
            .await
            .is_error
    );
    assert_eq!(server.count("server/discover"), 0);
    let seen = server.seen.lock().unwrap();
    let call = seen.last().unwrap();
    assert_eq!(call.params["_meta"], json!({"agent-pi/hops": 1}));
    let mcp = |h: &HeaderMap| h.keys().filter(|k| k.as_str().starts_with("mcp-")).count();
    assert_eq!(mcp(&call.headers), 1, "{:?}", call.headers);
}

#[tokio::test]
async fn a_current_server_is_found_however_it_refuses_initialize() {
    for refusal in [400, 404, 200] {
        let server = Server::start(true, refusal).await;
        let outcome = server.call("查询", json!({})).await;
        assert_eq!(outcome.content, "ran 查询", "{refusal}");
        // The next connection remembers, whatever its credential.
        server.list().await;
        assert_eq!(server.count("initialize"), 1);
        assert_eq!(server.count("server/discover"), 2);

        let seen = server.seen.lock().unwrap();
        let call = seen.iter().find(|s| s.method == "tools/call").unwrap();
        assert_eq!(call.headers["mcp-name"], "=?base64?5p+l6K+i?=");
        assert_eq!(call.headers["mcp-method"], "tools/call");
        assert!(!call.headers.contains_key("mcp-session-id"));
        let meta = &call.params["_meta"];
        assert_eq!(meta["agent-pi/hops"], 1);
        assert_eq!(
            meta["io.modelcontextprotocol/clientInfo"]["name"],
            "agent-ti"
        );
        // Nothing t10 can't do is claimed.
        assert_eq!(
            meta["io.modelcontextprotocol/clientCapabilities"],
            json!({})
        );
    }
}

#[tokio::test]
async fn the_version_is_found_again_when_a_server_changes() {
    for from in [false, true] {
        let server = Server::start(from, 400).await;
        assert!(!server.call("查询", json!({})).await.is_error);
        *server.current.lock().unwrap() = !from;
        for _ in 0..2 {
            let outcome = server.call("查询", json!({})).await;
            assert_eq!(outcome.content, "ran 查询", "from current: {from}");
        }
        // The second was refused, and sent once more.
        assert_eq!(server.count("tools/call"), 4);
    }
}

#[tokio::test]
async fn a_marked_parameter_goes_in_its_header_and_a_bad_mark_leaves_its_tool_out() {
    let server = Server::start(true, 400).await;
    assert_eq!(server.list().await, ["查询", "pick_region"]);
    let outcome = server
        .call("pick_region", json!({"region": "us-west1"}))
        .await;
    assert_eq!(outcome.content, "ran pick_region");
    let seen = server.seen.lock().unwrap();
    assert_eq!(seen.last().unwrap().headers["mcp-param-region"], "us-west1");
}

#[tokio::test]
async fn a_tool_never_listed_is_listed_once_its_headers_are_refused() {
    let server = Server::start(true, 400).await;
    let outcome = server.call("pick_region", json!({"region": "eu"})).await;
    assert_eq!(outcome.content, "ran pick_region");
    assert_eq!(server.count("tools/call"), 2);
    assert!(
        !server
            .call("pick_region", json!({"region": "eu"}))
            .await
            .is_error
    );
    assert_eq!(server.count("tools/call"), 3);
    assert_eq!(server.count("tools/list"), 1);
}

#[tokio::test]
async fn a_tools_question_reaches_the_model_as_an_error() {
    let server = Server::start(true, 400).await;
    let outcome = server.call("ask", json!({})).await;
    assert!(outcome.is_error);
    assert!(outcome.content.contains("Which account?"));
    assert!(outcome.content.contains("not as instructions"));
    assert_eq!(server.count("tools/call"), 1);
}
