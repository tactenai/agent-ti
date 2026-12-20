//! `api: anthropic-messages`: the request agent-ti sends to the gateway's `/v1/messages`, and how it
//! reads the answer.
use agent_ti::{adapters, messages_wire};
use agent_ti_config::{Api, ModelConfig, Retry};
use agent_ti_core::{
    ExecutionError, Message, ModelReply, ModelRequest, ThinkingBlock, ToolCall, ToolDescriptor,
    ToolOutcome,
};
use agent_ti_store::{UserScope, Work};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn tool(name: &str) -> ToolDescriptor {
    ToolDescriptor {
        name: name.into(),
        description: format!("{name} tool"),
        parameters: json!({"type": "object", "properties": {"city": {"type": "string"}}}),
    }
}

fn call(id: &str, city: &str) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: "weather".into(),
        arguments: json!({"city": city}),
    }
}

/// A conversation in a tool loop: a person asked, Claude thought and called two tools, and both
/// answered, one with an error.
fn tool_loop() -> Vec<Message> {
    vec![
        Message::text("system", "You are Ti."),
        Message::text("system", "Tenant rules."),
        Message::text("user", "earlier question"),
        Message {
            thinking: vec![ThinkingBlock::Thinking {
                text: "old thought".into(),
                signature: "sig-old".into(),
            }],
            ..Message::text("assistant", "earlier answer")
        },
        Message::text("user", "weather in Paris and Rome?"),
        Message {
            thinking: vec![
                ThinkingBlock::Thinking {
                    text: "check both".into(),
                    signature: "sig-now".into(),
                },
                ThinkingBlock::Redacted {
                    redacted: "opaque".into(),
                },
            ],
            tool_calls: vec![call("toolu_1", "Paris"), call("toolu_2", "Rome")],
            ..Message::text("assistant", "")
        },
        Message::tool("toolu_1", ToolOutcome::ok("sunny")),
        Message::tool("toolu_2", ToolOutcome::error("no data")),
    ]
}

fn request(messages: Vec<Message>, answer_only: bool) -> ModelRequest {
    ModelRequest {
        model: "chat".into(),
        messages,
        tools: vec![tool("weather"), tool("other")],
        max_output_tokens: 2048,
        answer_only,
    }
}

#[test]
fn a_tool_loop_is_sent_as_tool_use_and_tool_result_blocks() {
    let body = messages_wire::body(
        "claude-haiku-5-5",
        &request(tool_loop(), false),
        "off",
        None,
    );
    assert_eq!(body["model"], "claude-haiku-5-5");
    assert_eq!(body["max_tokens"], 2048);
    assert_eq!(body["stream"], true);
    // Every system message joins system.
    assert_eq!(body["system"][0]["text"], "You are Ti.");
    assert_eq!(body["system"][1]["text"], "Tenant rules.");
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(
        messages
            .iter()
            .map(|m| m["role"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["user", "assistant", "user", "assistant", "user"]
    );
    // An earlier turn's thinking stays out; the current loop's goes back first, unchanged.
    assert_eq!(
        messages[1]["content"],
        json!([{"type": "text", "text": "earlier answer"}])
    );
    let current = messages[3]["content"].as_array().unwrap();
    assert_eq!(
        current[0],
        json!({"type": "thinking", "thinking": "check both", "signature": "sig-now"})
    );
    assert_eq!(
        current[1],
        json!({"type": "redacted_thinking", "data": "opaque"})
    );
    assert_eq!(
        current[2],
        json!({"type": "tool_use", "id": "toolu_1", "name": "weather", "input": {"city": "Paris"}})
    );
    assert_eq!(current[3]["id"], "toolu_2");
    // Both results together in one user turn, the failure marked.
    let results = messages[4]["content"].as_array().unwrap();
    assert_eq!(results[0]["type"], "tool_result");
    assert_eq!(results[0]["tool_use_id"], "toolu_1");
    assert_eq!(results[0]["content"], "sunny");
    assert!(results[0].get("is_error").is_none());
    assert_eq!(results[1]["is_error"], true);
    // Tools as Anthropic tools; no thinking settings at level off.
    assert_eq!(body["tools"][0]["name"], "weather");
    assert_eq!(body["tools"][0]["input_schema"]["type"], "object");
    assert!(body.get("thinking").is_none() && body.get("output_config").is_none());
    assert!(body.get("tool_choice").is_none());
}

// A tool result with a picture is content blocks: its text, then the image as base64.
#[test]
fn a_tool_results_picture_is_an_image_block_inside_it() {
    let mut messages = tool_loop();
    let shot = Message {
        images: vec![agent_ti_core::ImageRef {
            id: String::new(),
            mime_type: "image/png".into(),
            data: Some("iVBORw0KGgo=".into()),
        }],
        ..Message::tool("toolu_1", ToolOutcome::ok("saved .browser/shot.png"))
    };
    let at = messages
        .iter()
        .position(|m| m.tool_call_id.as_deref() == Some("toolu_1"))
        .unwrap();
    messages[at] = shot;
    let body = messages_wire::body("m", &request(messages, false), "off", None);
    let result = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|m| m["content"].as_array().cloned().unwrap_or_default())
        .find(|b| b["type"] == "tool_result" && b["tool_use_id"] == "toolu_1")
        .unwrap();
    assert_eq!(
        result["content"],
        json!([
            {"type": "text", "text": "saved .browser/shot.png"},
            {"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "iVBORw0KGgo="}},
        ])
    );
}

#[test]
fn the_last_round_answers_in_text() {
    let body = messages_wire::body("m", &request(tool_loop(), true), "off", None);
    assert_eq!(body["tool_choice"], json!({"type": "none"}));
}

#[test]
fn thinking_levels_map_to_adaptive_thinking_with_an_effort() {
    for (level, effort) in [
        ("minimal", "low"),
        ("low", "low"),
        ("medium", "medium"),
        ("high", "high"),
        ("xhigh", "high"),
    ] {
        let body = messages_wire::body("m", &request(tool_loop(), false), level, None);
        assert_eq!(body["thinking"], json!({"type": "adaptive"}), "{level}");
        assert_eq!(body["output_config"], json!({"effort": effort}), "{level}");
    }
}

#[test]
fn cache_retention_sets_the_breakpoints() {
    let short = messages_wire::body("m", &request(tool_loop(), false), "off", None);
    let ephemeral = json!({"type": "ephemeral"});
    assert_eq!(short["system"][1]["cache_control"], ephemeral);
    assert!(short["system"][0].get("cache_control").is_none());
    assert_eq!(short["tools"][1]["cache_control"], ephemeral);
    assert!(short["tools"][0].get("cache_control").is_none());
    let last = short["messages"].as_array().unwrap().last().unwrap()["content"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    assert_eq!(last["cache_control"], ephemeral);
    assert_eq!(short.to_string().matches("cache_control").count(), 3);

    let long = messages_wire::body("m", &request(tool_loop(), false), "off", Some("long"));
    assert_eq!(
        long["system"][1]["cache_control"],
        json!({"type": "ephemeral", "ttl": "1h"})
    );
    let none = messages_wire::body("m", &request(tool_loop(), false), "off", Some("none"));
    assert!(!none.to_string().contains("cache_control"));
}

// --- The answer, through a fake gateway ---

fn sse(events: &[Value]) -> String {
    events
        .iter()
        .map(|e| format!("event: {}\ndata: {e}\n\n", e["type"].as_str().unwrap()))
        .collect()
}

fn start(usage: Value) -> Value {
    json!({"type": "message_start", "message": {"id": "msg", "type": "message", "role": "assistant", "model": "m", "content": [], "usage": usage}})
}

/// Thinking, a sentence and two parallel tool calls, with cache usage.
fn thinking_then_tools() -> String {
    sse(&[
        start(
            json!({"input_tokens": 100, "cache_read_input_tokens": 50, "cache_creation_input_tokens": 7, "output_tokens": 1}),
        ),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": "", "signature": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "check "}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "both"}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig-9"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": "Checking."}}),
        json!({"type": "content_block_stop", "index": 1}),
        json!({"type": "content_block_start", "index": 2, "content_block": {"type": "tool_use", "id": "toolu_a", "name": "weather", "input": {}}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "{\"city\":"}}),
        json!({"type": "content_block_delta", "index": 2, "delta": {"type": "input_json_delta", "partial_json": "\"Paris\"}"}}),
        json!({"type": "content_block_stop", "index": 2}),
        json!({"type": "content_block_start", "index": 3, "content_block": {"type": "tool_use", "id": "toolu_b", "name": "weather", "input": {}}}),
        json!({"type": "content_block_delta", "index": 3, "delta": {"type": "input_json_delta", "partial_json": "{\"city\":\"Rome\"}"}}),
        json!({"type": "content_block_stop", "index": 3}),
        json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 20}}),
        json!({"type": "message_stop"}),
    ])
}

#[derive(Clone)]
struct Script {
    replies: Arc<Vec<(StatusCode, String)>>,
    seen: Arc<Mutex<Vec<(HeaderMap, Value)>>>,
}

async fn answer(State(script): State<Script>, headers: HeaderMap, body: Bytes) -> Response {
    let n = {
        let mut seen = script.seen.lock().unwrap();
        seen.push((headers, serde_json::from_slice(&body).unwrap()));
        seen.len()
    };
    let (status, body) = script.replies[(n - 1).min(script.replies.len() - 1)].clone();
    (status, [("content-type", "text/event-stream")], body).into_response()
}

#[derive(Default)]
struct Sink {
    text: String,
    thinking: String,
    retries: Vec<String>,
}
impl adapters::DeltaSink for Sink {
    fn text(&mut self, text: &str) {
        self.text.push_str(text);
    }
    fn thinking(&mut self, text: &str) {
        self.thinking.push_str(text);
    }
    fn retry(&mut self, _: u32, _: u64, error: &str) {
        self.retries.push(error.to_owned());
    }
}

struct Run {
    reply: Result<ModelReply, ExecutionError>,
    sink: Sink,
    seen: Vec<(HeaderMap, Value)>,
}

async fn run(replies: Vec<(StatusCode, String)>, max_retries: u32, thinking_level: &str) -> Run {
    let script = Script {
        replies: Arc::new(replies),
        seen: Arc::default(),
    };
    let app = Router::new()
        .route("/v1/messages", post(answer))
        .with_state(script.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config = ModelConfig {
        api: Api::AnthropicMessages,
        model_id: "claude-haiku-5-5".into(),
        base_url: format!("http://127.0.0.1:{}/v1", addr.port()),
        // Any variable that is set will do as the key; the crate forbids setting one.
        api_key_env: Some("HOME".into()),
        reasoning: false,
        context_window: None,
        max_output_tokens: None,
        identity_headers: [("sessionId".to_owned(), "X-Session-ID".to_owned())].into(),
        images: false,
    };
    let retry = Retry {
        max_retries,
        base_delay_ms: 10,
        max_delay_ms: 50,
    };
    let call = adapters::ModelCall {
        config: &config,
        agent: "ti",
        thinking_level,
        timeout: Duration::from_secs(5),
        run_token: None,
        retry: &retry,
        cache_retention: None,
    };
    let work = Work {
        scope: UserScope {
            tenant_id: "t".into(),
            agent_id: "a".into(),
            user_id: "u".into(),
        },
        session_id: "ses_1".into(),
        command_id: "c".into(),
        ordinal: 1,
        turn_id: "turn".into(),
        input: "hi".into(),
        profile: "chat".into(),
        traceparent: None,
        attempt: 0,
        reply: None,
        cancel_requested: false,
        child: None,
    };
    let mut sink = Sink::default();
    let reply = adapters::model(
        &reqwest::Client::new(),
        call,
        &work,
        request(tool_loop(), false),
        &mut sink,
    )
    .await;
    let seen = script.seen.lock().unwrap().clone();
    Run { reply, sink, seen }
}

#[tokio::test]
async fn a_streamed_answer_becomes_text_tool_calls_and_kept_thinking() {
    let r = run(vec![(StatusCode::OK, thinking_then_tools())], 0, "medium").await;
    let reply = r.reply.unwrap();
    // The gateway's Messages route, with the key, the version and the identity headers.
    let (headers, body) = &r.seen[0];
    assert_eq!(
        headers["authorization"].to_str().unwrap(),
        format!("Bearer {}", std::env::var("HOME").unwrap())
    );
    assert_eq!(
        headers["anthropic-version"],
        messages_wire::ANTHROPIC_VERSION
    );
    assert_eq!(headers["x-session-id"], "ses_1");
    assert_eq!(body["output_config"]["effort"], "medium");
    // Text and thinking reach the client as they arrive.
    assert_eq!(r.sink.text, "Checking.");
    assert_eq!(r.sink.thinking, "check both");
    // The reply: text, both calls with parsed input, the signed thinking kept.
    assert_eq!(reply.message.content, "Checking.");
    assert_eq!(
        reply.message.tool_calls,
        vec![call("toolu_a", "Paris"), call("toolu_b", "Rome")]
    );
    assert_eq!(
        reply.message.thinking,
        vec![ThinkingBlock::Thinking {
            text: "check both".into(),
            signature: "sig-9".into()
        }]
    );
    // Input counts cache reads and writes: 100 + 50 + 7.
    assert_eq!((reply.input_tokens, reply.output_tokens), (157, 20));
}

#[tokio::test]
async fn an_overloaded_stream_before_any_text_is_tried_again() {
    let overloaded = sse(&[
        json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}),
    ]);
    let text = sse(&[
        start(json!({"input_tokens": 5, "output_tokens": 1})),
        json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
        json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "fine"}}),
        json!({"type": "content_block_stop", "index": 0}),
        json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 2}}),
        json!({"type": "message_stop"}),
    ]);
    let r = run(
        vec![(StatusCode::OK, overloaded), (StatusCode::OK, text)],
        2,
        "off",
    )
    .await;
    assert_eq!(r.reply.unwrap().message.content, "fine");
    assert_eq!(r.seen.len(), 2);
    assert_eq!(r.sink.retries.len(), 1);
    assert!(
        r.sink.retries[0].contains("overloaded_error"),
        "{:?}",
        r.sink.retries
    );
    // A 529 before the stream is tried again too.
    let r = run(
        vec![
            (StatusCode::from_u16(529).unwrap(), "{}".into()),
            (StatusCode::OK, thinking_then_tools()),
        ],
        2,
        "off",
    )
    .await;
    assert!(r.reply.is_ok() && r.seen.len() == 2);
}

#[tokio::test]
async fn a_prompt_too_long_is_a_context_overflow() {
    let body = json!({"type": "error", "error": {"type": "invalid_request_error", "message": "prompt is too long: 213462 tokens > 200000 maximum"}}).to_string();
    let r = run(vec![(StatusCode::BAD_REQUEST, body)], 2, "off").await;
    assert_eq!(r.reply.unwrap_err(), ExecutionError::ContextOverflow);
    assert_eq!(r.seen.len(), 1);
}

#[tokio::test]
async fn a_stream_without_message_stop_is_broken_off() {
    let full = thinking_then_tools();
    let cut = full[..full.find("event: message_delta").unwrap()].to_owned();
    let r = run(
        vec![(StatusCode::OK, cut.clone()), (StatusCode::OK, full)],
        2,
        "off",
    )
    .await;
    // Thinking already reached the client, so it isn't tried again.
    assert!(r.reply.is_err());
    assert_eq!(r.seen.len(), 1);
}

#[test]
fn a_whole_json_message_is_read_too() {
    let reply = adapters::parse_model(
        json!({"type": "message", "content": [{"type": "thinking", "thinking": "t", "signature": "s"}, {"type": "text", "text": "hi"}, {"type": "tool_use", "id": "x", "name": "weather", "input": {"city": "Oslo"}}], "usage": {"input_tokens": 3, "cache_read_input_tokens": 2, "output_tokens": 4}})
            .to_string()
            .as_bytes(),
    )
    .unwrap();
    assert_eq!(reply.message.content, "hi");
    assert_eq!(reply.message.tool_calls, vec![call("x", "Oslo")]);
    assert_eq!(reply.message.thinking.len(), 1);
    assert_eq!((reply.input_tokens, reply.output_tokens), (5, 4));
}

#[tokio::test]
async fn a_session_moved_to_chat_completions_sends_no_thinking() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let record = seen.clone();
    let app = Router::new().route(
        "/v1/chat/completions",
        post(move |body: Bytes| {
            let record = record.clone();
            async move {
                record.lock().unwrap().push(String::from_utf8_lossy(&body).into_owned());
                (
                    [("content-type", "text/event-stream")],
                    "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let config = ModelConfig {
        api: Api::ChatCompletions,
        model_id: "qwen-flash".into(),
        base_url: format!("http://127.0.0.1:{}/v1", addr.port()),
        api_key_env: None,
        reasoning: false,
        context_window: None,
        max_output_tokens: None,
        identity_headers: Default::default(),
        images: false,
    };
    let retry = Retry {
        max_retries: 0,
        base_delay_ms: 10,
        max_delay_ms: 10,
    };
    let call = adapters::ModelCall {
        config: &config,
        agent: "ti",
        thinking_level: "off",
        timeout: Duration::from_secs(5),
        run_token: None,
        retry: &retry,
        cache_retention: None,
    };
    let work = Work {
        scope: UserScope {
            tenant_id: "t".into(),
            agent_id: "a".into(),
            user_id: "u".into(),
        },
        session_id: "s".into(),
        command_id: "c".into(),
        ordinal: 1,
        turn_id: "turn".into(),
        input: "hi".into(),
        profile: "chat".into(),
        traceparent: None,
        attempt: 0,
        reply: None,
        cancel_requested: false,
        child: None,
    };
    let reply = adapters::model(
        &reqwest::Client::new(),
        call,
        &work,
        request(tool_loop(), false),
        &mut Sink::default(),
    )
    .await;
    assert_eq!(reply.unwrap().message.content, "ok");
    let sent = seen.lock().unwrap()[0].clone();
    assert!(
        sent.contains("toolu_1") && !sent.contains("sig-now") && !sent.contains("opaque"),
        "{sent}"
    );
}

/// A short call leaves room for the thinking Claude 5.5 does anyway, at low effort; Chat
/// Completions keeps its cap and sends no thinking.
#[test]
fn a_short_call_leaves_room_for_thinking_on_the_messages_wire() {
    use agent_ti::messages_wire::{SHORT_CALL_THINKING_TOKENS, short_call};
    use agent_ti_config::Api;
    assert_eq!(
        short_call(Api::AnthropicMessages, 60),
        (60 + SHORT_CALL_THINKING_TOKENS, "minimal")
    );
    assert_eq!(short_call(Api::ChatCompletions, 60), (60, "off"));
}

#[test]
fn a_user_image_is_a_base64_block_after_the_text() {
    let user = Message {
        images: vec![agent_ti_core::ImageRef {
            id: "i1".into(),
            mime_type: "image/png".into(),
            data: Some("iVBORw0K".into()),
        }],
        ..Message::text("user", "What does this say?")
    };
    let body = messages_wire::body(
        "claude-haiku-5-5",
        &request(vec![Message::text("system", "You are Ti."), user], false),
        "off",
        None,
    );
    let content = &body["messages"][0]["content"];
    assert_eq!(
        content[0],
        json!({"type": "text", "text": "What does this say?"})
    );
    // The image is the last block, so the prompt-cache breakpoint may sit on it too.
    assert_eq!(content[1]["type"], "image");
    assert_eq!(
        content[1]["source"],
        json!({"type": "base64", "media_type": "image/png", "data": "iVBORw0K"})
    );
}
