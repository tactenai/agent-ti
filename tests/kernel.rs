use agent_ti_core::*;
use serde_json::json;
use std::{sync::Mutex, time::Duration};
struct Script(Mutex<Vec<ModelReply>>);
impl ModelPort for Script {
    fn generate<'a>(
        &'a self,
        _: ModelRequest,
    ) -> BoxFuture<'a, Result<ModelReply, ExecutionError>> {
        Box::pin(async move { Ok(self.0.lock().unwrap().remove(0)) })
    }
}
struct Echo;
impl ToolPort for Echo {
    fn invoke<'a>(&'a self, call: ToolCall) -> BoxFuture<'a, Result<ToolOutcome, ExecutionError>> {
        Box::pin(async move {
            if call.name != "echo" {
                return Ok(ToolOutcome::error(format!("Unknown tool {:?}.", call.name)));
            }
            // Later calls finish first, to show results keep the calls' order.
            let delay = 30 - call.arguments["v"].as_u64().unwrap_or(0).min(3) * 10;
            tokio::time::sleep(Duration::from_millis(delay)).await;
            if call.arguments["fail"] == true {
                return Ok(ToolOutcome::error("server said no"));
            }
            Ok(ToolOutcome::ok(call.arguments.to_string()))
        })
    }
}
fn call(id: &str, name: &str, arguments: serde_json::Value) -> ToolCall {
    ToolCall {
        id: id.into(),
        name: name.into(),
        arguments,
    }
}
fn calls(list: Vec<ToolCall>) -> Message {
    Message {
        tool_calls: list,
        ..Message::text("assistant", "")
    }
}
fn echo() -> Vec<ToolDescriptor> {
    vec![ToolDescriptor {
        name: "echo".into(),
        description: String::new(),
        parameters: json!({"type":"object"}),
    }]
}
fn reply(message: Message) -> ModelReply {
    ModelReply {
        message,
        input_tokens: 5,
        output_tokens: 2,
        truncated: false,
    }
}
fn spec() -> ExecutionSpec {
    ExecutionSpec {
        instructions: vec!["system".into()],
        model: "test".into(),
        max_output_tokens: 32,
        max_tool_rounds: 2,
        max_parallel_tools: 4,
        end_turn_tools: vec![],
        first_tool: None,
        tool_images: false,
    }
}
#[tokio::test]
async fn zero_plugin_model_and_complete_tool_round() {
    let script = Script(Mutex::new(vec![
        reply(calls(vec![call("c", "echo", json!({"v":1}))])),
        reply(Message::text("assistant", "done")),
    ]));
    let result = execute(
        &spec(),
        vec![Message::text("user", "tool")],
        echo(),
        &script,
        &Echo,
        4096,
    )
    .await
    .unwrap();
    assert_eq!(
        result
            .messages
            .iter()
            .map(|m| m.role.as_str())
            .collect::<Vec<_>>(),
        ["assistant", "tool", "assistant"]
    );
    assert_eq!(result.input_tokens, 10);
    let script = Script(Mutex::new(vec![reply(Message::text("assistant", "hello"))]));
    assert_eq!(
        execute(
            &spec(),
            vec![Message::text("user", "hi")],
            vec![],
            &script,
            &Echo,
            4096
        )
        .await
        .unwrap()
        .messages[0]
            .content,
        "hello"
    );
}
#[test]
fn context_keeps_whole_tool_rounds_and_rejects_invalid_or_oversized_mandatory_input() {
    let history = vec![
        Message::text("user", "a".repeat(4096)),
        Message::text("assistant", "old"),
        Message::text("user", "new"),
    ];
    assert_eq!(context(&["system".into()], &history, 256).unwrap().len(), 2);
    assert_eq!(
        context(&["x".repeat(1024)], &history, 256).unwrap_err(),
        ExecutionError::ContextLimit
    );
    let bad = vec![
        Message::text("user", "hi"),
        Message::tool("missing", ToolOutcome::ok("dangling")),
    ];
    assert_eq!(
        context(&[], &bad, 4096).unwrap_err(),
        ExecutionError::InvalidToolRound
    );
}
#[test]
fn gateway_stream_normalization_handles_fragmented_tool_arguments_and_unicode() {
    let stream = "data: {\"choices\":[{\"delta\":{\"content\":\"😀é\",\"tool_calls\":[{\"index\":0,\"id\":\"c\",\"function\":{\"name\":\"echo\",\"arguments\":\"{\\\"v\\\":\"}}]}}]}\n\ndata: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"1}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n";
    let parsed = agent_ti::adapters::parse_model(stream.as_bytes()).unwrap();
    assert_eq!(parsed.message.tool_calls[0].arguments, json!({"v":1}));
    assert_eq!(parsed.message.content.encode_utf16().count(), 4);
    assert!(agent_ti::adapters::parse_model(b"data: {}\n\n").is_err());
}
#[tokio::test]
async fn tool_errors_go_back_to_the_model_and_parallel_results_keep_their_order() {
    let script = Script(Mutex::new(vec![
        reply(calls(vec![
            call("a", "echo", json!({"v":1})),
            call("b", "echo", json!({"v":2,"fail":true})),
            call("c", "missing_tool", json!({})),
            call("d", "echo", json!({"v":3})),
        ])),
        reply(Message::text("assistant", "corrected")),
    ]));
    let result = execute(
        &spec(),
        vec![Message::text("user", "tools")],
        echo(),
        &script,
        &Echo,
        8192,
    )
    .await
    .unwrap();
    let tools: Vec<_> = result
        .messages
        .iter()
        .filter(|m| m.role == "tool")
        .collect();
    assert_eq!(
        tools
            .iter()
            .map(|m| m.tool_call_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ["a", "b", "c", "d"]
    );
    assert_eq!(
        tools.iter().map(|m| m.is_error).collect::<Vec<_>>(),
        [false, true, true, false]
    );
    assert!(tools[2].content.contains("Unknown tool"));
    assert_eq!(result.messages.last().unwrap().content, "corrected");
}
struct Recorder(Mutex<Vec<ModelReply>>, Mutex<Vec<ModelRequest>>);
impl ModelPort for Recorder {
    fn generate<'a>(
        &'a self,
        request: ModelRequest,
    ) -> BoxFuture<'a, Result<ModelReply, ExecutionError>> {
        Box::pin(async move {
            self.1.lock().unwrap().push(request);
            Ok(self.0.lock().unwrap().remove(0))
        })
    }
}
#[tokio::test]
async fn the_last_round_answers_with_tools_off() {
    let model = Recorder(
        Mutex::new(vec![
            reply(calls(vec![call("a", "echo", json!({"v":1}))])),
            reply(calls(vec![call("b", "echo", json!({"v":2}))])),
            reply(Message::text("assistant", "what I found")),
        ]),
        Mutex::new(vec![]),
    );
    let result = execute(
        &spec(),
        vec![Message::text("user", "go")],
        echo(),
        &model,
        &Echo,
        4096,
    )
    .await
    .unwrap();
    assert_eq!(result.messages.last().unwrap().content, "what I found");
    {
        let requests = model.1.lock().unwrap();
        assert_eq!(
            requests.iter().map(|r| r.answer_only).collect::<Vec<_>>(),
            [false, false, true]
        );
        assert!(requests[2].messages[0].content.ends_with(LAST_ROUND));
        assert!(!requests[1].messages[0].content.contains(LAST_ROUND));
    }

    // A model that calls a tool anyway still ends the turn.
    let model = Recorder(
        Mutex::new(vec![
            reply(calls(vec![call("a", "echo", json!({}))])),
            reply(calls(vec![call("b", "echo", json!({}))])),
            reply(calls(vec![call("c", "echo", json!({}))])),
        ]),
        Mutex::new(vec![]),
    );
    let error = execute(
        &spec(),
        vec![Message::text("user", "go")],
        echo(),
        &model,
        &Echo,
        4096,
    )
    .await
    .unwrap_err();
    assert_eq!(error, ExecutionError::ToolRoundLimit);
}

#[tokio::test]
async fn a_round_of_only_handover_tools_ends_the_turn() {
    let tools = vec![
        ToolDescriptor {
            name: "echo".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        },
        ToolDescriptor {
            name: "other".into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        },
    ];
    let mut handover = spec();
    handover.end_turn_tools = vec!["echo".into()];
    let said = Message {
        tool_calls: vec![
            call("a", "echo", json!({"v":1})),
            call("b", "echo", json!({"v":2})),
        ],
        ..Message::text("assistant", "handing it over")
    };
    // One model call, then the turn ends with the text written alongside the calls.
    let model = Recorder(Mutex::new(vec![reply(said)]), Mutex::new(vec![]));
    let result = execute(
        &handover,
        vec![Message::text("user", "go")],
        tools.clone(),
        &model,
        &Echo,
        4096,
    )
    .await
    .unwrap();
    assert_eq!(model.1.lock().unwrap().len(), 1);
    assert_eq!(
        result
            .messages
            .iter()
            .map(|m| m.role.as_str())
            .collect::<Vec<_>>(),
        ["assistant", "tool", "tool", "assistant"]
    );
    assert_eq!(result.messages.last().unwrap().content, "handing it over");

    // A failed handover, or a round with another tool in it, goes back to the model.
    for calls_made in [
        vec![call("a", "echo", json!({"fail":true}))],
        vec![call("a", "echo", json!({})), call("b", "other", json!({}))],
    ] {
        let model = Recorder(
            Mutex::new(vec![
                reply(calls(calls_made)),
                reply(Message::text("assistant", "done")),
            ]),
            Mutex::new(vec![]),
        );
        let result = execute(
            &handover,
            vec![Message::text("user", "go")],
            tools.clone(),
            &model,
            &Echo,
            4096,
        )
        .await
        .unwrap();
        assert_eq!(model.1.lock().unwrap().len(), 2);
        assert_eq!(result.messages.last().unwrap().content, "done");
    }
}

#[tokio::test]
async fn the_first_tool_is_asked_for_not_forced() {
    let mut asked = spec();
    asked.first_tool = Some("echo".into());
    asked.max_tool_rounds = 2;
    let model = Recorder(
        Mutex::new(vec![
            reply(calls(vec![call("a", "echo", json!({"v":1}))])),
            reply(calls(vec![call("b", "echo", json!({"v":2}))])),
            reply(Message::text("assistant", "found")),
        ]),
        Mutex::new(vec![]),
    );
    execute(
        &asked,
        vec![Message::text("user", "look it up")],
        echo(),
        &model,
        &Echo,
        4096,
    )
    .await
    .unwrap();
    let requests = model.1.lock().unwrap();
    let line = agent_ti_core::first_tool_line("echo");
    let asks = |r: &ModelRequest| {
        r.messages
            .iter()
            .any(|m| m.role == "system" && m.content.contains(&line))
    };
    // Every round that can call tools carries the same line, and the last, with tools off,
    // doesn't. Nothing forces a call: the request has no field for it.
    assert_eq!(
        requests.iter().map(asks).collect::<Vec<_>>(),
        [true, true, false]
    );
    assert_eq!(
        requests.iter().map(|r| r.answer_only).collect::<Vec<_>>(),
        [false, false, true]
    );
    assert!(
        !serde_json::to_string(&requests[0])
            .unwrap()
            .contains("force")
    );
}

#[tokio::test]
async fn the_first_tool_is_not_asked_for_when_it_is_not_offered() {
    let mut asked = spec();
    asked.first_tool = Some("missing".into());
    let model = Recorder(
        Mutex::new(vec![reply(Message::text("assistant", "hi"))]),
        Mutex::new(vec![]),
    );
    execute(
        &asked,
        vec![Message::text("user", "hi")],
        echo(),
        &model,
        &Echo,
        4096,
    )
    .await
    .unwrap();
    let requests = model.1.lock().unwrap();
    assert!(
        !requests[0]
            .messages
            .iter()
            .any(|m| m.content.contains("missing"))
    );
}

/// Counts what it runs.
struct Counting(Mutex<Vec<String>>);
impl ToolPort for Counting {
    fn invoke<'a>(&'a self, call: ToolCall) -> BoxFuture<'a, Result<ToolOutcome, ExecutionError>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(call.id);
            Ok(ToolOutcome::ok("ran"))
        })
    }
}

#[tokio::test]
async fn a_call_the_output_limit_cut_off_is_never_run_and_the_model_is_told_why() {
    // What arrived of the second call parses, so only the stop reason says it's incomplete.
    let mut cut = reply(calls(vec![
        call("whole", "echo", json!({"v": 1})),
        call("cut", "echo", json!({"v": "rm -rf old"})),
    ]));
    cut.truncated = true;
    let script = Script(Mutex::new(vec![
        cut,
        reply(Message::text("assistant", "done")),
    ]));
    let ran = Counting(Mutex::new(vec![]));
    let result = execute(
        &spec(),
        vec![Message::text("user", "write it")],
        echo(),
        &script,
        &ran,
        4096,
    )
    .await
    .unwrap();
    assert_eq!(*ran.0.lock().unwrap(), ["whole"]);
    let told = &result.messages[2];
    assert!(told.is_error && told.tool_call_id.as_deref() == Some("cut"));
    assert!(
        told.content.contains("32 tokens") && told.content.contains("a part at a time"),
        "{}",
        told.content
    );
}

#[tokio::test]
async fn a_turn_never_ends_in_silence() {
    let run = async |replies: Vec<ModelReply>| {
        execute(
            &spec(),
            vec![Message::text("user", "make it")],
            echo(),
            &Script(Mutex::new(replies)),
            &Echo,
            8192,
        )
        .await
        .unwrap()
        .messages
    };
    let empty = || reply(Message::text("assistant", " "));
    let tool = |id: &str| reply(calls(vec![call(id, "echo", json!({}))]));
    // Asked once more, also on the last round, which has no other round to use.
    let last = run(vec![
        tool("a"),
        tool("b"),
        empty(),
        reply(Message::text("assistant", "Here's where I got.")),
    ])
    .await;
    assert_eq!(last.last().unwrap().content, "Here's where I got.");
    assert_eq!(last.iter().filter(|m| m.role == "assistant").count(), 3);
    // Empty twice: the person is told, and what the tools did is kept.
    let silent = run(vec![tool("a"), empty(), empty()]).await;
    assert_eq!(silent.last().unwrap().content, NOTHING_SAID);
    assert_eq!(silent.len(), 3);
}

#[test]
fn both_wires_say_when_a_reply_hit_its_limit() {
    let chat = |reason: &str| {
        let stream = format!(
            "data: {}\n\ndata: [DONE]\n\n",
            json!({"choices": [{"delta": {"content": "x"}, "finish_reason": reason}]})
        );
        let whole = json!({"choices": [{"message": {"content": "x"}, "finish_reason": reason}], "usage": {}});
        let a = agent_ti::adapters::parse_model(stream.as_bytes())
            .unwrap()
            .truncated;
        let b = agent_ti::adapters::parse_model(whole.to_string().as_bytes())
            .unwrap()
            .truncated;
        assert_eq!(a, b);
        a
    };
    assert!(chat("length") && !chat("stop") && !chat("tool_calls"));
    let messages = |reason: &str| {
        let mut r = agent_ti::messages_wire::Reply::default();
        for e in [
            json!({"type": "message_delta", "delta": {"stop_reason": reason}, "usage": {"output_tokens": 9}}),
            json!({"type": "message_stop"}),
        ] {
            r.line(
                &format!("data: {e}"),
                &mut String::new(),
                &mut String::new(),
            )
            .unwrap();
        }
        let whole = json!({"type": "message", "content": [{"type": "text", "text": "x"}], "stop_reason": reason, "usage": {}});
        let b = agent_ti::adapters::parse_model(whole.to_string().as_bytes())
            .unwrap()
            .truncated;
        let a = r.finish().unwrap().truncated;
        assert_eq!(a, b);
        a
    };
    assert!(messages("max_tokens") && !messages("end_turn") && !messages("tool_use"));
}

/// Sends every answer back until the model can't go on, then replaces it.
struct Strict(Mutex<Vec<bool>>);
impl ExecutionHooks for Strict {
    fn on_final_answer<'a>(
        &'a self,
        _: &'a Message,
        last: bool,
    ) -> BoxFuture<'a, Result<FinalAnswer, ExecutionError>> {
        Box::pin(async move {
            self.0.lock().unwrap().push(last);
            Ok(if last {
                FinalAnswer::Replace {
                    text: "ours".into(),
                    source: "strict".into(),
                }
            } else {
                FinalAnswer::Continue {
                    correction: "again".into(),
                }
            })
        })
    }
}
#[tokio::test]
async fn hooks_know_the_last_round_and_can_replace_its_answer() {
    let model = Recorder(
        Mutex::new(vec![
            reply(Message::text("assistant", "one")),
            reply(calls(vec![call("a", "echo", json!({"v":1}))])),
            reply(Message::text("assistant", "two")),
        ]),
        Mutex::new(vec![]),
    );
    let hooks = Strict(Mutex::new(vec![]));
    let history = vec![Message::text("user", "go")];
    let result = execute_with_hooks(&spec(), history, echo(), &model, &Echo, &hooks, 4096)
        .await
        .unwrap();
    assert_eq!(*hooks.0.lock().unwrap(), [false, true]);
    // The model read what the turn doesn't keep.
    let read = &model.1.lock().unwrap()[2].messages;
    let read: Vec<_> = read.iter().map(|m| m.content.as_str()).collect();
    assert_eq!(read[1..4], ["go", "one", "again"]);
    let kept: Vec<_> = result
        .messages
        .iter()
        .map(|m| (m.role.as_str(), m.content.as_str()))
        .collect();
    assert_eq!(
        kept,
        [
            ("assistant", ""),
            ("tool", r#"{"v":1}"#),
            ("assistant", "ours")
        ]
    );
    assert_eq!(
        result.messages.last().unwrap().source.as_deref(),
        Some("strict")
    );
}
