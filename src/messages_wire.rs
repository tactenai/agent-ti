//! Anthropic's Messages API, as the model gateway serves it at `{baseUrl}/messages`: the request
//! body for a model entry with `api: anthropic-messages`, and its answer read back.
use agent_ti_core::*;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The `anthropic-version` sent with every Messages request.
pub const ANTHROPIC_VERSION: &str = "2023-06-01";

/// Output tokens a short call (an acknowledgement, a greeting) adds on this wire for thinking.
pub const SHORT_CALL_THINKING_TOKENS: u32 = 1024;

/// `max_tokens` and thinking level for a short call whose text needs `text_tokens`. Claude 5.5
/// models think even with no thinking settings, and thinking counts against `max_tokens`, so on
/// this wire a cap sized for the text alone can be spent before any text: the call asks for
/// low effort and leaves room for the thinking. Chat Completions keeps the cap as it is.
pub fn short_call(api: agent_ti_config::Api, text_tokens: u32) -> (u32, &'static str) {
    match api {
        agent_ti_config::Api::AnthropicMessages => {
            (text_tokens + SHORT_CALL_THINKING_TOKENS, "minimal")
        }
        agent_ti_config::Api::ChatCompletions => (text_tokens, "off"),
    }
}

/// pi-ai's effort for a thinking level; `off` sends no thinking settings at all, never
/// `{"type": "disabled"}`, which Claude 5.5 models refuse.
fn effort(level: &str) -> Option<&'static str> {
    match level {
        "off" | "" => None,
        "minimal" | "low" => Some("low"),
        "medium" => Some("medium"),
        _ => Some("high"),
    }
}

/// `cache_control` for `durable.stream.cacheRetention`: `short` (the default) is ephemeral,
/// `long` asks for an hour, `none` sends none.
fn cache_control(retention: Option<&str>) -> Option<Value> {
    match retention.unwrap_or("short") {
        "none" => None,
        "long" => Some(json!({"type": "ephemeral", "ttl": "1h"})),
        _ => Some(json!({"type": "ephemeral"})),
    }
}

/// A past tool call's arguments as the object both wires need: ones that arrived as broken JSON,
/// as a reply cut off at its limit leaves them, are kept as text inside one. A provider refuses
/// the whole request over any that isn't an object.
pub(crate) fn tool_input(arguments: &Value) -> Value {
    match arguments {
        Value::Object(_) => arguments.clone(),
        Value::Null => json!({}),
        other => json!({ "arguments": other }),
    }
}

/// The Messages request body for `request`. System messages become `system`; a tool call is a
/// `tool_use` block and its result a `tool_result` block in the next user turn, consecutive
/// turns of one role joined. Thinking blocks go back only in the current tool loop, the
/// assistant messages after the last user message, which is where Claude needs them.
pub fn body(
    model_id: &str,
    request: &ModelRequest,
    thinking_level: &str,
    cache_retention: Option<&str>,
) -> Value {
    let cache = cache_control(cache_retention);
    let mut system: Vec<Value> = vec![];
    let mut turns: Vec<(String, Vec<Value>)> = vec![];
    let last_user = request.messages.iter().rposition(|m| m.role == "user");
    let mut push = |role: &str, blocks: Vec<Value>| {
        if blocks.is_empty() {
            return;
        }
        match turns.last_mut() {
            Some((last, existing)) if last == role => existing.extend(blocks),
            _ => turns.push((role.to_owned(), blocks)),
        }
    };
    for (i, m) in request.messages.iter().enumerate() {
        match m.role.as_str() {
            "system" => {
                if !m.content.is_empty() {
                    system.push(json!({"type": "text", "text": m.content}));
                }
            }
            "user" => {
                let mut blocks = vec![];
                if !m.content.is_empty() {
                    blocks.push(json!({"type": "text", "text": m.content}));
                }
                // Text first, then the images in the order given. Only images whose bytes the
                // request carries go; the window (`crate::images`) left the rest as notes.
                for image in &m.images {
                    if let Some(data) = &image.data {
                        blocks.push(json!({"type": "image", "source": {"type": "base64", "media_type": image.mime_type, "data": data}}));
                    }
                }
                push("user", blocks);
            }
            "assistant" => {
                let mut blocks = vec![];
                if last_user.is_none_or(|u| i > u) {
                    for t in &m.thinking {
                        blocks.push(match t {
                            ThinkingBlock::Thinking { text, signature } => {
                                json!({"type": "thinking", "thinking": text, "signature": signature})
                            }
                            ThinkingBlock::Redacted { redacted } => {
                                json!({"type": "redacted_thinking", "data": redacted})
                            }
                        });
                    }
                }
                if !m.content.is_empty() {
                    blocks.push(json!({"type": "text", "text": m.content}));
                }
                for c in &m.tool_calls {
                    blocks.push(json!({"type": "tool_use", "id": c.id, "name": c.name, "input": tool_input(&c.arguments)}));
                }
                push("assistant", blocks);
            }
            "tool" => {
                // A result with pictures is content blocks: its text, then each image.
                let images: Vec<Value> = m
                    .images
                    .iter()
                    .filter_map(|i| {
                        let data = i.data.as_ref()?;
                        Some(json!({"type": "image", "source": {"type": "base64", "media_type": i.mime_type, "data": data}}))
                    })
                    .collect();
                let content = if images.is_empty() {
                    json!(m.content)
                } else {
                    let mut blocks = vec![];
                    if !m.content.is_empty() {
                        blocks.push(json!({"type": "text", "text": m.content}));
                    }
                    blocks.extend(images);
                    Value::Array(blocks)
                };
                let mut block = json!({
                    "type": "tool_result",
                    "tool_use_id": m.tool_call_id.clone().unwrap_or_default(),
                    "content": content,
                });
                if m.is_error {
                    block["is_error"] = json!(true);
                }
                push("user", vec![block]);
            }
            _ => {}
        }
    }
    if let (Some(cache), Some(last)) = (&cache, system.last_mut()) {
        last["cache_control"] = cache.clone();
    }
    if let (Some(cache), Some((_, blocks))) = (&cache, turns.last_mut())
        && let Some(last) = blocks.last_mut()
    {
        last["cache_control"] = cache.clone();
    }
    let mut body = json!({
        "model": model_id,
        "max_tokens": request.max_output_tokens,
        "stream": true,
        "messages": turns
            .into_iter()
            .map(|(role, content)| json!({"role": role, "content": content}))
            .collect::<Vec<_>>(),
    });
    if !system.is_empty() {
        body["system"] = Value::Array(system);
    }
    if !request.tools.is_empty() {
        let count = request.tools.len();
        body["tools"] = Value::Array(
            request
                .tools
                .iter()
                .enumerate()
                .map(|(i, t)| {
                    let mut tool = json!({"name": t.name, "description": t.description, "input_schema": t.parameters});
                    if let (Some(cache), true) = (&cache, i + 1 == count) {
                        tool["cache_control"] = cache.clone();
                    }
                    tool
                })
                .collect(),
        );
        if request.answer_only {
            body["tool_choice"] = json!({"type": "none"});
        }
    }
    if let Some(effort) = effort(thinking_level) {
        body["thinking"] = json!({"type": "adaptive"});
        body["output_config"] = json!({"effort": effort});
    }
    body
}

/// One content block of an answer as it arrives.
#[derive(Default)]
struct Block {
    kind: String,
    text: String,
    signature: String,
    data: String,
    id: String,
    name: String,
    input: Option<Value>,
    json: String,
}

/// An error event in the stream: worth retrying when the provider is busy or broke.
pub struct StreamError {
    pub transient: bool,
    pub message: String,
}

/// A Messages answer assembled from its stream.
#[derive(Default)]
pub struct Reply {
    blocks: BTreeMap<u64, Block>,
    input: u64,
    cache_write: u64,
    cache_read: u64,
    output: u64,
    truncated: bool,
    pub finished: bool,
    pub error: Option<StreamError>,
}

fn count(v: &Value, key: &str) -> Option<u64> {
    v.get(key).and_then(Value::as_u64)
}

impl Reply {
    fn usage(&mut self, u: &Value) {
        if let Some(n) = count(u, "input_tokens") {
            self.input = self.input.max(n);
        }
        if let Some(n) = count(u, "cache_creation_input_tokens") {
            self.cache_write = self.cache_write.max(n);
        }
        if let Some(n) = count(u, "cache_read_input_tokens") {
            self.cache_read = self.cache_read.max(n);
        }
        if let Some(n) = count(u, "output_tokens") {
            self.output = self.output.max(n);
        }
    }

    /// One SSE line; new text and thinking are appended to `text` and `thinking`.
    pub fn line(
        &mut self,
        line: &str,
        text: &mut String,
        thinking: &mut String,
    ) -> Result<(), ExecutionError> {
        let Some(data) = line.strip_prefix("data:").map(str::trim) else {
            return Ok(());
        };
        if data.is_empty() {
            return Ok(());
        }
        let v: Value = serde_json::from_str(data).map_err(|_| ExecutionError::InvalidResponse)?;
        let index = v["index"].as_u64().unwrap_or(0);
        match v["type"].as_str().unwrap_or("") {
            "message_start" => self.usage(&v["message"]["usage"]),
            "content_block_start" => {
                if index >= 64 {
                    return Err(ExecutionError::InvalidResponse);
                }
                let b = &v["content_block"];
                let field = |k: &str| b[k].as_str().unwrap_or("").to_owned();
                self.blocks.insert(
                    index,
                    Block {
                        kind: field("type"),
                        text: field("text") + &field("thinking"),
                        signature: field("signature"),
                        data: field("data"),
                        id: field("id"),
                        name: field("name"),
                        input: b
                            .get("input")
                            .filter(|i| i.as_object().is_some_and(|o| !o.is_empty()))
                            .cloned(),
                        json: String::new(),
                    },
                );
            }
            "content_block_delta" => {
                let d = &v["delta"];
                let block = self.blocks.entry(index).or_default();
                match d["type"].as_str().unwrap_or("") {
                    "text_delta" => {
                        let t = d["text"].as_str().unwrap_or("");
                        block.text.push_str(t);
                        text.push_str(t);
                    }
                    "thinking_delta" => {
                        let t = d["thinking"].as_str().unwrap_or("");
                        block.text.push_str(t);
                        thinking.push_str(t);
                    }
                    "signature_delta" => block
                        .signature
                        .push_str(d["signature"].as_str().unwrap_or("")),
                    "input_json_delta" => block
                        .json
                        .push_str(d["partial_json"].as_str().unwrap_or("")),
                    _ => {}
                }
            }
            "message_delta" => {
                self.usage(&v["usage"]);
                if v["delta"]["stop_reason"] == "max_tokens" {
                    self.truncated = true;
                }
            }
            "message_stop" => self.finished = true,
            "error" => {
                let kind = v["error"]["type"].as_str().unwrap_or("");
                self.error = Some(StreamError {
                    transient: matches!(
                        kind,
                        "overloaded_error" | "api_error" | "rate_limit_error" | "timeout_error"
                    ),
                    message: format!("{kind}: {}", v["error"]["message"].as_str().unwrap_or("")),
                });
            }
            _ => {}
        }
        Ok(())
    }

    /// The reply: text blocks joined, tool_use blocks as tool calls, thinking blocks kept, and
    /// input tokens counting cache reads and writes, so a session's total matches the gateway's.
    pub fn finish(self) -> Result<ModelReply, ExecutionError> {
        if !self.finished {
            return Err(ExecutionError::InvalidResponse);
        }
        let mut message = Message::text("assistant", "");
        for (_, b) in self.blocks {
            match b.kind.as_str() {
                "text" => message.content.push_str(&b.text),
                "thinking" => message.thinking.push(ThinkingBlock::Thinking {
                    text: b.text,
                    signature: b.signature,
                }),
                "redacted_thinking" => message
                    .thinking
                    .push(ThinkingBlock::Redacted { redacted: b.data }),
                "tool_use" => {
                    let arguments = if !b.json.trim().is_empty() {
                        // Arguments that aren't JSON go to the tool as given, where validation reports them.
                        serde_json::from_str(&b.json).unwrap_or(Value::String(b.json))
                    } else {
                        b.input.unwrap_or_else(|| json!({}))
                    };
                    message.tool_calls.push(ToolCall {
                        id: b.id,
                        name: b.name,
                        arguments,
                    });
                }
                _ => {}
            }
        }
        if message.content.len() > 256 * 1024 {
            return Err(ExecutionError::InvalidResponse);
        }
        Ok(ModelReply {
            message,
            input_tokens: self.input + self.cache_write + self.cache_read,
            output_tokens: self.output,
            truncated: self.truncated,
        })
    }
}

/// A whole Messages answer, not streamed.
pub fn parse(v: &Value) -> Result<ModelReply, ExecutionError> {
    let mut reply = Reply::default();
    for (i, b) in v["content"].as_array().into_iter().flatten().enumerate() {
        let field = |k: &str| b[k].as_str().unwrap_or("").to_owned();
        reply.blocks.insert(
            i as u64,
            Block {
                kind: field("type"),
                text: field("text") + &field("thinking"),
                signature: field("signature"),
                data: field("data"),
                id: field("id"),
                name: field("name"),
                input: b.get("input").cloned(),
                json: String::new(),
            },
        );
    }
    reply.usage(&v["usage"]);
    reply.truncated = v["stop_reason"] == "max_tokens";
    reply.finished = true;
    reply.finish()
}
