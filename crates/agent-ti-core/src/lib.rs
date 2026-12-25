//! Provider-neutral bounded execution. No source config, HTTP, SQL or features.
use futures_util::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{future::Future, pin::Pin};

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
/// Larger tool results go back to the model as an error instead.
pub const MAX_TOOL_RESULT_BYTES: usize = 256 * 1024;
/// Added to the instructions for the last round, when tools are off.
pub const LAST_ROUND: &str = "This is the last step for this message, and tools are off. Reply now in text from what the tools returned, and say in one line what you couldn't finish.";
/// Added when the model answered with nothing at all, for one more try.
pub const EMPTY_REPLY: &str = "Your last reply was empty. Reply now in text, in the user's language: what you did, what came of it, and in one line what you couldn't finish.";
/// What the person reads when the model has nothing to say twice, so a turn never ends in silence.
pub const NOTHING_SAID: &str = "I stopped before finishing this and have no result to show. Ask me to continue, or to try it a different way.";
/// What the model is told of a tool call its output limit cut off.
pub fn cut_off(max_output_tokens: u32) -> String {
    format!(
        "Not run: your reply reached its limit of {max_output_tokens} tokens, so this call arrived incomplete. Don't send it again as it was. Split long content over several calls, each well under the limit, such as a file written a part at a time."
    )
}
/// Added to the instructions while the first tool is offered. A model is told, not forced:
/// the newest models refuse a forced `tool_choice`, and some refuse it in reasoning modes.
pub fn first_tool_line(name: &str) -> String {
    format!(
        "For each new message, call the {name} tool before you answer, and answer from what it returns rather than from memory."
    )
}

#[derive(Clone, Debug)]
pub struct ExecutionSpec {
    pub instructions: Vec<String>,
    pub model: String,
    pub max_output_tokens: u32,
    pub max_tool_rounds: u32,
    /// Independent tool calls of one round run at once, up to this many.
    pub max_parallel_tools: usize,
    /// Tools that hand work to someone else and leave nothing for the model to say: a round
    /// whose calls are all these, and all succeed, ends the turn. Any text the model wrote
    /// with the calls is the reply.
    pub end_turn_tools: Vec<String>,
    /// A tool the model is told to call before it answers, while it's offered: for work that
    /// has to start by looking something up. It's an instruction, not a forced call, so a
    /// model can still answer without it.
    pub first_tool: Option<String>,
    /// The model reads images, so pictures in tool results reach it; otherwise each becomes a
    /// note in the result's text.
    pub tool_images: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub arguments: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Message {
    pub role: String,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCall>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// A tool result that reports a failure, as MCP's `isError`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_error: bool,
    /// The plugin that wrote this message without the model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// An assistant reply's thinking blocks from Anthropic's Messages API, signed, kept so the
    /// same turn's later rounds can send them back unchanged as Claude requires with tool use.
    /// Never sent over Chat Completions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub thinking: Vec<ThinkingBlock>,
    /// A user message's images, in the order given. The bytes live beside the session; a model
    /// request carries them as `ImageData`, filled in when the request is built.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ImageRef>,
    /// A user message's files, in the order given: already in the conversation's workspace, at
    /// `path`. The model sees a note for each, and the text a part carried; a transcript lists
    /// them without their text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<FileRef>,
}
/// One file of a user message, as its prompt part named it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct FileRef {
    pub upload_id: String,
    pub name: String,
    pub path: String,
    pub mime_type: String,
    pub size: u64,
    /// The file's text, whole, or its beginning when `excerpt`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub excerpt: bool,
}
impl FileRef {
    /// What the model is told of the file: its name, size, type and where it is.
    pub fn note(&self) -> String {
        format!(
            "[uploaded: {}, {}, {} → {} in your workspace]",
            self.name,
            human_size(self.size),
            self.mime_type,
            self.path
        )
    }
    /// The note and, when the part carried it, the file's text, marked whole or as its start.
    pub fn for_model(&self) -> String {
        let note = self.note();
        match &self.text {
            Some(text) if self.excerpt => format!(
                "{note}\n<file path=\"{}\" complete=\"false\">\n{text}\n</file>\n(This is the beginning of the file; the rest is at {} in your workspace.)",
                self.path, self.path
            ),
            Some(text) => format!(
                "{note}\n<file path=\"{}\" complete=\"true\">\n{text}\n</file>",
                self.path
            ),
            None => note,
        }
    }
}
/// A size as people read it: `512 B`, `3.1 KB`, `2.3 MB`.
pub fn human_size(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    let b = bytes as f64;
    if b < KB {
        format!("{bytes} B")
    } else if b < KB * KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{:.1} MB", b / KB / KB)
    }
}
/// A user message's text as the model reads it: what the person typed, then each file's note and
/// text. `notes_only` leaves the files' text out, as the archive does.
pub fn with_files(content: &str, files: &[FileRef], notes_only: bool) -> String {
    if files.is_empty() {
        return content.to_owned();
    }
    let parts: Vec<String> = files
        .iter()
        .map(|f| if notes_only { f.note() } else { f.for_model() })
        .collect();
    let files = parts.join("\n\n");
    if content.is_empty() {
        files
    } else {
        format!("{content}\n\n{files}")
    }
}
/// One image of a user message: its ID in the session's store and its media type. `data`, the
/// base64 bytes, is filled in only for a model request and never stored with the message.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ImageRef {
    pub id: String,
    pub mime_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
}
/// One thinking block of a Messages reply: its text and signature, or a redacted block's data.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum ThinkingBlock {
    Thinking { text: String, signature: String },
    Redacted { redacted: String },
}
impl Message {
    pub fn text(role: &str, content: impl Into<String>) -> Self {
        Self {
            role: role.into(),
            content: content.into(),
            tool_calls: vec![],
            tool_call_id: None,
            is_error: false,
            source: None,
            thinking: vec![],
            images: vec![],
            files: vec![],
        }
    }
    pub fn tool(call_id: &str, outcome: ToolOutcome) -> Self {
        Self {
            tool_call_id: Some(call_id.into()),
            is_error: outcome.is_error,
            images: outcome.images,
            ..Self::text("tool", outcome.content)
        }
    }
    pub fn record(source: &str, content: impl Into<String>) -> Self {
        Self {
            role: "record".into(),
            content: content.into(),
            tool_calls: vec![],
            tool_call_id: None,
            is_error: false,
            source: Some(source.into()),
            thinking: vec![],
            images: vec![],
            files: vec![],
        }
    }
}
/// A tool's result. Failures of the call itself are results with `is_error`, which go back to
/// the model so it can correct itself; only infrastructure failures are `ExecutionError`s.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ToolOutcome {
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
    /// Pictures the tool answered, such as a screenshot, with their bytes and no ID yet: the
    /// store gives each one when it keeps the result.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ImageRef>,
}
impl ToolOutcome {
    pub fn ok(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: false,
            images: vec![],
        }
    }
    pub fn error(content: impl Into<String>) -> Self {
        Self {
            content: content.into(),
            is_error: true,
            images: vec![],
        }
    }
}

/// The tool results, newest first, whose pictures reach the model, apart from the user messages'
/// window: a browsing run never pushes a person's picture out of view.
pub const TOOL_IMAGE_WINDOW: usize = 3;

/// The note an image leaves in its message's text once it doesn't reach the model.
pub fn omitted_image(mime_type: &str) -> String {
    format!("[image omitted: {mime_type}]")
}

/// The messages as a model request sees them, as to tool results' pictures: the newest
/// `TOOL_IMAGE_WINDOW` results that carry pictures with their bytes keep them, when the model
/// reads images; every other picture of a tool result becomes a note in its text. User messages
/// are left as they are.
pub fn tool_image_view(messages: &[Message], reads_images: bool) -> Vec<Message> {
    let mut out = messages.to_vec();
    let mut kept = 0;
    for m in out.iter_mut().rev() {
        if m.role != "tool" || m.images.is_empty() {
            continue;
        }
        let keep =
            reads_images && kept < TOOL_IMAGE_WINDOW && m.images.iter().any(|i| i.data.is_some());
        if keep {
            kept += 1;
        }
        let mut notes = vec![];
        m.images.retain(|i| {
            if keep && i.data.is_some() {
                true
            } else {
                notes.push(omitted_image(&i.mime_type));
                false
            }
        });
        if !notes.is_empty() {
            let notes = notes.join(" ");
            m.content = if m.content.is_empty() {
                notes
            } else {
                format!("{}\n{notes}", m.content)
            };
        }
    }
    out
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ToolDescriptor {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelRequest {
    pub model: String,
    pub messages: Vec<Message>,
    pub tools: Vec<ToolDescriptor>,
    pub max_output_tokens: u32,
    /// The model must answer in text. The tools stay listed, since the transcript holds their
    /// calls, but none may be called.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub answer_only: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelReply {
    pub message: Message,
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// The model stopped at `max_output_tokens`, so the end of the reply is missing: its last tool
    /// call, if it has one, is incomplete even when what arrived parses.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub truncated: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecutionError {
    ContextLimit,
    /// The provider refused the request as longer than the model's context window.
    ContextOverflow,
    InvalidToolRound,
    ToolRoundLimit,
    Unavailable,
    /// The model service refused this deployment's credentials: a provider rejected the
    /// gateway's key, or the gateway rejected the runtime's. Retrying won't help.
    KeyRejected,
    /// The deployment's model quota is used up; retrying won't help until it resets.
    QuotaExceeded,
    /// The model couldn't read an image the person sent.
    ImageRefused,
    UnknownOutcome,
    MissingArtifact,
    Denied,
    InvalidResponse,
}
pub trait ModelPort: Send + Sync {
    fn generate<'a>(
        &'a self,
        request: ModelRequest,
    ) -> BoxFuture<'a, Result<ModelReply, ExecutionError>>;
}
pub trait ToolPort: Send + Sync {
    fn invoke<'a>(&'a self, call: ToolCall) -> BoxFuture<'a, Result<ToolOutcome, ExecutionError>>;
}
/// What the hooks made of a turn's answer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum FinalAnswer {
    Keep,
    /// Back to the model with this, and it answers again. The turn keeps neither the answer nor this.
    Continue {
        correction: String,
    },
    /// This is the answer, and who wrote it.
    Replace {
        text: String,
        source: String,
    },
}
pub trait ExecutionHooks: Send + Sync {
    /// `last` when the model can't go on, so `Continue` would fail the run.
    fn on_final_answer<'a>(
        &'a self,
        _answer: &'a Message,
        _last: bool,
    ) -> BoxFuture<'a, Result<FinalAnswer, ExecutionError>> {
        Box::pin(async { Ok(FinalAnswer::Keep) })
    }
    /// Whether the person sees nothing before `on_final_answer` has passed it: then text beside
    /// tool calls is dropped, unless it turns out to be the turn's answer.
    fn holds(&self) -> bool {
        false
    }
    fn post_tools(&self) -> BoxFuture<'_, Result<Vec<Message>, ExecutionError>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn current_tools(&self) -> BoxFuture<'_, Result<Option<Vec<ToolDescriptor>>, ExecutionError>> {
        Box::pin(async { Ok(None) })
    }
}
pub struct DefaultHooks;
impl ExecutionHooks for DefaultHooks {}

#[derive(Debug)]
pub struct TurnResult {
    pub messages: Vec<Message>,
    pub input_tokens: u64,
    pub output_tokens: u64,
}
/// Conservative byte budget until a provider supplies an exact tokenizer. A
/// transcript group starts at a user message; eviction removes complete groups.
pub fn context(
    instructions: &[String],
    history: &[Message],
    budget: usize,
) -> Result<Vec<Message>, ExecutionError> {
    let mut result = vec![Message::text("system", instructions.join("\n\n"))];
    let mandatory = serde_json::to_vec(&result)
        .map_err(|_| ExecutionError::ContextLimit)?
        .len();
    if mandatory > budget {
        return Err(ExecutionError::ContextLimit);
    }
    // Filter out "record" role: records are for UIs/audits/plugins, model never sees them.
    let filtered: Vec<&Message> = history.iter().filter(|m| m.role != "record").collect();
    if filtered.is_empty() {
        return Ok(result);
    }
    // Identify turn group starts. A normal turn starts at a user message.
    // If there is an initial greeting assistant message before any user message, start 0 includes it.
    let starts: Vec<usize> = if filtered.first().map(|m| m.role.as_str()) == Some("assistant")
        && filtered
            .first()
            .map(|m| m.tool_calls.is_empty())
            .unwrap_or(false)
        && filtered.iter().skip(1).any(|m| m.role == "user")
    {
        let mut s = vec![0];
        s.extend(
            filtered
                .iter()
                .enumerate()
                .filter_map(|(i, m)| (i > 0 && m.role == "user").then_some(i)),
        );
        s
    } else {
        filtered
            .iter()
            .enumerate()
            .filter_map(|(i, m)| (m.role == "user").then_some(i))
            .collect()
    };
    if starts.is_empty() {
        return Err(ExecutionError::InvalidToolRound);
    }
    for start in starts {
        let slice = &filtered[start..];
        validate_rounds(slice)?;
        let serialized = serde_json::to_vec(slice).map_err(|_| ExecutionError::ContextLimit)?;
        if mandatory + serialized.len() <= budget {
            result.extend(slice.iter().copied().cloned());
            return Ok(result);
        }
    }
    Err(ExecutionError::ContextLimit)
}
fn validate_rounds(messages: &[&Message]) -> Result<(), ExecutionError> {
    let mut pending = std::collections::BTreeSet::new();
    for m in messages {
        match m.role.as_str() {
            "tool" => {
                if !m.tool_calls.is_empty()
                    || !m.tool_call_id.as_ref().is_some_and(|id| pending.remove(id))
                {
                    return Err(ExecutionError::InvalidToolRound);
                }
            }
            "assistant" | "user" => {
                if !pending.is_empty()
                    || m.tool_call_id.is_some()
                    || (m.role == "user" && !m.tool_calls.is_empty())
                {
                    return Err(ExecutionError::InvalidToolRound);
                }
                for call in &m.tool_calls {
                    if call.id.is_empty() || !pending.insert(call.id.clone()) {
                        return Err(ExecutionError::InvalidToolRound);
                    }
                }
            }
            _ => return Err(ExecutionError::InvalidToolRound),
        }
    }
    if pending.is_empty() {
        Ok(())
    } else {
        Err(ExecutionError::InvalidToolRound)
    }
}
pub async fn execute(
    spec: &ExecutionSpec,
    history: Vec<Message>,
    tools: Vec<ToolDescriptor>,
    model: &dyn ModelPort,
    dispatcher: &dyn ToolPort,
    context_budget: usize,
) -> Result<TurnResult, ExecutionError> {
    execute_with_hooks(
        spec,
        history,
        tools,
        model,
        dispatcher,
        &DefaultHooks,
        context_budget,
    )
    .await
}

pub async fn execute_with_hooks(
    spec: &ExecutionSpec,
    history: Vec<Message>,
    tools: Vec<ToolDescriptor>,
    model: &dyn ModelPort,
    dispatcher: &dyn ToolPort,
    hooks: &dyn ExecutionHooks,
    context_budget: usize,
) -> Result<TurnResult, ExecutionError> {
    let mut transcript = history;
    let first = transcript.len();
    // What the model reads and the turn doesn't keep: answers sent back, and why.
    let mut dropped = std::collections::BTreeSet::new();
    let kept = |transcript: &[Message], dropped: &std::collections::BTreeSet<usize>| {
        let turn = transcript.iter().enumerate().skip(first);
        turn.filter(|(i, _)| !dropped.contains(i))
            .map(|(_, m)| m.clone())
            .collect::<Vec<_>>()
    };
    let mut input_tokens = 0;
    let mut output_tokens = 0;
    let mut tools = tools;
    let mut round = 0;
    let mut nudged = false;
    loop {
        if round > 0
            && let Some(updated) = hooks.current_tools().await?
        {
            tools = updated;
        }
        let names: std::collections::BTreeSet<_> = tools.iter().map(|t| t.name.clone()).collect();
        if names.len() != tools.len() {
            return Err(ExecutionError::Denied);
        }
        let schema_bytes = serde_json::to_vec(&tools)
            .map_err(|_| ExecutionError::ContextLimit)?
            .len();
        let budget = context_budget
            .checked_sub(schema_bytes + spec.max_output_tokens as usize)
            .ok_or(ExecutionError::ContextLimit)?;
        // The last round can't run tools, so the model answers from what it has instead of the
        // turn failing with nothing to show.
        let last = round == spec.max_tool_rounds;
        let mut instructions = spec.instructions.clone();
        // The same line on every round that can call tools, so the instructions stay a stable
        // prefix a provider can cache.
        if let Some(name) = spec
            .first_tool
            .as_ref()
            .filter(|name| !last && names.contains(*name))
        {
            instructions.push(first_tool_line(name));
        }
        if last && !tools.is_empty() {
            instructions.push(LAST_ROUND.into());
        }
        if nudged {
            instructions.push(EMPTY_REPLY.into());
        }
        let reply = model
            .generate(ModelRequest {
                model: spec.model.clone(),
                messages: context(
                    &instructions,
                    &tool_image_view(&transcript, spec.tool_images),
                    budget,
                )?,
                tools: tools.clone(),
                max_output_tokens: spec.max_output_tokens,
                answer_only: last && !tools.is_empty(),
            })
            .await?;
        if reply.message.role != "assistant"
            || reply.message.tool_call_id.is_some()
            || reply.message.content.len() > 256 * 1024
            || reply.message.tool_calls.len() > 32
        {
            return Err(ExecutionError::InvalidResponse);
        }
        input_tokens += reply.input_tokens;
        output_tokens += reply.output_tokens;
        let calls = reply.message.tool_calls.clone();
        let call_names: Vec<String> = calls.iter().map(|c| c.name.clone()).collect();
        let said = reply.message.content.clone();
        let truncated = reply.truncated;
        let mut message = reply.message;
        if calls.is_empty() && said.trim().is_empty() {
            // Nothing to show the person: ask once more, on the same round, then say so.
            if !nudged {
                nudged = true;
                continue;
            }
            message = Message::text("assistant", NOTHING_SAID);
        }
        if !calls.is_empty() && hooks.holds() {
            message.content.clear();
        }
        transcript.push(message);
        let spoke = transcript.len() - 1;
        if calls.is_empty() {
            match hooks.on_final_answer(&transcript[spoke], last).await? {
                FinalAnswer::Keep => {}
                FinalAnswer::Continue { correction } => {
                    if last {
                        return Err(ExecutionError::ToolRoundLimit);
                    }
                    transcript.push(Message::text("user", correction));
                    dropped.extend([spoke, spoke + 1]);
                    round += 1;
                    continue;
                }
                FinalAnswer::Replace { text, source } => {
                    transcript[spoke] = Message {
                        source: Some(source),
                        ..Message::text("assistant", text)
                    };
                }
            }
            return Ok(TurnResult {
                messages: kept(&transcript, &dropped),
                input_tokens,
                output_tokens,
            });
        }
        if last {
            return Err(ExecutionError::ToolRoundLimit);
        }
        let mut ids = std::collections::BTreeSet::new();
        if calls
            .iter()
            .any(|call| call.id.is_empty() || !ids.insert(&call.id))
        {
            return Err(ExecutionError::InvalidResponse);
        }
        // Results keep the calls' order whatever order they finish in. The dispatcher answers an
        // unknown name or invalid arguments with an error result, as for any failed call.
        let incomplete = truncated
            .then(|| calls.last().map(|c| c.id.clone()))
            .flatten();
        let incomplete = &incomplete;
        let results: Vec<_> = stream::iter(calls)
            .map(|call| async move {
                let id = call.id.clone();
                if incomplete.as_ref() == Some(&id) {
                    return Ok((id, ToolOutcome::error(cut_off(spec.max_output_tokens))));
                }
                let outcome = dispatcher.invoke(call).await?;
                if outcome.content.len() > MAX_TOOL_RESULT_BYTES {
                    return Ok((
                        id,
                        ToolOutcome::error(
                            "The tool's result is larger than 256 KiB and was dropped.",
                        ),
                    ));
                }
                Ok((id, outcome))
            })
            .buffered(spec.max_parallel_tools.max(1))
            .collect()
            .await;
        let mut handed_over = !spec.end_turn_tools.is_empty()
            && call_names
                .iter()
                .all(|name| spec.end_turn_tools.contains(name));
        for result in results {
            let (id, outcome) = result?;
            handed_over &= !outcome.is_error;
            transcript.push(Message::tool(&id, outcome));
        }
        let steered = hooks.post_tools().await?;
        if handed_over && steered.is_empty() {
            if !said.is_empty() {
                let mut answer = Message::text("assistant", said);
                match hooks.on_final_answer(&answer, false).await? {
                    FinalAnswer::Keep => {}
                    FinalAnswer::Continue { correction } => {
                        // It was said beside the calls too.
                        transcript[spoke].content.clear();
                        transcript.push(answer);
                        transcript.push(Message::text("user", correction));
                        dropped.extend([transcript.len() - 2, transcript.len() - 1]);
                        nudged = false;
                        round += 1;
                        continue;
                    }
                    FinalAnswer::Replace { text, source } => {
                        transcript[spoke].content.clear();
                        answer = Message {
                            source: Some(source),
                            ..Message::text("assistant", text)
                        };
                    }
                }
                transcript.push(answer);
            }
            return Ok(TurnResult {
                messages: kept(&transcript, &dropped),
                input_tokens,
                output_tokens,
            });
        }
        for msg in steered {
            transcript.push(msg);
        }
        nudged = false;
        round += 1;
    }
}

#[cfg(test)]
mod thinking_tests {
    use super::*;

    // A journal written before thinking was kept still loads, and a reply's thinking round-trips.
    #[test]
    fn thinking_blocks_are_optional_and_round_trip() {
        let old: Message =
            serde_json::from_str(r#"{"role":"assistant","content":"hi","tool_calls":[{"id":"c","name":"t","arguments":{}}]}"#)
                .unwrap();
        assert!(old.thinking.is_empty());
        assert!(!serde_json::to_string(&old).unwrap().contains("thinking"));

        let reply = Message {
            thinking: vec![
                ThinkingBlock::Thinking {
                    text: "look".into(),
                    signature: "sig".into(),
                },
                ThinkingBlock::Redacted {
                    redacted: "opaque".into(),
                },
            ],
            ..Message::text("assistant", "")
        };
        let stored = serde_json::to_string(&reply).unwrap();
        assert_eq!(serde_json::from_str::<Message>(&stored).unwrap(), reply);
    }
}

#[cfg(test)]
mod tool_image_tests {
    use super::*;

    fn shot(n: u8) -> Message {
        Message {
            images: vec![ImageRef {
                id: String::new(),
                mime_type: "image/png".into(),
                data: Some(format!("shot{n}")),
            }],
            ..Message::tool(&format!("c{n}"), ToolOutcome::ok(format!("screenshot {n}")))
        }
    }

    // The newest three results with pictures keep them; an older one, and every one for a model
    // that reads no images, has a note instead. A user's picture is the other window's.
    #[test]
    fn the_newest_three_tool_pictures_reach_the_model() {
        let user = Message {
            images: vec![ImageRef {
                id: "u".into(),
                mime_type: "image/jpeg".into(),
                data: Some("photo".into()),
            }],
            ..Message::text("user", "look")
        };
        let messages = vec![user, shot(1), shot(2), shot(3), shot(4)];
        let view = tool_image_view(&messages, true);
        assert_eq!(view[0].images.len(), 1);
        assert!(view[1].images.is_empty());
        assert_eq!(view[1].content, "screenshot 1\n[image omitted: image/png]");
        assert!(view[2..].iter().all(|m| m.images.len() == 1));
        assert_eq!(
            messages[1].images.len(),
            1,
            "the transcript itself keeps them"
        );

        let text_only = tool_image_view(&messages, false);
        assert!(
            text_only[1..]
                .iter()
                .all(|m| m.images.is_empty() && m.content.ends_with("[image omitted: image/png]"))
        );
        assert_eq!(text_only[0].images.len(), 1);
    }
}
