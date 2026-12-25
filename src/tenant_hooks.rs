//! Tenant hooks (`docs/tenant-hooks.md`): before a tool call, before a message and on an answer, the
//! harness asks a tool on the tenant's own connector and follows its answer. The request, the answers and
//! what counts as a failure are the workspace's `contracts/agent/hooks.md`. A hook shapes a run
//! and never widens its rights: the platform's checks, the tool's schema, the grant and the
//! gateway's policy still apply to what it allows.
use crate::adapters;
use crate::agents::Agent;
use crate::server::Host;
use crate::tenant_config::TenantConfig;
use agent_ti_store::{UserScope, digest};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Marks a call to the tool gateway as a hook's, naming the hook.
pub const HEADER: &str = "X-T10-Hook";
/// The hooks at one point of a run take at most this long together.
const TOTAL: Duration = Duration::from_secs(10);
const DEFAULT_TIMEOUT_MS: u64 = 1500;
const MAX_ANSWER: usize = 64 * 1024;
const MAX_REASON: usize = 500;
/// Where a session's records of its hooks come from.
const SOURCE: &str = "tenant-hooks";

const NO_ANSWER: &str = "Your organization's check didn't answer, so this call didn't run. Tell the person what you couldn't do.";
/// The answer in the place of one whose check must answer and didn't.
const NO_CHECK: &str = "Your organization's check didn't answer, so this answer can't be shown. Try again in a moment.";
pub const UNKNOWN: &str = "Your organization's rules for this agent can't be read right now, so this call didn't run. Tell the person, and try again later.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Point {
    BeforeToolCall,
    BeforePrompt,
    OnFinalAnswer,
}

impl Point {
    pub fn name(self) -> &'static str {
        match self {
            Self::BeforeToolCall => "before_tool_call",
            Self::BeforePrompt => "before_prompt",
            Self::OnFinalAnswer => "on_final_answer",
        }
    }
    pub fn named(name: &str) -> Option<Self> {
        [
            Self::BeforeToolCall,
            Self::BeforePrompt,
            Self::OnFinalAnswer,
        ]
        .into_iter()
        .find(|p| p.name() == name)
    }
}

/// One hook a tenant bound to a tool on one of its connectors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub id: String,
    pub on: Point,
    /// The connector's ID, never its name, which another server could take later.
    pub connector: String,
    pub tool: String,
    /// The tools a `before_tool_call` binding covers, by owner.
    pub matches: Vec<String>,
    /// The top-level arguments it sends; empty sends all.
    pub arguments: Vec<String>,
    pub timeout: Duration,
    /// Whether a failure stops the call or message.
    pub blocks: bool,
    pub in_calls: bool,
    /// Whether the person waits for an `on_final_answer` hook to see anything.
    pub hold: bool,
}

impl Binding {
    /// Whether it checks a run's answers. In a call only one that holds can: spoken words can't be
    /// taken back.
    fn checks_answers(&self, in_call: bool) -> bool {
        self.on == Point::OnFinalAnswer && (!in_call || (self.hold && self.in_calls))
    }
}

/// A configuration's bindings. `Unknown` when the harness never read the configuration, or can't
/// read its bindings: then nobody can say which calls a tenant wants checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Bindings {
    Known(Vec<Binding>),
    Unknown,
}

impl Default for Bindings {
    fn default() -> Self {
        Self::Known(Vec::new())
    }
}

impl Bindings {
    pub fn from_content(content: &Value) -> Self {
        let list = match &content["hooks"] {
            Value::Null => return Self::default(),
            Value::Array(list) => list,
            _ => return Self::Unknown,
        };
        list.iter()
            .map(binding)
            .collect::<Option<Vec<_>>>()
            .map_or(Self::Unknown, Self::Known)
    }
    pub fn known(&self) -> &[Binding] {
        match self {
            Self::Known(list) => list,
            Self::Unknown => &[],
        }
    }
    /// Whether a run's answers are checked, and whether the person waits for that.
    pub fn on_answers(&self, in_call: bool) -> Option<bool> {
        let mut checks = self
            .known()
            .iter()
            .filter(|b| b.checks_answers(in_call))
            .peekable();
        checks.peek()?;
        Some(checks.any(|b| b.hold))
    }
    /// Whether a connector's tool is a hook's, which the model is never offered.
    pub fn binds(&self, connector: &str, tool: &str) -> bool {
        self.known()
            .iter()
            .any(|b| b.connector == connector && b.tool == tool)
    }
}

fn texts(value: &Value) -> Option<Vec<String>> {
    match value {
        Value::Null => Some(Vec::new()),
        Value::Array(list) => list.iter().map(|v| v.as_str().map(str::to_owned)).collect(),
        _ => None,
    }
}

fn binding(v: &Value) -> Option<Binding> {
    let text = |name: &str| {
        v[name]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
    };
    let on = Point::named(v["on"].as_str()?)?;
    let matches = texts(&v["match"])?;
    if on == Point::BeforeToolCall && matches.is_empty() {
        return None;
    }
    Some(Binding {
        id: text("id")?,
        on,
        connector: text("connector")?,
        tool: text("tool")?,
        matches,
        arguments: texts(&v["arguments"])?,
        timeout: Duration::from_millis(match &v["timeoutMs"] {
            Value::Null => DEFAULT_TIMEOUT_MS,
            ms => ms.as_u64()?.clamp(100, 5000),
        }),
        blocks: match (&v["onFailure"], on) {
            (Value::Null, Point::BeforeToolCall) => true,
            (Value::String(s), _) if s == "block" => true,
            (Value::String(s), _) if s == "allow" => false,
            _ => return None,
        },
        in_calls: match &v["inCalls"] {
            Value::Null => false,
            b => b.as_bool()?,
        },
        hold: match &v["hold"] {
            Value::Null => false,
            b => b.as_bool()?,
        },
    })
}

/// What a hook answered.
#[derive(Clone, Debug, PartialEq)]
pub enum Decision {
    Allow,
    Block(String),
    Change(Map<String, Value>),
    Rewrite(String),
    Reply(String),
    Reject(String),
    Revise(String),
}

impl Decision {
    fn name(&self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Block(_) => "block",
            Self::Change(_) => "change",
            Self::Rewrite(_) => "rewrite",
            Self::Reply(_) => "reply",
            Self::Reject(_) => "reject",
            Self::Revise(_) => "revise",
        }
    }
}

/// The answer in a tool's result, or why it counts as a failure.
pub fn decide(on: Point, result: &Value) -> Result<Decision, &'static str> {
    if result["isError"] == true {
        return Err("the tool reported an error");
    }
    if serde_json::to_vec(result).map_or(true, |v| v.len() > MAX_ANSWER) {
        return Err("the answer is too large");
    }
    let answer = match &result["structuredContent"] {
        Value::Null => match result["content"].as_array().map(Vec::as_slice) {
            Some([only]) if only["type"] == "text" => {
                serde_json::from_str(only["text"].as_str().unwrap_or_default())
                    .map_err(|_| "the answer isn't JSON")?
            }
            _ => return Err("there is no answer in the result"),
        },
        structured => structured.clone(),
    };
    let text = |name: &str| {
        answer[name]
            .as_str()
            .filter(|t| !t.trim().is_empty())
            .map(str::to_owned)
            .ok_or("the decision lacks its text")
    };
    let reason = || text("reason").map(|r| r.chars().take(MAX_REASON).collect::<String>());
    match (on, answer["decision"].as_str().unwrap_or_default()) {
        (_, "allow") => Ok(Decision::Allow),
        (Point::BeforeToolCall, "block") => Ok(Decision::Block(reason()?)),
        (Point::BeforeToolCall, "change") => answer["arguments"]
            .as_object()
            .cloned()
            .map(Decision::Change)
            .ok_or("the decision lacks its arguments"),
        (Point::BeforePrompt, "rewrite") => Ok(Decision::Rewrite(text("text")?)),
        (Point::BeforePrompt, "reply") => Ok(Decision::Reply(text("text")?)),
        (Point::BeforePrompt, "reject") => Ok(Decision::Reject(reason()?)),
        (Point::OnFinalAnswer, "revise") => Ok(Decision::Revise(reason()?)),
        (Point::OnFinalAnswer, "rewrite") => Ok(Decision::Rewrite(text("text")?)),
        (Point::OnFinalAnswer, "block") => Ok(Decision::Block(reason()?)),
        _ => Err("the decision isn't one this hook has"),
    }
}

/// The answer about an agent's answer: sending it back is one only while a revision is left.
pub fn decide_answer(result: &Value, revisions_left: usize) -> Result<Decision, &'static str> {
    match decide(Point::OnFinalAnswer, result)? {
        Decision::Revise(_) if revisions_left == 0 => Err("no revision is left"),
        decision => Ok(decision),
    }
}

/// The arguments a hook is shown: all, or the ones its binding names.
fn shown(named: &[String], arguments: &Value) -> Value {
    match arguments.as_object() {
        Some(all) if !named.is_empty() => Value::Object(
            all.iter()
                .filter(|(k, _)| named.contains(k))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        ),
        _ => arguments.clone(),
    }
}

/// The arguments after a change: a binding that names some replaces only those, so a hook can't
/// drop what it was never shown.
pub fn changed(
    named: &[String],
    arguments: &Value,
    new: Map<String, Value>,
) -> Result<Value, &'static str> {
    if named.is_empty() {
        return Ok(Value::Object(new));
    }
    if new.keys().any(|k| !named.contains(k)) {
        return Err("the answer changes an argument the binding doesn't name");
    }
    let mut out = arguments.as_object().cloned().unwrap_or_default();
    out.retain(|k, _| !named.contains(k));
    out.extend(new);
    Ok(Value::Object(out))
}

/// What the hooks of one tool call came to.
pub enum ToolVerdict {
    /// Run it, with these arguments when a hook changed them.
    Go(Option<Value>),
    /// Don't, and tell the model why.
    Stop(String),
}

/// An agent's answer as its hooks see it.
pub struct Answer<'a> {
    /// Names it among the run's answers.
    pub step: &'a str,
    pub text: &'a str,
    /// Whether the person has read it already.
    pub shown: bool,
    pub revisions_left: usize,
    pub in_call: bool,
}

/// What the hooks of one answer came to.
pub enum AnswerVerdict {
    Keep,
    /// Back to the model, and why.
    Revise(String),
    /// The answer, and the source its transcript entry names.
    Replace {
        text: String,
        source: String,
    },
    /// The same, in the harness's own words: a hook that must answer didn't.
    Unchecked {
        text: String,
        source: String,
    },
}

/// What the hooks of one message came to.
#[derive(Default)]
pub struct PromptVerdict {
    pub rewritten: Option<String>,
    /// The answer, and the source its transcript entry names.
    pub reply: Option<(String, String)>,
    pub refused: Option<Refused>,
    /// To keep in the session once the message is in it.
    pub records: Vec<Value>,
}

pub enum Refused {
    /// The hook's own reason.
    Rejected(String),
    /// A hook that must answer didn't.
    NoAnswer,
}

/// A message as its hooks see it.
pub struct Message<'a> {
    pub request_id: &'a str,
    pub text: &'a str,
    pub images: usize,
    pub files: usize,
    /// In a voice call, only bindings that say so run.
    pub in_call: bool,
}

/// One run's hooks.
pub struct Hooks<'a> {
    pub host: &'a Host,
    pub agent: &'a Agent,
    pub config: &'a TenantConfig,
    pub scope: &'a UserScope,
    pub session_id: &'a str,
    pub turn_id: &'a str,
    pub traceparent: Option<&'a str>,
    pub test: bool,
}

impl Hooks<'_> {
    /// Asks every binding that covers a tool call, in order, until one stops it.
    pub async fn tool_call(&self, step: &str, tool: &str, arguments: &Value) -> ToolVerdict {
        let mut current: Option<Value> = None;
        let started = Instant::now();
        for b in self.config.hooks.known() {
            if b.on != Point::BeforeToolCall
                || !b
                    .matches
                    .iter()
                    .any(|p| crate::catalog::glob_matches(p, tool))
            {
                continue;
            }
            let arguments = current.as_ref().unwrap_or(arguments);
            let asked = Instant::now();
            // The turn is in the question: a step's ID can come back in a later turn.
            let answer = self
                .ask(
                    b,
                    &format!("{}/{step}", self.turn_id),
                    json!({"tool": tool, "arguments": shown(&b.arguments, arguments)}),
                    started,
                )
                .await
                .and_then(|result| {
                    let decision = decide(b.on, &result)?;
                    let new = match &decision {
                        Decision::Change(new) => {
                            Some(changed(&b.arguments, arguments, new.clone())?)
                        }
                        _ => None,
                    };
                    Ok((decision, new))
                });
            if let Some(record) = self.outcome(b, answer.as_ref().map(|(d, _)| d), asked) {
                self.keep(record).await;
            }
            match answer {
                Ok((Decision::Block(reason), _)) => return ToolVerdict::Stop(reason),
                Ok((_, Some(new))) => current = Some(new),
                Ok(_) => {}
                Err(_) if b.blocks => return ToolVerdict::Stop(NO_ANSWER.into()),
                Err(_) => {}
            }
        }
        ToolVerdict::Go(current)
    }

    /// Asks every binding for a message, in order, until one answers or refuses it.
    pub async fn prompt(&self, message: Message<'_>) -> PromptVerdict {
        let mut out = PromptVerdict::default();
        let started = Instant::now();
        let longest = self.agent.config.limits.max_input_chars;
        for b in self.config.hooks.known() {
            if b.on != Point::BeforePrompt || (message.in_call && !b.in_calls) {
                continue;
            }
            let text = out.rewritten.as_deref().unwrap_or(message.text);
            let asked = Instant::now();
            let answer = self
                .ask(
                    b,
                    message.request_id,
                    json!({"text": text, "images": message.images, "files": message.files}),
                    started,
                )
                .await
                .and_then(|result| match decide(b.on, &result)? {
                    Decision::Rewrite(t) if t.chars().count() > longest => {
                        Err("the rewritten message is too long")
                    }
                    decision => Ok(decision),
                });
            let record = self.outcome(b, answer.as_ref(), asked);
            match answer {
                Ok(Decision::Reject(reason)) => {
                    out.refused = Some(Refused::Rejected(reason));
                    return out;
                }
                Err(_) if b.blocks => {
                    out.refused = Some(Refused::NoAnswer);
                    return out;
                }
                Ok(Decision::Rewrite(t)) => out.rewritten = Some(t),
                Ok(Decision::Reply(t)) => out.reply = Some((t, format!("hook:{}", b.id))),
                _ => {}
            }
            out.records.extend(record);
            if out.reply.is_some() {
                break;
            }
        }
        out
    }

    /// Asks every binding for an answer, in order, until one stops it. Each sees what the one
    /// before it wrote.
    pub async fn answer(&self, answer: Answer<'_>) -> AnswerVerdict {
        let mut written: Option<(String, String)> = None;
        let started = Instant::now();
        for b in self.config.hooks.known() {
            if !b.checks_answers(answer.in_call) {
                continue;
            }
            let source = format!("hook:{}", b.id);
            let text = written.as_ref().map_or(answer.text, |(t, _)| t);
            let asked = Instant::now();
            let decision = self
                .ask(
                    b,
                    &format!("{}/{}", self.turn_id, answer.step),
                    json!({"text": text, "shown": answer.shown, "revisions_left": answer.revisions_left}),
                    started,
                )
                .await
                .and_then(|result| decide_answer(&result, answer.revisions_left));
            if let Some(record) = self.outcome(b, decision.as_ref(), asked) {
                self.keep(record).await;
            }
            match decision {
                Ok(Decision::Revise(reason)) => return AnswerVerdict::Revise(reason),
                Ok(Decision::Block(text)) => return AnswerVerdict::Replace { text, source },
                Ok(Decision::Rewrite(text)) => written = Some((text, source)),
                Err(_) if b.blocks => {
                    let text = NO_CHECK.into();
                    return AnswerVerdict::Unchecked { text, source };
                }
                _ => {}
            }
        }
        match written {
            Some((text, source)) => AnswerVerdict::Replace { text, source },
            None => AnswerVerdict::Keep,
        }
    }

    /// Keeps a record in the session. The model never reads it.
    pub async fn keep(&self, record: Value) {
        let kept = self
            .agent
            .store
            .history_record(
                self.scope,
                self.session_id,
                SOURCE,
                "hook.decision",
                &record,
            )
            .await;
        if let Err(e) = kept {
            tracing::warn!(session_id = self.session_id, error = ?e, "hook.decision not recorded");
        }
    }

    /// Counts and logs one answer, and returns its record unless the hook just allowed.
    fn outcome(
        &self,
        b: &Binding,
        answer: Result<&Decision, &&'static str>,
        asked: Instant,
    ) -> Option<Value> {
        let (agent, hook) = (self.agent.name.as_str(), b.on.name());
        let decision = answer.map_or("failure", Decision::name);
        self.host.metrics.add(
            "agent_ti_hook_total",
            &[("agent", agent), ("hook", hook), ("outcome", decision)],
            1,
        );
        self.host.metrics.observe(
            "agent_ti_hook_seconds",
            &[("agent", agent), ("hook", hook)],
            asked.elapsed(),
        );
        if answer == Ok(&Decision::Allow) {
            return None;
        }
        let ms = asked.elapsed().as_millis() as u64;
        // A refused message is only here: the session keeps nothing of it. Never its text.
        tracing::info!(%agent, hook, binding = %b.id, tenant = %self.scope.tenant_id, session_id = self.session_id,
            decision, problem = answer.err(), ms, "hook.decision");
        let reason = match answer {
            Ok(Decision::Block(reason) | Decision::Reject(reason) | Decision::Revise(reason)) => {
                reason.as_str()
            }
            Err(problem) => problem,
            _ => "",
        };
        let mut record = json!({"hook": hook, "binding": b.id, "decision": decision, "reason": reason, "ms": ms});
        if answer.is_err() {
            record["on_failure"] = json!(if b.blocks { "block" } else { "allow" });
        }
        Some(record)
    }

    async fn ask(
        &self,
        b: &Binding,
        question: &str,
        about: Value,
        started: Instant,
    ) -> Result<Value, &'static str> {
        let limit = b.timeout.min(TOTAL.saturating_sub(started.elapsed()));
        if limit.is_zero() {
            return Err("the hooks before it used the time up");
        }
        let id = digest(&json!([self.session_id, b.id, question]));
        let mut arguments = json!({
            "version": 1, "hook": b.on.name(), "call_id": format!("hk_{}", &id[..32.min(id.len())]),
            "tenant": self.scope.tenant_id, "agent": self.agent.name, "principal": self.scope.user_id,
            "session": self.session_id, "turn": self.turn_id, "test": self.test,
        });
        if let (Some(all), Value::Object(about)) = (arguments.as_object_mut(), about) {
            all.extend(about);
        }
        let connectors = self
            .agent
            .tenant_connectors
            .as_ref()
            .ok_or("connectors aren't configured")?;
        let broker = self.agent.grants.as_ref().ok_or("no grants configured")?;
        // Longer than the limit below, so that one ends the call and says why.
        let server = connectors.server(&b.connector, &b.connector, limit.as_millis() as u64 + 1000);
        let mut headers = vec![
            ("X-Session-ID", self.session_id.to_owned()),
            ("X-Turn-ID", self.turn_id.to_owned()),
            (HEADER, b.on.name().to_owned()),
        ];
        if let Some(trace) = self.traceparent {
            headers.push(("traceparent", trace.to_owned()));
        }
        let call = async {
            let token = broker
                .token(&self.agent.store, self.session_id)
                .await
                .map_err(|_| "there is no grant for the call")?;
            adapters::CALL_HEADERS
                .scope(
                    headers,
                    adapters::mcp_result(
                        &self.host.client,
                        &server,
                        &b.tool,
                        arguments,
                        Some(&token),
                        None,
                    ),
                )
                .await
                .map_err(|e| {
                    tracing::warn!(session_id = self.session_id, binding = %b.id, error = %e, "hook call failed");
                    "the call failed"
                })
        };
        tokio::time::timeout(limit, call)
            .await
            .unwrap_or(Err("it took too long"))
    }
}

/// Whether an agent runs tenant hooks at all.
pub fn enabled(agent: &Agent) -> bool {
    agent.config.tenant_config.as_ref().is_some_and(|c| c.hooks)
}

/// The configuration to take hooks from, when the agent runs them.
pub fn config_of<'a>(
    agent: &Agent,
    config: &'a Option<Arc<TenantConfig>>,
) -> Option<&'a TenantConfig> {
    config.as_deref().filter(|_| enabled(agent))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The workspace's `contracts/agent/hooks.json`.
    #[test]
    fn the_contracts_cases() {
        let suite: Value =
            serde_json::from_str(include_str!("../tests/testdata/hooks.json")).unwrap();
        for case in suite["cases"].as_array().unwrap() {
            let on = Point::named(case["hook"].as_str().unwrap()).unwrap();
            let named = texts(&case["named"]).unwrap();
            let decision = match on {
                Point::OnFinalAnswer => decide_answer(
                    &case["result"],
                    case["revisions_left"].as_u64().unwrap_or(2) as usize,
                ),
                _ => decide(on, &case["result"]),
            };
            let outcome = decision.and_then(|d| {
                Ok(match d {
                    Decision::Change(new) => {
                        json!({"kind": "change", "arguments": changed(&named, &case["arguments"], new)?})
                    }
                    Decision::Allow => json!({"kind": "allow"}),
                    Decision::Block(ref t)
                    | Decision::Rewrite(ref t)
                    | Decision::Reply(ref t)
                    | Decision::Reject(ref t)
                    | Decision::Revise(ref t) => json!({"kind": d.name(), "text": t}),
                })
            });
            let outcome = outcome.unwrap_or_else(|_| json!({"kind": "failure"}));
            assert_eq!(outcome, case["outcome"], "{}", case["name"]);
        }
    }

    #[test]
    fn answers_over_the_limit_fail_and_reasons_are_cut() {
        let big =
            json!({"structuredContent": {"decision": "allow", "pad": "x".repeat(MAX_ANSWER)}});
        assert!(decide(Point::BeforePrompt, &big).is_err());
        let long = json!({"structuredContent": {"decision": "block", "reason": "é".repeat(900)}});
        let Ok(Decision::Block(reason)) = decide(Point::BeforeToolCall, &long) else {
            panic!("not a block");
        };
        assert_eq!(reason.chars().count(), MAX_REASON);
    }

    #[test]
    fn bindings_it_cant_read_are_unknown() {
        let good = json!({"id": "a", "on": "before_tool_call", "connector": "c", "tool": "t", "match": ["crm:*"]});
        let read = |hooks: Value| Bindings::from_content(&json!({"hooks": hooks}));
        assert_eq!(Bindings::from_content(&json!({})), Bindings::default());
        let known = read(json!([good]));
        assert!(known.known()[0].blocks, "a tool check stops on failure");
        assert_eq!(known.known()[0].timeout, Duration::from_millis(1500));
        assert!(known.binds("c", "t") && !known.binds("c", "u"));
        for (field, value) in [
            ("on", json!("before_model_request")),
            ("match", json!([])),
            ("connector", Value::Null),
            ("onFailure", json!("retry")),
            ("inCalls", json!("yes")),
        ] {
            let mut bad = good.clone();
            bad[field] = value;
            assert_eq!(read(json!([good, bad])), Bindings::Unknown, "{field}");
        }
        assert_eq!(read(json!({})), Bindings::Unknown);
        let prompt = json!({"id": "a", "on": "before_prompt", "connector": "c", "tool": "t"});
        assert_eq!(
            read(json!([prompt])),
            Bindings::Unknown,
            "no failure choice"
        );
        let answers = |change: Value| {
            let mut b = json!({"id": "a", "on": "on_final_answer", "connector": "c", "tool": "t", "onFailure": "allow"});
            for (k, v) in change.as_object().unwrap() {
                b[k] = v.clone();
            }
            read(json!([b]))
        };
        assert_eq!(answers(json!({"onFailure": null})), Bindings::Unknown);
        assert_eq!(answers(json!({"hold": "yes"})), Bindings::Unknown);
        for (change, chat, call) in [
            (json!({}), Some(false), None),
            (json!({"inCalls": true}), Some(false), None),
            (json!({"hold": true, "inCalls": false}), Some(true), None),
            (
                json!({"hold": true, "inCalls": true}),
                Some(true),
                Some(true),
            ),
        ] {
            let b = answers(change.clone());
            assert_eq!(
                (b.on_answers(false), b.on_answers(true)),
                (chat, call),
                "{change}"
            );
        }
        assert_eq!(known.on_answers(false), None);
    }
}
