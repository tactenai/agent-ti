//! agent-pi's `agent.json`, read unmodified (agent-pi's `config.ts` is the reference).
use crate::{ConfigError, Raw, Reader, Result, Snapshot, host::cluster_url, substitute};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Debug)]
pub struct AgentConfig {
    pub agent: String,
    pub bundle: Option<String>,
    pub models: BTreeMap<String, ModelConfig>,
    pub profiles: BTreeMap<String, ProfileConfig>,
    pub subagents: Vec<SubagentConfig>,
    pub default_profile: String,
    pub instructions: Vec<Section>,
    pub plugins: Vec<PluginRef>,
    pub skills: Vec<SkillConfig>,
    pub tenant_skills: Option<TenantSkillsConfig>,
    pub tenant_connectors: Option<TenantConnectorsConfig>,
    pub tenant_config: Option<TenantConfigSettings>,
    /// The session archive this agent ships its sessions to (the workspace's
    /// `contracts/sessions/`); `None` ships nothing and lists no `archive` capability.
    pub archive: Option<ArchiveConfig>,
    pub mcp_servers: Vec<McpServerConfig>,
    pub grants: Option<GrantsConfig>,
    pub limits: AgentLimits,
    pub durable: Durable,
    /// What the agent says first on a call (`docs/greeting.md`); `None` says nothing.
    pub greeting: Option<crate::GreetingConfig>,
    /// Context variables backed by the agent's tools, by name.
    pub variables: BTreeMap<String, crate::VariableConfig>,
    /// The memory block each turn reads from t10-memory (`docs/memory.md`); `None` reads none.
    pub memory: Option<MemoryConfig>,
    /// The MCP server holding a conversation's workspace, where a client puts the files a person
    /// attaches (`docs/api.md`, "Files"); `None` takes no files.
    pub uploads: Option<UploadsConfig>,
    /// Fields accepted for agent-pi compatibility whose feature isn't ported, for startup warnings.
    pub unported: Vec<String>,
    /// Host settings present in the file; the host file's values apply.
    pub host_fields: Vec<String>,
}

/// Where uploaded files are: the workspace on one of the agent's MCP servers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadsConfig {
    pub server: String,
}

/// Where a turn's memory block comes from: `memory_context` on one of the agent's grant MCP
/// servers, waited for at most `timeout_ms`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryConfig {
    pub server: String,
    pub timeout_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantSkillsConfig {
    pub url: String,
}

/// A tenant's customization of this agent: its instructions, tools, skills and model, read from
/// t10-agent-control. `keep_tools` are tools a tenant can't turn off, named `owner:tool`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantConfigSettings {
    pub url: String,
    pub keep_tools: Vec<String>,
    /// The agent runs a tenant's own checks (`docs/tenant-hooks.md`).
    pub hooks: bool,
}

/// Where and how this agent ships its sessions to t10-sessions, and reads its lifecycle feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveConfig {
    pub url: String,
    /// auth-server, for this runtime's own `client_credentials` token.
    pub auth_url: String,
    pub client_id: String,
    pub client_secret: String,
    /// How often the lifecycle feed is read.
    pub feed_seconds: u64,
    /// The longest wait between attempts to ship.
    pub retry_max_seconds: u64,
    /// Records waiting to ship past which `/readyz` answers 503; sessions keep running.
    pub backlog_limit: u64,
    /// MCP servers marked `resultsVisible`, whose tool results a record may carry.
    pub results_visible: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantConnectorsConfig {
    pub gateway_url: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkillSource {
    pub kind: String,
    pub version: u64,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SkillConfig {
    pub name: String,
    pub description: String,
    pub tools: Vec<String>,
    pub keywords: Vec<String>,
    pub body: String,
    pub files: BTreeMap<String, String>,
    #[serde(default)]
    pub source: Option<SkillSource>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TenantSkillRecord {
    pub name: String,
    pub kind: String,
    pub version: u64,
    pub digest: String,
    pub content: TenantSkillContent,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct TenantSkillContent {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub tools: Option<Vec<String>>,
    #[serde(default)]
    pub keywords: Option<Vec<String>>,
    #[serde(default)]
    pub files: Option<BTreeMap<String, String>>,
}
/// The API a gateway entry is called with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Api {
    /// `POST {baseUrl}/chat/completions`.
    #[default]
    ChatCompletions,
    /// `POST {baseUrl}/messages`, Anthropic's Messages API, as ai-gateway serves it.
    AnthropicMessages,
}
#[derive(Clone, Debug)]
pub struct ModelConfig {
    pub api: Api,
    pub model_id: String,
    pub base_url: String,
    pub api_key_env: Option<String>,
    pub reasoning: bool,
    pub context_window: Option<u64>,
    pub max_output_tokens: Option<u64>,
    /// The model reads images: its entry's `input` lists `image`, as pi's model config does.
    pub images: bool,
    /// Identity field (`agent`, `sessionId`, `turnId`, `userId`, `userName`, `tenantId`) to header name.
    pub identity_headers: BTreeMap<String, String>,
}
#[derive(Clone, Debug)]
pub struct ProfileConfig {
    pub model: String,
    pub thinking_level: String,
    pub instructions: Option<String>,
    pub always_on_tools: Vec<String>,
    /// Tools this profile is never offered, as `[server:]glob` patterns, whatever else enables them.
    pub exclude_tools: Vec<String>,
    /// Offered tool names whose calls end the turn when a round is only these (see agent-ti-core).
    pub end_turn_tools: Vec<String>,
    /// An offered tool name the first model call of a turn must call.
    pub first_tool: Option<String>,
    pub max_active_tools: u64,
    pub preload_max_tools: u64,
    pub preload_min_score: f64,
    pub speech: bool,
    pub thinking_events: bool,
    /// Offer `consult_expert`, backed by this model.
    pub expert: Option<ExpertConfig>,
    /// `wake`: a background task's report starts a run. `note`: it waits for the next user input.
    pub task_reports: String,
    /// Acknowledgements while a run starts (`docs/progress.md`); `None` is off.
    pub progress: Option<Progress>,
}
/// How a profile acknowledges a request: the agent's `progress` block (or agent-pi's
/// `progressModel`) with the profile's own `progress` over it.
#[derive(Clone, Debug, PartialEq)]
pub struct Progress {
    /// A name in `models`: the agent's choice, else the profile's model. Thinking is always off.
    pub model: String,
    /// An acknowledgement later than this is dropped.
    pub timeout_ms: u64,
    /// Quiet time before a `waiting` event; 0 sends none.
    pub waiting_after_ms: u64,
    /// Acknowledge a message steered into a running turn.
    pub steer: bool,
}
/// A `progress` block as read, before the profile's model fills in a missing `model`.
#[derive(Clone, Debug)]
struct ProgressDraft {
    enabled: bool,
    model: Option<String>,
    timeout_ms: u64,
    waiting_after_ms: u64,
    steer: bool,
}
#[derive(Clone, Debug)]
pub struct ExpertConfig {
    pub model: String,
    pub thinking_level: String,
}
/// A sub-agent the config declares, offered as the tool `agent_<name>` (agent-pi's delegation).
#[derive(Clone, Debug)]
pub struct SubagentConfig {
    pub name: String,
    pub description: String,
    pub model: String,
    pub thinking_level: String,
    pub instructions: Option<String>,
    /// The exact starting tool set: catalog patterns, plus `load_skill` and `search_tools` by name.
    pub tools: Vec<String>,
    /// One run's deadline: the call's in the foreground, each run's in the background.
    pub timeout_ms: u64,
    /// Return at once, and report when the child's turn ends (agent-pi's `async-tasks.md`).
    pub background: bool,
    /// With `background`: how long an idle child waits for a reply, from the first user input after it stopped.
    pub idle_ttl_ms: u64,
    /// With `background`: how long the task may live.
    pub max_lifetime_ms: u64,
}
#[derive(Clone, Debug)]
pub struct Section {
    pub name: String,
    pub content: String,
    pub tag: bool,
    /// Where a tenant's instructions go. It has no text of its own.
    pub slot: bool,
    /// `namedFile`'s text, used in place of `content` when the run's tenant configuration names
    /// the agent (a teammate's identity), with `{{agent.name}}` and `{{agent.description}}`.
    pub named: Option<String>,
}
#[derive(Clone, Debug)]
pub struct PluginRef {
    pub name: String,
    pub options: Value,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantsConfig {
    pub url: String,
    pub client_id: String,
    pub client_secret: String,
    pub actions: Vec<String>,
    pub audiences: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpAuth {
    /// Operator credentials in `headers`, or none.
    Static,
    Bearer {
        token: String,
        tenants: Vec<String>,
    },
    Grant {
        token_header: Option<String>,
    },
}
#[derive(Clone, Debug)]
pub struct McpServerConfig {
    pub name: String,
    pub url: String,
    pub headers: BTreeMap<String, String>,
    pub auth: McpAuth,
    pub prefix: String,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    pub call_timeout_ms: u64,
    pub max_description_chars: usize,
    pub agent_context: bool,
}
#[derive(Clone, Debug)]
pub struct AgentLimits {
    pub max_sessions_per_user: u64,
    pub max_concurrent_runs_per_user: usize,
    pub max_input_chars: usize,
    pub max_tool_rounds: u32,
    /// Children running at once for a session, `consult_expert` included.
    pub max_subagents_per_session: usize,
    /// Background tasks alive at once per session.
    pub max_tasks_per_session: usize,
    /// Background children's runs at once per user, apart from `maxConcurrentRunsPerUser`.
    pub max_background_runs_per_user: usize,
    /// Runs tasks may start since a user last spoke; past it, reports become notes.
    pub max_unattended_runs: u64,
    pub max_unattended_tokens: u64,
}
#[derive(Clone, Debug)]
pub struct Durable {
    pub stream_timeout_ms: u64,
    pub cache_retention: Option<String>,
    pub restart_limit: u32,
    pub compaction: Compaction,
    pub retry: Retry,
}
/// pi-durable's retry policy for a model request that failed in a way worth trying again, with
/// its defaults: 3 retries, 2 s doubling each time, never more than 60 s apart.
#[derive(Clone, Debug)]
pub struct Retry {
    pub max_retries: u32,
    pub base_delay_ms: u64,
    pub max_delay_ms: u64,
}
/// pi-durable's compaction policy, with its defaults. `background_tokens` isn't an `agent.json`
/// field in agent-pi either.
#[derive(Clone, Debug)]
pub struct Compaction {
    pub enabled: bool,
    /// Above `contextWindow - reserve_tokens`, the next request waits for a compaction.
    pub reserve_tokens: u64,
    /// Roughly how much recent context stays verbatim.
    pub keep_recent_tokens: u64,
    /// This far below the blocking threshold, a compaction starts in the background.
    pub background_tokens: u64,
}

const TOP: &[&str] = &[
    "agent",
    "bundle",
    "port",
    "host",
    "instanceId",
    "storage",
    "auth",
    "grants",
    "models",
    "profiles",
    "progress",
    "progressModel",
    "defaultProfile",
    "subagents",
    "instructions",
    "plugins",
    "skillsDir",
    "tenantSkills",
    "tenantConnectors",
    "tenantConfig",
    "archive",
    "mcpServers",
    "limits",
    "greeting",
    "variables",
    "memory",
    "uploads",
    "mcpEndpoint",
    "http",
    "durable",
    "logLevel",
];
const HOST_FIELDS: &[&str] = &[
    "port",
    "host",
    "instanceId",
    "logLevel",
    "storage",
    "auth",
    "http",
];
const AUTH: &[&str] = &[
    "kind",
    "tokens",
    "algorithms",
    "jwksUrl",
    "hmacSecret",
    "publicKeyFiles",
    "issuer",
    "audience",
    "requiredScopes",
    "userClaim",
    "tenantClaim",
    "nameClaim",
    "clockToleranceSec",
    "requireExp",
    "maxTokenAgeSec",
];
const MODEL: &[&str] = &[
    "provider",
    "providerId",
    "modelId",
    "baseUrl",
    "apiKeyEnv",
    "api",
    "reasoning",
    "contextWindow",
    "maxOutputTokens",
    "identityHeaders",
    "input",
];
const PROFILE: &[&str] = &[
    "model",
    "thinkingLevel",
    "instructionsFile",
    "alwaysOnTools",
    "excludeTools",
    "endTurnTools",
    "firstTool",
    "maxActiveTools",
    "preload",
    "speech",
    "thinkingEvents",
    "taskReports",
    "expert",
    "progress",
];
const PROGRESS: &[&str] = &["enabled", "model", "timeoutMs", "waitingAfterMs", "steer"];
const MCP: &[&str] = &[
    "name",
    "transport",
    "url",
    "headers",
    "auth",
    "prefix",
    "include",
    "exclude",
    "callTimeoutMs",
    "maxDescriptionChars",
    "tokenHeader",
    "agentContext",
    "resultsVisible",
    "token",
    "tokenFile",
    "tenants",
    "command",
    "args",
    "env",
    "cwd",
];
const LIMITS: &[&str] = &[
    "maxSessionsPerUser",
    "maxConcurrentRunsPerUser",
    "maxConcurrentRuns",
    "maxInputChars",
    "maxBodyBytes",
    "maxSubagentsPerSession",
    "maxBackgroundRunsPerUser",
    "maxTasksPerSession",
    "maxUnattendedRuns",
    "maxUnattendedTokens",
    "maxToolRounds",
];
const THINKING: &[&str] = &["off", "minimal", "low", "medium", "high", "xhigh", "max"];
const IDENTITY: &[&str] = &[
    "agent",
    "sessionId",
    "turnId",
    "userId",
    "userName",
    "tenantId",
    "runToken",
];
/// agent-pi's `GATEWAY_IDENTITY_HEADERS`.
const GATEWAY: &[(&str, &str)] = &[
    ("agent", "X-Agent"),
    ("sessionId", "X-Session-ID"),
    ("turnId", "X-Turn-ID"),
    ("userId", "X-User-Id"),
    ("userName", "X-User-Name"),
    ("tenantId", "X-Tenant-ID"),
    ("runToken", "X-Run-Token"),
];

fn agent_name(s: &str) -> bool {
    s.bytes().next().is_some_and(|c| c.is_ascii_lowercase())
        && s.len() <= 64
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_-".contains(&c))
}
fn section_name(s: &str) -> bool {
    agent_name(s) && !["instructions", "skills", "profile"].contains(&s)
}

/// A tool named by its owner, `owner:tool`, as t10-agent-control and the tool gateway name it.
fn owned_tool(s: &str) -> bool {
    let Some((owner, tool)) = s.split_once(':') else {
        return false;
    };
    agent_name(owner)
        && !tool.is_empty()
        && tool
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

/// A `progress` setting over `base`: `true` or `false` switches it, an object changes the fields it
/// names.
fn progress_draft(
    r: &Reader,
    value: Option<&Value>,
    at: &str,
    base: &ProgressDraft,
    model_name: &dyn Fn(Option<&Value>, &str) -> Result<String>,
) -> Result<ProgressDraft> {
    let o = match value {
        None => return Ok(base.clone()),
        Some(Value::Bool(_) | Value::String(_)) => {
            return Ok(ProgressDraft {
                enabled: r.boolean(value, at, base.enabled)?,
                ..base.clone()
            });
        }
        Some(v) => r.object(v, at, PROGRESS)?,
    };
    let timeout_ms = r.count(
        o.get("timeoutMs"),
        &format!("{at}.timeoutMs"),
        base.timeout_ms,
    )?;
    if !(1_000..=15_000).contains(&timeout_ms) {
        return r.fail(&format!("{at}.timeoutMs"), "must be 1000 to 15000");
    }
    let waiting_after_ms = r.count(
        o.get("waitingAfterMs"),
        &format!("{at}.waitingAfterMs"),
        base.waiting_after_ms,
    )?;
    if waiting_after_ms != 0 && !(1_000..=600_000).contains(&waiting_after_ms) {
        return r.fail(
            &format!("{at}.waitingAfterMs"),
            "must be 0, or 1000 to 600000",
        );
    }
    Ok(ProgressDraft {
        enabled: r.boolean(o.get("enabled"), &format!("{at}.enabled"), base.enabled)?,
        model: match o.get("model") {
            Some(Value::String(s)) if s.is_empty() => base.model.clone(),
            Some(m) => Some(model_name(Some(m), &format!("{at}.model"))?),
            None => base.model.clone(),
        },
        timeout_ms,
        waiting_after_ms,
        steer: r.boolean(o.get("steer"), &format!("{at}.steer"), base.steer)?,
    })
}

/// Reads the agent file of `snapshot`, and the files it names, through the snapshot.
pub fn load_agent(
    snapshot: &Snapshot,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<AgentConfig> {
    let source = snapshot.root().to_owned();
    let raw: Value = serde_json::from_str(&snapshot.read_root()?)
        .map_err(|e| ConfigError(format!("{source}: {e}")))?;
    let raw = substitute(raw, env, &source)?;
    let r = Reader { source: &source };
    let top = r.object(&raw, "config", TOP)?;
    let text = |relative: &str, at: &str| -> Result<String> {
        snapshot
            .read_text(relative)
            .map_err(|e| ConfigError(format!("{source}: {at} cannot be read: {e}")))
    };
    let mut unported = Vec::new();
    let mut note = |field: &str, feature: &str| unported.push(format!("{field} ({feature})"));

    let agent = r.string(top.get("agent"), "agent")?;
    if !agent_name(&agent) {
        return r.fail("agent", "must match ^[a-z][a-z0-9_-]*$");
    }
    // Host settings, checked for shape only: the host file's values apply.
    let host_fields: Vec<String> = HOST_FIELDS
        .iter()
        .filter(|f| top.contains_key(**f))
        .map(|f| f.to_string())
        .collect();
    r.optional_object(top.get("storage"), "storage", &["kind", "path"])?;
    r.optional_object(top.get("auth"), "auth", AUTH)?;
    r.optional_object(
        top.get("http"),
        "http",
        &["path", "allowedOrigins", "keepAliveMs"],
    )?;

    let grants_obj = r.optional_object(
        top.get("grants"),
        "grants",
        &["url", "clientId", "clientSecret", "actions", "audiences"],
    )?;
    let grants_url = r.optional_string(grants_obj.get("url"), "grants.url")?;
    let grants_config = if let Some(url) = grants_url.filter(|u| !u.is_empty()) {
        Some(GrantsConfig {
            url,
            client_id: r.string(grants_obj.get("clientId"), "grants.clientId")?,
            client_secret: r.string(grants_obj.get("clientSecret"), "grants.clientSecret")?,
            actions: r.strings(grants_obj.get("actions"), "grants.actions")?,
            audiences: r.strings(grants_obj.get("audiences"), "grants.audiences")?,
        })
    } else {
        None
    };
    let grants_on = grants_config.is_some();
    if grants_on
        && top
            .get("auth")
            .and_then(|a| a.get("kind"))
            .and_then(Value::as_str)
            .is_some_and(|k| k != "jwt")
    {
        return r.fail("grants", "needs auth.kind jwt");
    }

    let mut models = BTreeMap::new();
    for (name, value) in r.map(top.get("models"), "models")? {
        models.insert(name.clone(), model(&r, value, &format!("models.{name}"))?);
    }
    if models.is_empty() {
        return r.fail("models", "must name at least one model");
    }
    let model_name = |value: Option<&Value>, at: &str| -> Result<String> {
        let name = r.string(value, at)?;
        if !models.contains_key(&name) {
            return r.fail(at, &format!("names unknown model {name:?}"));
        }
        Ok(name)
    };

    // agent-pi's `progressModel` is shorthand for a `progress` block naming that model.
    let shorthand = r.optional_string(top.get("progressModel"), "progressModel")?;
    if let Some(name) = &shorthand {
        model_name(Some(&Value::String(name.clone())), "progressModel")?;
    }
    let base_progress = progress_draft(
        &r,
        top.get("progress"),
        "progress",
        &ProgressDraft {
            enabled: shorthand.is_some(),
            model: shorthand,
            timeout_ms: 5_000,
            waiting_after_ms: 15_000,
            steer: true,
        },
        &model_name,
    )?;
    let mut profiles = BTreeMap::new();
    for (name, value) in r.map(top.get("profiles"), "profiles")? {
        let at = format!("profiles.{name}");
        let p = r.object(value, &at, PROFILE)?;
        let preload = r.optional_object(
            p.get("preload"),
            &format!("{at}.preload"),
            &["maxTools", "minScore"],
        )?;
        let expert = match p.get("expert") {
            Some(expert) => {
                let e = r.object(expert, &format!("{at}.expert"), &["model", "thinkingLevel"])?;
                Some(ExpertConfig {
                    model: model_name(e.get("model"), &format!("{at}.expert.model"))?,
                    thinking_level: r.one_of(
                        e.get("thinkingLevel"),
                        &format!("{at}.expert.thinkingLevel"),
                        THINKING,
                        Some("high"),
                    )?,
                })
            }
            None => None,
        };
        let task_reports = r.one_of(
            p.get("taskReports"),
            &format!("{at}.taskReports"),
            &["wake", "note"],
            Some("wake"),
        )?;
        let instructions = match r
            .optional_string(p.get("instructionsFile"), &format!("{at}.instructionsFile"))?
        {
            Some(file) => Some(text(&file, &format!("{at}.instructionsFile"))?),
            None => None,
        };
        let model = model_name(p.get("model"), &format!("{at}.model"))?;
        let progress = progress_draft(
            &r,
            p.get("progress"),
            &format!("{at}.progress"),
            &base_progress,
            &model_name,
        )?;
        let profile = ProfileConfig {
            progress: progress.enabled.then(|| Progress {
                model: progress.model.unwrap_or_else(|| model.clone()),
                timeout_ms: progress.timeout_ms,
                waiting_after_ms: progress.waiting_after_ms,
                steer: progress.steer,
            }),
            model,
            thinking_level: r.one_of(
                p.get("thinkingLevel"),
                &format!("{at}.thinkingLevel"),
                THINKING,
                Some("off"),
            )?,
            instructions,
            always_on_tools: r.strings(p.get("alwaysOnTools"), &format!("{at}.alwaysOnTools"))?,
            exclude_tools: r.strings(p.get("excludeTools"), &format!("{at}.excludeTools"))?,
            end_turn_tools: r.strings(p.get("endTurnTools"), &format!("{at}.endTurnTools"))?,
            first_tool: r.optional_string(p.get("firstTool"), &format!("{at}.firstTool"))?,
            max_active_tools: r.count(
                p.get("maxActiveTools"),
                &format!("{at}.maxActiveTools"),
                32,
            )?,
            preload_max_tools: r.count(
                preload.get("maxTools"),
                &format!("{at}.preload.maxTools"),
                0,
            )?,
            preload_min_score: r.number(
                preload.get("minScore"),
                &format!("{at}.preload.minScore"),
                4.0,
            )?,
            speech: r.boolean(p.get("speech"), &format!("{at}.speech"), false)?,
            thinking_events: r.boolean(
                p.get("thinkingEvents"),
                &format!("{at}.thinkingEvents"),
                false,
            )?,
            expert,
            task_reports,
        };
        profiles.insert(name.clone(), profile);
    }
    let default_profile = r
        .optional_string(top.get("defaultProfile"), "defaultProfile")?
        .or_else(|| profiles.keys().next().cloned())
        .unwrap_or_default();
    if !profiles.contains_key(&default_profile) {
        return r.fail("defaultProfile", "must name a configured profile");
    }
    let mut subagents = Vec::new();
    for (name, value) in r.map(top.get("subagents"), "subagents")? {
        let at = format!("subagents.{name}");
        if !agent_name(name) {
            return r.fail(&at, "names must match ^[a-z][a-z0-9_-]*$");
        }
        let a = r.object(
            value,
            &at,
            &[
                "description",
                "model",
                "thinkingLevel",
                "instructionsFile",
                "tools",
                "timeoutMs",
                "background",
                "idleTtlMs",
                "maxLifetimeMs",
            ],
        )?;
        let instructions = match r
            .optional_string(a.get("instructionsFile"), &format!("{at}.instructionsFile"))?
        {
            Some(file) => Some(text(&file, &format!("{at}.instructionsFile"))?),
            None => None,
        };
        subagents.push(SubagentConfig {
            name: name.clone(),
            description: r.string(a.get("description"), &format!("{at}.description"))?,
            model: model_name(a.get("model"), &format!("{at}.model"))?,
            thinking_level: r.one_of(
                a.get("thinkingLevel"),
                &format!("{at}.thinkingLevel"),
                THINKING,
                Some("off"),
            )?,
            instructions,
            tools: r.strings(a.get("tools"), &format!("{at}.tools"))?,
            timeout_ms: r
                .count(a.get("timeoutMs"), &format!("{at}.timeoutMs"), 300_000)?
                .max(1),
            background: r.boolean(a.get("background"), &format!("{at}.background"), false)?,
            idle_ttl_ms: r.count(a.get("idleTtlMs"), &format!("{at}.idleTtlMs"), 600_000)?,
            max_lifetime_ms: r.count(
                a.get("maxLifetimeMs"),
                &format!("{at}.maxLifetimeMs"),
                3_600_000,
            )?,
        });
    }
    if top.contains_key("mcpEndpoint") {
        note("mcpEndpoint", "the agent's own MCP endpoint");
    }

    let mut instructions = Vec::new();
    for (index, value) in top
        .get("instructions")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let at = format!("instructions[{index}]");
        let entry = r.object(value, &at, &["name", "file", "namedFile", "tag", "slot"])?;
        let name = r.string(entry.get("name"), &format!("{at}.name"))?;
        if !section_name(&name) {
            return r.fail(
                &format!("{at}.name"),
                "must match ^[a-z][a-z0-9_-]*$ and not be instructions, skills or profile",
            );
        }
        if r.boolean(entry.get("slot"), &format!("{at}.slot"), false)? {
            if entry.contains_key("file") || entry.contains_key("namedFile") {
                return r.fail(
                    &format!("{at}.file"),
                    "a slot has no file: the tenant's text goes there",
                );
            }
            if instructions.iter().any(|s: &Section| s.slot) {
                return r.fail(
                    &format!("{at}.slot"),
                    "only one instruction can be the slot",
                );
            }
            instructions.push(Section {
                name,
                content: String::new(),
                tag: false,
                slot: true,
                named: None,
            });
            continue;
        }
        let file = r.string(entry.get("file"), &format!("{at}.file"))?;
        let named = match entry.get("namedFile") {
            None => None,
            Some(v) => {
                let named_file = r.string(Some(v), &format!("{at}.namedFile"))?;
                Some(text(&named_file, &format!("{at}.namedFile"))?)
            }
        };
        instructions.push(Section {
            name,
            content: text(&file, &format!("{at}.file"))?,
            tag: r.boolean(entry.get("tag"), &format!("{at}.tag"), true)?,
            slot: false,
            named,
        });
    }

    let mut plugins = Vec::new();
    for (index, value) in top
        .get("plugins")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let at = format!("plugins[{index}]");
        let entry = r.object(value, &at, &["use", "options"])?;
        let options = r
            .map(entry.get("options"), &format!("{at}.options"))?
            .clone();
        plugins.push(PluginRef {
            name: r.string(entry.get("use"), &format!("{at}.use"))?,
            options: Value::Object(options),
        });
    }

    let mut skills = Vec::new();
    if let Some(dir) = r.optional_string(top.get("skillsDir"), "skillsDir")? {
        let list = snapshot.list(&dir)?;
        let mut skill_dirs = std::collections::BTreeSet::new();
        for item in &list {
            if let Some((subdir, rest)) = item.split_once('/')
                && rest == "SKILL.md"
            {
                skill_dirs.insert(subdir.to_string());
            }
        }
        for item in &list {
            if !item.contains('/') && item.ends_with(".md") {
                let file_path = format!("{dir}/{item}");
                let content = snapshot.read_text(&file_path)?;
                let skill = parse_skill(&file_path, &content)?;
                skills.push(skill);
            }
        }
        for subdir in &skill_dirs {
            let skill_file = format!("{dir}/{subdir}/SKILL.md");
            let content = snapshot.read_text(&skill_file)?;
            let mut skill = parse_skill(&skill_file, &content)?;
            let prefix = format!("{subdir}/");
            for item in &list {
                if let Some(sub_path) = item.strip_prefix(&prefix)
                    && sub_path != "SKILL.md"
                    // A skill workflow was removed; an old one is ignored, not read as a file.
                    && sub_path != "flow.json"
                {
                    let file_name = sub_path.split('/').next_back().unwrap_or(sub_path);
                    if !file_name.starts_with('.') {
                        let file_path = format!("{dir}/{item}");
                        let file_content = snapshot.read_text(&file_path)?;
                        skill.files.insert(sub_path.to_string(), file_content);
                    }
                }
            }
            skills.push(skill);
        }
        skills.sort_by(|a, b| a.name.cmp(&b.name));
        for i in 1..skills.len() {
            if skills[i].name == skills[i - 1].name {
                return r.fail(
                    "skillsDir",
                    &format!("{dir}: two skills named {}", skills[i].name),
                );
            }
        }
    }
    let tenant_skills = r.optional_object(top.get("tenantSkills"), "tenantSkills", &["url"])?;
    let tenant_skills_url = r.optional_string(tenant_skills.get("url"), "tenantSkills.url")?;
    let tenant_skills_cfg = if let Some(url) = tenant_skills_url {
        if !url.is_empty() {
            if !grants_on {
                return r.fail(
                    "tenantSkills",
                    "needs a grants section, for the runtime's service account",
                );
            }
            cluster_url(&url, &source, "tenantSkills.url")?;
            Some(TenantSkillsConfig { url })
        } else {
            None
        }
    } else {
        None
    };
    let tenant_connectors = r.optional_object(
        top.get("tenantConnectors"),
        "tenantConnectors",
        &["gatewayUrl"],
    )?;
    let gateway_url = r.optional_string(
        tenant_connectors.get("gatewayUrl"),
        "tenantConnectors.gatewayUrl",
    )?;
    let tenant_connectors_cfg = if let Some(gw) = gateway_url {
        if !gw.is_empty() {
            if tenant_skills_cfg.is_none() {
                return r.fail(
                    "tenantConnectors",
                    "needs tenantSkills.url, where connectors are published",
                );
            }
            cluster_url(&gw, &source, "tenantConnectors.gatewayUrl")?;
            Some(TenantConnectorsConfig { gateway_url: gw })
        } else {
            None
        }
    } else {
        None
    };

    let tenant_config = r.optional_object(
        top.get("tenantConfig"),
        "tenantConfig",
        &["url", "keepTools", "hooks"],
    )?;
    let tenant_config_url = r.optional_string(tenant_config.get("url"), "tenantConfig.url")?;
    let tenant_config_cfg = match tenant_config_url {
        Some(url) if !url.is_empty() => {
            if !grants_on {
                return r.fail(
                    "tenantConfig",
                    "needs a grants section, for the runtime's service account",
                );
            }
            cluster_url(&url, &source, "tenantConfig.url")?;
            let keep_tools = r.strings(tenant_config.get("keepTools"), "tenantConfig.keepTools")?;
            for (i, tool) in keep_tools.iter().enumerate() {
                if !owned_tool(tool) {
                    return r.fail(
                        &format!("tenantConfig.keepTools[{i}]"),
                        "names a tool by its owner, as owner:tool",
                    );
                }
            }
            let hooks = match tenant_config.get("hooks") {
                None | Some(Value::Null) => false,
                Some(Value::Bool(on)) => *on,
                Some(Value::String(s)) if s == "true" => true,
                Some(Value::String(s)) if s == "false" || s.is_empty() => false,
                Some(_) => return r.fail("tenantConfig.hooks", "must be true or false"),
            };
            // An empty gatewayUrl is a deployment with no tool gateway, which the same agent.json
            // must start in: the agent then doesn't claim `tenant_hooks`.
            if hooks && matches!(top.get("tenantConnectors"), None | Some(Value::Null)) {
                return r.fail(
                    "tenantConfig.hooks",
                    "needs tenantConnectors, which hooks are called through",
                );
            }
            Some(TenantConfigSettings {
                url,
                keep_tools,
                hooks,
            })
        }
        _ => None,
    };

    let mut mcp_servers = Vec::new();
    let mut results_visible = Vec::new();
    // Servers an empty url turned off, which a setting may still name.
    let mut servers_off: Vec<String> = Vec::new();
    for (index, value) in top
        .get("mcpServers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
    {
        let at = format!("mcpServers[{index}]");
        let s = r.object(value, &at, MCP)?;
        // An empty url turns a server off, so one config file serves both modes from the environment.
        if s.get("url").is_some_and(|u| u == "") {
            if let Some(name) = s.get("name").and_then(Value::as_str) {
                servers_off.push(name.to_owned());
            }
            continue;
        }
        let name = r.string(s.get("name"), &format!("{at}.name"))?;
        if r.boolean(
            s.get("resultsVisible"),
            &format!("{at}.resultsVisible"),
            false,
        )? {
            results_visible.push(name.clone());
        }
        if r.one_of(
            s.get("transport"),
            &format!("{at}.transport"),
            &["http", "stdio"],
            None,
        )? == "stdio"
        {
            note(&format!("{at} ({name})"), "stdio MCP servers");
            continue;
        }
        let auth = r.one_of(
            s.get("auth"),
            &format!("{at}.auth"),
            &["static", "grant", "bearer"],
            Some("static"),
        )?;
        if auth == "grant" && !grants_on {
            return r.fail(
                &format!("{at} ({name})"),
                "has auth: \"grant\", which needs a grants section",
            );
        }
        if auth != "bearer" && s.contains_key("tenants") {
            return r.fail(&format!("{at}.tenants"), "is only for auth \"bearer\"");
        }
        let auth = if auth == "bearer" {
            let token = match (
                r.optional_string(s.get("token"), &format!("{at}.token"))?,
                r.optional_string(s.get("tokenFile"), &format!("{at}.tokenFile"))?,
            ) {
                (Some(token), None) => token.trim().to_owned(),
                (None, Some(file)) => text(&file, &format!("{at}.tokenFile"))?.trim().to_owned(),
                _ => {
                    return r.fail(
                        &at,
                        "auth \"bearer\" needs exactly one of token and tokenFile",
                    );
                }
            };
            McpAuth::Bearer {
                token,
                tenants: r.strings(s.get("tenants"), &format!("{at}.tenants"))?,
            }
        } else if auth == "grant" {
            McpAuth::Grant {
                token_header: r
                    .optional_string(s.get("tokenHeader"), &format!("{at}.tokenHeader"))?,
            }
        } else {
            McpAuth::Static
        };
        let agent_context =
            r.boolean(s.get("agentContext"), &format!("{at}.agentContext"), false)?;
        let url = r.string(s.get("url"), &format!("{at}.url"))?;
        cluster_url(&url, &source, &format!("{at}.url"))?;
        let headers = r
            .map(s.get("headers"), &format!("{at}.headers"))?
            .iter()
            .map(|(k, v)| {
                v.as_str()
                    .map(|v| (k.clone(), v.to_owned()))
                    .ok_or(())
                    .or_else(|_| r.fail(&format!("{at}.headers.{k}"), "must be a string"))
            })
            .collect::<Result<_>>()?;
        mcp_servers.push(McpServerConfig {
            prefix: s
                .get("prefix")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| format!("{name}_")),
            name,
            url,
            headers,
            auth,
            include: r.strings(s.get("include"), &format!("{at}.include"))?,
            exclude: r.strings(s.get("exclude"), &format!("{at}.exclude"))?,
            call_timeout_ms: r.count(
                s.get("callTimeoutMs"),
                &format!("{at}.callTimeoutMs"),
                30_000,
            )?,
            max_description_chars: r.count(
                s.get("maxDescriptionChars"),
                &format!("{at}.maxDescriptionChars"),
                1024,
            )? as usize,
            agent_context,
        });
    }

    let archive = r.optional_object(
        top.get("archive"),
        "archive",
        &[
            "url",
            "authUrl",
            "clientId",
            "clientSecret",
            "feedSeconds",
            "retryMaxSeconds",
            "backlogLimit",
        ],
    )?;
    // An empty url turns the archive off, so one config file serves both modes from the environment.
    let archive_cfg = match r.optional_string(archive.get("url"), "archive.url")? {
        Some(url) if !url.is_empty() => {
            cluster_url(&url, &source, "archive.url")?;
            let auth_url = r.string(archive.get("authUrl"), "archive.authUrl")?;
            cluster_url(&auth_url, &source, "archive.authUrl")?;
            Some(ArchiveConfig {
                url: url.trim_end_matches('/').to_owned(),
                auth_url: auth_url.trim_end_matches('/').to_owned(),
                client_id: r.string(archive.get("clientId"), "archive.clientId")?,
                client_secret: r.string(archive.get("clientSecret"), "archive.clientSecret")?,
                feed_seconds: r
                    .count(archive.get("feedSeconds"), "archive.feedSeconds", 5)?
                    .max(1),
                retry_max_seconds: r
                    .count(
                        archive.get("retryMaxSeconds"),
                        "archive.retryMaxSeconds",
                        30,
                    )?
                    .max(1),
                backlog_limit: r
                    .count(archive.get("backlogLimit"), "archive.backlogLimit", 10_000)?
                    .max(1),
                results_visible: results_visible.clone(),
            })
        }
        _ => None,
    };

    let l = r.optional_object(top.get("limits"), "limits", LIMITS)?;
    for field in ["maxConcurrentRuns", "maxBodyBytes"] {
        if l.contains_key(field) {
            r.number(l.get(field), &format!("limits.{field}"), 0.0)?;
        }
    }
    let limits = AgentLimits {
        max_sessions_per_user: r.count(
            l.get("maxSessionsPerUser"),
            "limits.maxSessionsPerUser",
            20,
        )?,
        max_concurrent_runs_per_user: r.count(
            l.get("maxConcurrentRunsPerUser"),
            "limits.maxConcurrentRunsPerUser",
            3,
        )? as usize,
        max_input_chars: r.count(l.get("maxInputChars"), "limits.maxInputChars", 32_000)? as usize,
        max_tool_rounds: r.count(l.get("maxToolRounds"), "limits.maxToolRounds", 12)? as u32,
        max_subagents_per_session: r.count(
            l.get("maxSubagentsPerSession"),
            "limits.maxSubagentsPerSession",
            3,
        )? as usize,
        max_tasks_per_session: r.count(
            l.get("maxTasksPerSession"),
            "limits.maxTasksPerSession",
            5,
        )? as usize,
        max_background_runs_per_user: r.count(
            l.get("maxBackgroundRunsPerUser"),
            "limits.maxBackgroundRunsPerUser",
            3,
        )? as usize,
        max_unattended_runs: r.count(l.get("maxUnattendedRuns"), "limits.maxUnattendedRuns", 10)?,
        max_unattended_tokens: r.count(
            l.get("maxUnattendedTokens"),
            "limits.maxUnattendedTokens",
            1_000_000,
        )?,
    };
    if limits.max_tool_rounds == 0 || limits.max_tool_rounds > 128 {
        return r.fail("limits.maxToolRounds", "must be between 1 and 128");
    }
    let mut host_fields = host_fields;
    host_fields.extend(
        ["maxConcurrentRuns", "maxBodyBytes"]
            .iter()
            .filter(|f| l.contains_key(**f))
            .map(|f| format!("limits.{f}")),
    );

    let d = r.optional_object(
        top.get("durable"),
        "durable",
        &["stream", "compaction", "retry", "restartLimit"],
    )?;
    let stream = r.optional_object(
        d.get("stream"),
        "durable.stream",
        &["timeoutMs", "cacheRetention"],
    )?;
    let compaction = r.optional_object(
        d.get("compaction"),
        "durable.compaction",
        &["enabled", "reserveTokens", "keepRecentTokens"],
    )?;
    let compaction = Compaction {
        enabled: r.boolean(
            compaction.get("enabled"),
            "durable.compaction.enabled",
            true,
        )?,
        reserve_tokens: r.count(
            compaction.get("reserveTokens"),
            "durable.compaction.reserveTokens",
            16_384,
        )?,
        keep_recent_tokens: r.count(
            compaction.get("keepRecentTokens"),
            "durable.compaction.keepRecentTokens",
            20_000,
        )?,
        background_tokens: 32_768,
    };
    let retry = r.optional_object(
        d.get("retry"),
        "durable.retry",
        &["maxRetries", "baseDelayMs"],
    )?;
    let retry = Retry {
        max_retries: r
            .count(retry.get("maxRetries"), "durable.retry.maxRetries", 3)?
            .min(10) as u32,
        base_delay_ms: r
            .count(retry.get("baseDelayMs"), "durable.retry.baseDelayMs", 2_000)?
            .min(60_000),
        max_delay_ms: 60_000,
    };
    let cache_retention = match stream.get("cacheRetention") {
        None => None,
        value => Some(r.one_of(
            value,
            "durable.stream.cacheRetention",
            &["none", "short", "long"],
            None,
        )?),
    };
    let durable = Durable {
        stream_timeout_ms: r
            .count(stream.get("timeoutMs"), "durable.stream.timeoutMs", 120_000)?
            .max(1),
        cache_retention,
        restart_limit: r
            .count(d.get("restartLimit"), "durable.restartLimit", 5)?
            .max(1) as u32,
        compaction,
        retry,
    };
    let memory_section =
        r.optional_object(top.get("memory"), "memory", &["server", "timeoutMs"])?;
    let memory = match r.optional_string(memory_section.get("server"), "memory.server")? {
        // Its server is turned off here, as in a deployment with no tool gateway: no memory.
        Some(server) if servers_off.contains(&server) => None,
        Some(server) if !server.is_empty() => {
            match mcp_servers
                .iter()
                .find(|m: &&McpServerConfig| m.name == server)
            {
                Some(m) if matches!(m.auth, McpAuth::Grant { .. }) => {}
                Some(_) => return r.fail("memory.server", "names a server with auth \"grant\""),
                None => return r.fail("memory.server", "names one of mcpServers"),
            }
            let timeout_ms = r.count(memory_section.get("timeoutMs"), "memory.timeoutMs", 400)?;
            if !(50..=5000).contains(&timeout_ms) {
                return r.fail("memory.timeoutMs", "is 50 to 5000");
            }
            Some(MemoryConfig { server, timeout_ms })
        }
        _ => None,
    };
    let uploads_section = r.optional_object(top.get("uploads"), "uploads", &["server"])?;
    let uploads = match r.optional_string(uploads_section.get("server"), "uploads.server")? {
        // Its server is turned off here: no workspace, so no files.
        Some(server) if servers_off.contains(&server) => None,
        Some(server) if !server.is_empty() => {
            if !mcp_servers.iter().any(|m| m.name == server) {
                return r.fail("uploads.server", "names one of mcpServers");
            }
            Some(UploadsConfig { server })
        }
        _ => None,
    };
    let bundle = r.optional_string(top.get("bundle"), "bundle")?;
    let variables = crate::greeting::variables(&r, top.get("variables"), "variables")?;
    let greeting = crate::greeting::greeting(
        &r,
        top.get("greeting"),
        &model_name,
        &profiles[&default_profile].model,
        &text,
        &|name| variables.contains_key(name),
    )?;
    Ok(AgentConfig {
        agent,
        bundle,
        models,
        profiles,
        subagents,
        default_profile,
        instructions,
        plugins,
        skills,
        tenant_skills: tenant_skills_cfg,
        tenant_connectors: tenant_connectors_cfg,
        tenant_config: tenant_config_cfg,
        archive: archive_cfg,
        mcp_servers,
        grants: grants_config,
        limits,
        durable,
        greeting,
        variables,
        memory,
        uploads,
        unported,
        host_fields,
    })
}

fn model(r: &Reader, value: &Value, at: &str) -> Result<ModelConfig> {
    let m: &Raw = r.object(value, at, MODEL)?;
    let provider = r.one_of(
        m.get("provider"),
        &format!("{at}.provider"),
        &["anthropic", "openai", "openai-compatible"],
        None,
    )?;
    if provider != "openai-compatible" {
        return r.fail(
            &format!("{at}.provider"),
            "is not ported yet: agent-ti calls openai-compatible endpoints only",
        );
    }
    let api = match r
        .one_of(
            m.get("api"),
            &format!("{at}.api"),
            &["responses", "chat-completions", "anthropic-messages"],
            Some("chat-completions"),
        )?
        .as_str()
    {
        "chat-completions" => Api::ChatCompletions,
        "anthropic-messages" => Api::AnthropicMessages,
        _ => {
            return r.fail(
                &format!("{at}.api"),
                "is not ported yet: agent-ti speaks chat-completions and anthropic-messages",
            );
        }
    };
    r.optional_string(m.get("providerId"), &format!("{at}.providerId"))?;
    let base_url = r.string(m.get("baseUrl"), &format!("{at}.baseUrl"))?;
    cluster_url(&base_url, r.source, &format!("{at}.baseUrl"))?;
    let identity_headers = match m.get("identityHeaders") {
        None => BTreeMap::new(),
        Some(Value::String(s)) if s == "none" => BTreeMap::new(),
        Some(Value::String(s)) if s == "gateway" => GATEWAY
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        Some(value) => {
            let fields = r.object(value, &format!("{at}.identityHeaders"), IDENTITY)?;
            fields
                .iter()
                .map(|(k, v)| {
                    Ok((
                        k.clone(),
                        r.string(Some(v), &format!("{at}.identityHeaders.{k}"))?,
                    ))
                })
                .collect::<Result<_>>()?
        }
    };
    let optional = |key: &str| -> Result<Option<u64>> {
        if m.contains_key(key) {
            r.count(m.get(key), &format!("{at}.{key}"), 0).map(Some)
        } else {
            Ok(None)
        }
    };
    let input = r.strings(m.get("input"), &format!("{at}.input"))?;
    if let Some(bad) = input
        .iter()
        .find(|i| !matches!(i.as_str(), "text" | "image"))
    {
        return r.fail(
            &format!("{at}.input"),
            &format!("lists {bad}: an input is text or image"),
        );
    }
    Ok(ModelConfig {
        images: input.iter().any(|i| i == "image"),
        api,
        model_id: r.string(m.get("modelId"), &format!("{at}.modelId"))?,
        base_url,
        api_key_env: r.optional_string(m.get("apiKeyEnv"), &format!("{at}.apiKeyEnv"))?,
        reasoning: r.boolean(m.get("reasoning"), &format!("{at}.reasoning"), false)?,
        context_window: optional("contextWindow")?,
        max_output_tokens: optional("maxOutputTokens")?,
        identity_headers,
    })
}

fn skill_name(s: &str) -> bool {
    s.bytes().next().is_some_and(|c| c.is_ascii_lowercase())
        && s.bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"_-".contains(&c))
}

fn unquote(value: &str) -> String {
    let s = value.trim();
    if s.len() >= 2
        && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\'')))
    {
        s[1..s.len() - 1].to_string()
    } else {
        s.to_string()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum FrontmatterVal {
    Single(String),
    List(Vec<String>),
}

impl FrontmatterVal {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Single(s) => Some(s.as_str()),
            Self::List(l) => (l.len() == 1).then_some(l[0].as_str()),
        }
    }
    pub fn to_list(&self) -> Vec<String> {
        match self {
            Self::Single(s) => {
                let s = s.trim();
                if s.is_empty() {
                    Vec::new()
                } else if s.contains(',') {
                    s.split(',')
                        .map(|p| unquote(p.trim()))
                        .filter(|p| !p.is_empty())
                        .collect()
                } else {
                    vec![unquote(s)]
                }
            }
            Self::List(l) => l.clone(),
        }
    }
}

pub fn parse_frontmatter(text: &str) -> BTreeMap<String, FrontmatterVal> {
    let mut fields: BTreeMap<String, FrontmatterVal> = BTreeMap::new();
    let mut current: Option<String> = None;
    for line in text.split('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let indented = line.starts_with(' ') || line.starts_with('\t');
        let item = trimmed.strip_prefix("- ");
        if let Some(ref cur) = current {
            if let Some(item_part) = item {
                let val = unquote(item_part.trim());
                match fields.get_mut(cur) {
                    Some(FrontmatterVal::List(list)) => list.push(val),
                    Some(FrontmatterVal::Single(s)) => {
                        let prev = std::mem::take(s);
                        let list = if prev.is_empty() {
                            vec![val]
                        } else {
                            vec![prev, val]
                        };
                        fields.insert(cur.clone(), FrontmatterVal::List(list));
                    }
                    None => {
                        fields.insert(cur.clone(), FrontmatterVal::List(vec![val]));
                    }
                }
                continue;
            }
            if indented {
                if let Some(FrontmatterVal::Single(existing)) = fields.get_mut(cur) {
                    if existing.is_empty() {
                        *existing = trimmed.to_string();
                    } else {
                        existing.push(' ');
                        existing.push_str(trimmed);
                    }
                }
                continue;
            }
        }
        if let Some((key, val)) = line.split_once(':') {
            let key = key.trim().to_string();
            current = Some(key.clone());
            let value = val.trim();
            if value == ">" || value == "|" || value == ">-" || value == "|-" {
                fields.insert(key, FrontmatterVal::Single(String::new()));
                continue;
            }
            if value.starts_with('[') && value.ends_with(']') {
                let inner = &value[1..value.len() - 1];
                let list = inner
                    .split(',')
                    .map(|part| unquote(part.trim()))
                    .filter(|part| !part.is_empty())
                    .collect();
                fields.insert(key, FrontmatterVal::List(list));
            } else {
                fields.insert(key, FrontmatterVal::Single(unquote(value)));
            }
        }
    }
    fields
}

pub fn parse_skill(file: &str, content: &str) -> Result<SkillConfig> {
    let trimmed = content.trim_start();
    if !trimmed.starts_with("---") {
        return Err(ConfigError(format!(
            "{file}: must start with a --- frontmatter block holding name and description"
        )));
    }
    let rest = &trimmed[3..];
    let rest = rest
        .strip_prefix("\r\n")
        .or_else(|| rest.strip_prefix('\n'))
        .ok_or_else(|| {
            ConfigError(format!(
                "{file}: must start with a --- frontmatter block holding name and description"
            ))
        })?;
    let (fm_text, body_text) = if let Some(idx) = rest.find("\n---\n") {
        (&rest[..idx], &rest[idx + 5..])
    } else if let Some(idx) = rest.find("\r\n---\r\n") {
        (&rest[..idx], &rest[idx + 7..])
    } else if let Some(idx) = rest.find("\n---") {
        let b = &rest[idx + 4..];
        let b = b
            .strip_prefix("\r\n")
            .or_else(|| b.strip_prefix('\n'))
            .unwrap_or(b);
        (&rest[..idx], b)
    } else if let Some(idx) = rest.find("\r\n---") {
        let b = &rest[idx + 5..];
        let b = b
            .strip_prefix("\r\n")
            .or_else(|| b.strip_prefix('\n'))
            .unwrap_or(b);
        (&rest[..idx], b)
    } else {
        return Err(ConfigError(format!(
            "{file}: must start with a --- frontmatter block holding name and description"
        )));
    };

    let fields = parse_frontmatter(fm_text);
    let name = fields.get("name").and_then(|v| v.as_str()).ok_or_else(|| {
        ConfigError(format!(
            "{file}: frontmatter \"name\" must match ^[a-z][a-z0-9_-]*$"
        ))
    })?;
    if !skill_name(name) {
        return Err(ConfigError(format!(
            "{file}: frontmatter \"name\" must match ^[a-z][a-z0-9_-]*$"
        )));
    }
    let description = fields
        .get("description")
        .and_then(|v| v.as_str())
        .filter(|d| !d.trim().is_empty())
        .ok_or_else(|| {
            ConfigError(format!(
                "{file}: frontmatter needs a non-empty \"description\""
            ))
        })?;

    let tools = fields.get("tools").map(|v| v.to_list()).unwrap_or_default();
    let keywords = fields
        .get("keywords")
        .map(|v| v.to_list())
        .unwrap_or_default();
    let body = body_text.trim().to_string();

    Ok(SkillConfig {
        name: name.to_string(),
        description: description.to_string(),
        keywords,
        body: body.clone(),
        files: BTreeMap::new(),
        tools,
        source: None,
    })
}

pub fn pattern_matches_glob(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == text;
    }
    let mut remainder = text;
    if !parts[0].is_empty() {
        if !remainder.starts_with(parts[0]) {
            return false;
        }
        remainder = &remainder[parts[0].len()..];
    }
    for (i, part) in parts.iter().enumerate().skip(1) {
        if i == parts.len() - 1 && !part.is_empty() {
            return remainder.ends_with(part) && remainder.len() >= part.len();
        }
        if !part.is_empty() {
            if let Some(pos) = remainder.find(part) {
                remainder = &remainder[pos + part.len()..];
            } else {
                return false;
            }
        }
    }
    true
}

pub fn tool_allowed_by_skill(tool: &str, patterns: &[String]) -> bool {
    if patterns.is_empty() {
        return false;
    }
    patterns.iter().any(|pattern| {
        let bare = if let Some(idx) = pattern.find(':') {
            &pattern[idx + 1..]
        } else {
            pattern.as_str()
        };
        let underscored = pattern.replace(':', "_");
        if bare == "*" || bare == tool || pattern == tool || underscored == tool {
            return true;
        }
        for candidate in [bare, &underscored] {
            if candidate.contains('*') && pattern_matches_glob(candidate, tool) {
                return true;
            }
        }
        false
    })
}

pub fn is_valid_reference_file_path(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') || path.starts_with('.') || path.contains("..") {
        return false;
    }
    for segment in path.split('/') {
        if segment.is_empty() || segment.starts_with('.') {
            return false;
        }
        for (i, c) in segment.chars().enumerate() {
            if i == 0 {
                if !c.is_ascii_alphanumeric() && c != '_' && c != '-' {
                    return false;
                }
            } else if !c.is_ascii_alphanumeric() && c != '.' && c != '_' && c != '-' {
                return false;
            }
        }
    }
    true
}

/// Builds a tenant's own skill. A `flow` stored in an old version is ignored.
pub fn custom_skill(
    name: &str,
    content: &TenantSkillContent,
    source: Option<SkillSource>,
) -> std::result::Result<SkillConfig, String> {
    let description = content.description.as_deref().unwrap_or("").trim();
    if description.is_empty() {
        return Err(format!("skill {name}: needs a description"));
    }
    let tools = content.tools.clone().unwrap_or_default();
    let body = content.body.clone().unwrap_or_default();
    let files = content.files.clone().unwrap_or_default();
    if let Some(path) = files.keys().find(|p| !is_valid_reference_file_path(p)) {
        return Err(format!(
            "skill {name}: {path:?} isn't a reference file path"
        ));
    }
    Ok(SkillConfig {
        name: name.to_string(),
        description: description.to_string(),
        tools,
        keywords: content.keywords.clone().unwrap_or_default(),
        body,
        files,
        source,
    })
}

/// The built-in skills with the tenant's own skills added. A record that fails its checks, or isn't
/// a custom skill, is skipped, so a built-in of that name stays: control can't make these checks,
/// because it doesn't know this image's skills.
pub fn apply_tenant_skills(
    base: &[SkillConfig],
    records: &[TenantSkillRecord],
    mut skipped: impl FnMut(&TenantSkillRecord, &str),
) -> Vec<SkillConfig> {
    let mut by_name: BTreeMap<String, SkillConfig> =
        base.iter().map(|s| (s.name.clone(), s.clone())).collect();

    for record in records {
        let source = SkillSource {
            kind: record.kind.clone(),
            version: record.version,
            digest: record.digest.clone(),
        };
        let builtin = base.iter().find(|b| b.name == record.name);
        let applied = match record.kind.as_str() {
            "custom" if builtin.is_some() => Err("a built-in skill has that name".to_string()),
            "custom" => custom_skill(&record.name, &record.content, Some(source)),
            kind => Err(format!("only custom skills apply, not {kind}")),
        };
        match applied {
            Ok(skill) => {
                by_name.insert(record.name.clone(), skill);
            }
            Err(reason) => skipped(record, &reason),
        }
    }

    by_name.into_values().collect()
}

pub fn read_skill_file<'a>(
    skill: &'a SkillConfig,
    path: &str,
) -> std::result::Result<&'a str, String> {
    let clean = path.strip_prefix("./").unwrap_or(path);
    if clean.starts_with("..")
        || clean.contains("/..")
        || clean.starts_with('/')
        || clean.is_empty()
    {
        return Err(format!("{path:?} is outside skill {}", skill.name));
    }
    skill.files.get(clean).map(|s| s.as_str()).ok_or_else(|| {
        let available = skill.files.keys().cloned().collect::<Vec<_>>().join(", ");
        let list = if available.is_empty() {
            "none"
        } else {
            &available
        };
        format!("{path:?} isn't one of skill {}'s files: {list}", skill.name)
    })
}

pub fn render_skill_index(skills: &[SkillConfig]) -> String {
    let mut lines = Vec::new();
    lines.push(
        "Skills hold instructions and tools for specific tasks. When a request matches one, call load_skill with its exact".to_string(),
    );
    lines.push(
        "name before acting; it returns the instructions and enables the skill's tools. Do not guess a skill's contents.".to_string(),
    );
    for skill in skills {
        lines.push(format!("- {}: {}", skill.name, skill.description));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frontmatter_parsing() {
        let text = "name: a\ndescription: Use when: the user asks. 注意：中文\ntools: [crm:list_*, \"cal:*\"]\nkeywords:\n  - visit\n  - 拜访";
        let fm = parse_frontmatter(text);
        assert_eq!(fm.get("name").unwrap().as_str(), Some("a"));
        assert_eq!(
            fm.get("description").unwrap().as_str(),
            Some("Use when: the user asks. 注意：中文")
        );
        assert_eq!(
            fm.get("tools").unwrap().to_list(),
            vec!["crm:list_*", "cal:*"]
        );
        assert_eq!(fm.get("keywords").unwrap().to_list(), vec!["visit", "拜访"]);
    }

    #[test]
    fn skill_parsing_and_files() {
        let content = "---\nname: visit\ndescription: Prepare visits.\ntools: [\"crm:*\"]\nkeywords: [visit]\n---\nBody two.";
        let mut skill = parse_skill("SKILL.md", content).unwrap();
        assert_eq!(skill.name, "visit");
        assert_eq!(skill.description, "Prepare visits.");
        assert_eq!(skill.tools, vec!["crm:*"]);
        assert_eq!(skill.keywords, vec!["visit"]);
        assert_eq!(skill.body, "Body two.");

        skill
            .files
            .insert("references/gates.md".into(), "gate rules".into());
        assert_eq!(
            read_skill_file(&skill, "references/gates.md").unwrap(),
            "gate rules"
        );
        assert!(
            read_skill_file(&skill, "../single.md")
                .unwrap_err()
                .contains("outside")
        );
    }

    #[test]
    fn test_apply_tenant_skills() {
        let weather = SkillConfig {
            name: "weather".into(),
            description: "Weather forecasts".into(),
            tools: vec!["crm:get_forecast".into()],
            keywords: vec![],
            body: "Built-in weather instructions.".into(),
            files: BTreeMap::new(),
            source: None,
        };

        let mut files = BTreeMap::new();
        files.insert("refs/tiers.md".into(), "Tier A: over 1M ARR.".into());
        let vip = TenantSkillRecord {
            name: "vip-intake".into(),
            kind: "custom".into(),
            version: 1,
            digest: "sha256:v".into(),
            content: TenantSkillContent {
                description: Some("VIP intake".into()),
                body: Some("Ask for the VIP account number first.".into()),
                tools: Some(vec!["crm:get_forecast".into()]),
                keywords: Some(vec!["vip".into()]),
                files: Some(files),
            },
        };

        let mut skipped = Vec::new();
        let view = apply_tenant_skills(std::slice::from_ref(&weather), &[vip], |rec, reason| {
            skipped.push(format!("{}: {reason}", rec.name))
        });
        assert!(skipped.is_empty(), "unexpected skips: {skipped:?}");
        assert_eq!(view.len(), 2);
        assert_eq!(view[0].name, "vip-intake");
        assert_eq!(view[1], weather);

        let vip_view = &view[0];
        assert_eq!(vip_view.source.as_ref().unwrap().digest, "sha256:v");
        assert_eq!(
            read_skill_file(vip_view, "refs/tiers.md").unwrap(),
            "Tier A: over 1M ARR."
        );
        assert_eq!(
            read_skill_file(vip_view, "./refs/tiers.md").unwrap(),
            "Tier A: over 1M ARR."
        );
        assert!(read_skill_file(vip_view, "../weather/SKILL.md").is_err());
        assert!(read_skill_file(vip_view, "/etc/passwd").is_err());
        assert!(read_skill_file(vip_view, "refs/other.md").is_err());
    }

    /// A version stored before skill workflows were removed still loads, its `flow` ignored.
    #[test]
    fn test_a_stored_flow_is_ignored() {
        let record: TenantSkillRecord = serde_json::from_value(serde_json::json!({
            "name": "vip-intake",
            "kind": "custom",
            "version": 3,
            "digest": "sha256:old",
            "content": {
                "description": "VIP intake",
                "body": "Ask for the account number.",
                "tools": ["crm:get_forecast"],
                "flow": { "id": "vip-intake", "mode": "deterministic", "nodes": [{ "id": "start", "kind": "start" }], "edges": [] }
            }
        }))
        .unwrap();
        let mut skipped = Vec::new();
        let view = apply_tenant_skills(&[], &[record], |rec, reason| {
            skipped.push(format!("{}: {reason}", rec.name))
        });
        assert!(skipped.is_empty(), "unexpected skips: {skipped:?}");
        assert_eq!(view.len(), 1);
        assert_eq!(view[0].body, "Ask for the account number.");
        let listed = serde_json::to_value(&view[0]).unwrap();
        assert!(listed.get("flow").is_none());
    }

    #[test]
    fn test_apply_tenant_skills_validation_skips() {
        let weather = SkillConfig {
            name: "weather".into(),
            description: "Weather forecasts".into(),
            tools: vec!["crm:get_forecast".into()],
            keywords: vec![],
            body: "Built-in weather instructions.".into(),
            files: BTreeMap::new(),
            source: None,
        };

        // An override could only change a built-in's workflow; one reaching a harness is ignored.
        let old_override = TenantSkillRecord {
            name: "weather".into(),
            kind: "override".into(),
            version: 1,
            digest: "sha256:1".into(),
            content: TenantSkillContent {
                body: Some("Overridden.".into()),
                ..Default::default()
            },
        };

        let colliding_custom = TenantSkillRecord {
            name: "weather".into(),
            kind: "custom".into(),
            version: 1,
            digest: "sha256:1".into(),
            content: TenantSkillContent {
                description: Some("colliding".into()),
                ..Default::default()
            },
        };

        let mut bad_files = BTreeMap::new();
        bad_files.insert("../x.md".into(), "bad".into());
        let bad_path = TenantSkillRecord {
            name: "bad-path".into(),
            kind: "custom".into(),
            version: 1,
            digest: "sha256:1".into(),
            content: TenantSkillContent {
                description: Some("bad path".into()),
                files: Some(bad_files),
                ..Default::default()
            },
        };

        let mut skipped = Vec::new();
        let view = apply_tenant_skills(
            std::slice::from_ref(&weather),
            &[old_override, colliding_custom, bad_path],
            |rec, reason| skipped.push(format!("{}: {reason}", rec.name)),
        );
        assert_eq!(view, vec![weather]);
        assert_eq!(skipped.len(), 3);
        assert!(skipped[0].contains("only custom skills apply"));
    }
}
