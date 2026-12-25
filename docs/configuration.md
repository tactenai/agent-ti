---
title: "Configuration"
audience: consumer
kind: reference
status: current
summary: "agent-ti configuration: agent-pi's agent.json plus a host file, read through config sources."
---

# Configuration

Status: revised 2026-11-05. This describes the target: agent-pi's `agent.json` format plus a small host file, read through config sources. What is built is in the [plan](records/implementation-plan.md).

## Two kinds of file

agent-pi has one `agent.json` per process, holding the agent and the process settings. agent-ti runs several agents in one process, so the process settings move to a host file and each agent keeps an agent-pi `agent.json`.

| File | Owner | Holds |
|---|---|---|
| Host file (`agent-ti.json`) | Deployment | Port, instance ID, storage, auth, process limits, HTTP options, the config sources and the agents to load from them |
| `agent.json` per agent | Agent author | Everything else in agent-pi's `agent.json`: models, profiles, instructions, skills, plugins, grants, MCP servers, tenant skills and connectors, per-agent limits |

Both use agent-pi's `${VAR}` and `${VAR:-default}` substitution, applied after a document is read, whatever its source.

## Config sources

Every piece of configuration is read through one abstraction, a **config source**, never by opening a file directly. That covers `agent.json`, the files it points to (instructions, profile instruction files, the skills directory, plugin option files such as `faqFile`) and anything a plugin reads at setup. The host file is the only exception: it is the bootstrap that names the sources, so it is always a local file.

A source turns a location into a **snapshot**: an immutable, versioned set of documents. An agent is loaded from one snapshot, so it never mixes files from two versions.

```rust
pub trait ConfigSource: Send + Sync {
    /// Read the agent at `location` and everything under it, as one consistent version.
    fn load(&self, location: &str) -> BoxFuture<'_, Result<Snapshot, SourceError>>;
}

pub struct Snapshot {
    pub version: String,                     // ETag, content hash or API revision
    pub root: String,                        // the agent file's path within the snapshot
    files: BTreeMap<String, Bytes>,          // relative path -> content
}
// Snapshot::read(path) and Snapshot::list(dir) resolve paths relative to the agent file,
// and refuse a path that leaves the snapshot ("..", absolute paths).
```

Kinds:

| Kind | Location | Reads |
|---|---|---|
| `file` | A path, or `file:///…` | The agent's app directory on the local filesystem (the image, a mounted ConfigMap, a checkout): `<app>` for agent-pi's `<app>/config/agent.json` layout, so `../prompts` and `../skills` resolve as in agent-pi, otherwise the agent file's own directory. Symlinks are followed only within it, which is how ConfigMap keys are projected. The version is a hash of the files read |
| `http` | `<source>:<name>`, a source named in the host file | A remote config API, below. Its URL is `https://…`, or plain `http://` only for cluster-local hosts |

More kinds (an object store, an OCI artifact) implement the same trait. The runtime, the agent loader and plugins see only `Snapshot`.

### Remote config API

An `http` source reads `GET <url>/<name>`, which returns the whole agent directory as one JSON document:

```json
{
  "version": "rev-42",
  "root": "agent.json",
  "files": { "agent.json": "…", "base.md": "…", "skills/crm/SKILL.md": "…" }
}
```

with an `ETag` equal to `version`. File contents are UTF-8 text; binary content is base64 under `"filesBase64"`. The source authenticates with a bearer token from an env var or a client-credentials token from auth-server, as the host file says. No t10 service serves this API yet; `t10-agent-control` is the natural owner if agents are ever edited online.

### Loading and failure

- Sources are read at startup. An agent whose source can't be read, or whose config is invalid, doesn't start, and the process fails startup, as agent-pi does with a bad config.
- An `http` source keeps the last good snapshot under `storage.dir/config/<agent>/`. If the API is down at startup, the cached snapshot is used and a warning logged, so a restart doesn't depend on the config API being up.
- A changed config takes effect at the next restart, as in agent-pi. Reloading a running agent from a newer snapshot belongs with versioned publication under [later, not now](design.md#later-not-now).
- A remote document is trusted as much as a file in the image: whoever controls the source controls the agent, including which `${VAR}` values reach which URLs. Point a source only at a service with the same trust as the deployment.

Tenant skills and connectors are not config sources. Skills are per-tenant data read per turn from `t10-agent-control`, with their own ETag cache and change feed; connectors are the tools of a `perTenant` MCP server at `ai-gateway-tools`, listed per turn ([design](design.md#r3--r8-skills-and-dynamic-tool-loading)).

## Host file

```json
{
  "port": "${PORT:-18120}",
  "instanceId": "${AGENT_INSTANCE_ID:-}",
  "logLevel": "${LOG_LEVEL:-info}",
  "storage": { "kind": "sqlite", "dir": "${AGENT_DATA_DIR:-./data}" },
  "auth": {
    "kind": "${AUTH_KIND:-jwt}",
    "algorithms": "${JWT_ALGORITHMS:-RS256,ES256}",
    "jwksUrl": "${JWT_JWKS_URL:-}",
    "issuer": "${JWT_ISSUER:-}",
    "audience": "${JWT_AUDIENCE:-}",
    "requiredScopes": "${JWT_REQUIRED_SCOPES:-}",
    "userClaim": "${JWT_USER_CLAIM:-sub}",
    "tenantClaim": "${JWT_TENANT_CLAIM:-tid}"
  },
  "limits": {
    "maxBodyBytes": "${MAX_BODY_BYTES:-32000000}",
    "maxConcurrentRuns": "${MAX_RUNS:-200}",
    "maxConcurrentRunsPerTenant": "${MAX_RUNS_PER_TENANT:-100}",
    "maxQueuedPerTenant": 1024,
    "maxQueuedPerSession": 16,
    "maxSessionsPerTenant": 10000,
    "maxStreams": 2000,
    "maxParallelTools": 4
  },
  "http": { "allowedOrigins": "${ALLOWED_ORIGINS:-}" },
  "sources": {
    "control": { "kind": "http", "url": "${AGENT_CONFIG_API:-}", "tokenEnv": "CONFIG_TOKEN" }
  },
  "agents": "${AGENT_CONFIG:-/etc/agent-ti/agents}",
  "defaultAgent": "${DEFAULT_AGENT:-}"
}
```

- `auth` takes agent-pi's JWT fields: `algorithms`, `jwksUrl`, `issuer`, `audience`, `requiredScopes` (a token without one gets 403), `userClaim`, `tenantClaim` (unset: every caller is in tenant `default`), `nameClaim`, `clockToleranceSec` (default 60). `platformOnly` (default false) makes a host for platform admins only, as the `t10-ops` add-on's SRE agent (`agent-sre`) is: it admits only tokens without the tenant claim, a platform admin's own from the console, and runs them as tenant `platform`, which auth-server reserves; a token naming a tenant gets 401. It needs `tenantClaim`, and refuses to start with an agent that sets `tenantSkills`, `tenantConnectors`, `tenantConfig` or `archive`. Its runs' grants are auth-server's platform grants: when auth-server refuses one (`forbidden`, or `mfa_needed` once the person's second factor is over 15 minutes old), the prompt answers 403 naming it, before any model call.
- `limits` are the process's: the body size, runs in the process and per tenant, and the per-tenant and per-session queue, stored sessions per tenant, event streams and parallel tool calls per round. The queue and session limits apply per agent, since each agent has its own store. Sessions and runs per user stay in each `agent.json`, as in agent-pi.
- `storage.kind` is `sqlite` (the default) or `postgres`. With `sqlite`, `storage.dir` holds one `<agent>.sqlite` per agent ([storage](storage.md#store)). With `postgres`, `storage.url` names the database every replica of the pool shares, each agent keeps a schema `ti_<agent>` there ([storage](storage.md#a-shared-store)), and `instanceId` is required, one per replica. `storage.dir` holds the config cache either way.
- `sources` names remote sources, their base URL and how they authenticate. The local filesystem needs no entry.
- `agents` is one location or a comma-separated list. A plain path is a local file, or a folder: each of its subfolders with an `agent.json` is an agent, in name order, and other files are ignored. A folder with none fails startup. `<source>:<name>` reads agent `<name>` from a named source, at `GET <url>/<name>`; for example `control:sales`.
- `defaultAgent` is the agent served at plain `/agent` and `/v1/runtime` (default: the first agent); every agent is also served at `/agents/{agent}/…`.
- An unset `instanceId` is generated once and kept in each agent's store, as agent-pi does.

`agent-ti serve <host file>` serves; `agent-ti check <host file>` loads every agent, with its startup warnings, and exits.

## Agent file

agent-ti reads an unmodified agent-pi `agent.json`. The same file runs on both runtimes, apart from plugins that exist in only one.

```json
{
  "agent": "ti",
  "bundle": "${AGENT_BUNDLE:-}",
  "models": {
    "chat": {
      "provider": "openai-compatible",
      "modelId": "${CHAT_MODEL_ID:-smart}",
      "baseUrl": "${LLM_BASE_URL:-http://ai-gateway-llm:7200/v1}",
      "apiKeyEnv": "LLM_API_KEY",
      "contextWindow": 128000,
      "maxOutputTokens": 2048,
      "identityHeaders": "gateway"
    }
  },
  "defaultProfile": "chat",
  "profiles": {
    "chat": { "model": "chat", "maxActiveTools": 24, "alwaysOnTools": [], "preload": { "maxTools": 4, "minScore": 4 } }
  },
  "instructions": [{ "name": "base", "file": "base.md", "tag": false }],
  "skillsDir": "skills",
  "tenantSkills": { "url": "${AGENT_CONTROL_URL:-}" },
  "plugins": [{ "use": "clock", "options": { "timeZone": "Asia/Shanghai" } }],
  "grants": { "url": "${AUTH_URL:-}", "clientId": "agent-ti", "clientSecret": "${AUTH_CLIENT_SECRET:-}" },
  "mcpServers": [],
  "limits": { "maxSessionsPerUser": 1000, "maxConcurrentRunsPerUser": 20, "maxToolRounds": 12 }
}
```

Field meanings are agent-pi's (see its [developer guide](../../agent-pi/docs/guides/developer-guide.md) and `config.ts`). Paths such as `file`, `skillsDir` and `faqFile` are relative to the agent file within its snapshot. How agent-ti treats each group:

| Fields | agent-ti |
|---|---|
| `port`, `host`, `instanceId`, `logLevel`, `storage`, `auth`, `http`, `limits.maxBodyBytes`, `limits.maxConcurrentRuns` | Host settings. The host file's values apply; a different value in `agent.json` is logged at startup |
| `agent`, `bundle`, `models`, `profiles`, `defaultProfile`, `instructions`, `skillsDir`, `plugins`, `grants`, `mcpServers`, `tenantSkills`, `tenantConnectors`, the other `limits` | agent-pi's meaning |
| `durable.compaction`, `durable.retry`, `durable.restartLimit`, `durable.stream.timeoutMs` | agent-pi's meaning, applied by agent-ti's own journal and loop |
| `durable.stream.cacheRetention` | The prompt-cache hint. On an `anthropic-messages` entry it sets `cache_control` on the last system block, the last tool and the newest message: `short` (the default) is ephemeral, `long` asks for an hour, `none` sends none. Chat Completions has nowhere to send it |
| `models.<name>.api` | `chat-completions` (the default) calls `{baseUrl}/chat/completions`; `anthropic-messages` calls `{baseUrl}/messages`, the gateway's Anthropic Messages route, with the same key and identity headers plus `anthropic-version`, for Claude with nothing lost: tools as `tool_use` and `tool_result` blocks, thinking levels as adaptive thinking with an effort (`off` sends none), signed thinking kept and sent back within a turn, and cache usage counted in input tokens. Give the entry the same `baseUrl` as its Chat Completions entries. `responses` is refused, and so are providers other than `openai-compatible` |
| `models.<name>.input` | pi's meaning: `["text", "image"]` says the model reads images. A session whose profile's model says so reports `images` and takes image parts in its prompts ([api.md](api.md#images)); without it, image parts are refused. Only `text` and `image` are accepted |
| `limits.maxToolRounds` | agent-ti only; agent-pi ignores it. The last round sends the tools with `tool_choice: "none"` and a line asking for an answer, so a turn that runs out of rounds still replies; only a model that calls a tool anyway ends with `ToolRoundLimit` |
| `tenantConfig` | agent-ti only so far: `{ "url", "keepTools", "hooks" }`. `hooks: true` runs the checks a tenant binds ([tenant-hooks.md](tenant-hooks.md)), needs `tenantConnectors`, and makes a tenant never read refuse owned tools; default false. Each turn reads the tenant's customization of the agent from `t10-agent-control`'s `GET /v1/runtime/config`, for the session's tenant and owner, and pins it with the turn's skills, so the turn and its children see one version. Fresh for 10 seconds, woken early by the skills' change feed, and kept with no time limit while control is out of reach; a tenant never read runs the agent as shipped, except as `hooks` says. It needs `grants`, for the runtime's service account. See [`t10-agent-control/docs/tenant-agents.md`](../../t10-agent-control/docs/tenant-agents.md) |
| `memory` | agent-ti only so far: `{ "server", "timeoutMs" }`. Before each turn's first model request, reads the memory block from t10-memory's `memory_context` on `server`, one of `mcpServers` with `auth: "grant"` (on Ti, `modules`), waiting at most `timeoutMs` (default 400, 50 to 5000). When an empty url turns that server off, as where no tool gateway runs, memory is off and the agent still loads. The session's `metadata.about` names what the run is about; `metadata.memory: "off"` reads none and refuses memory tools. See [`memory.md`](memory.md) |
| `uploads` | agent-ti only so far: `{ "server" }`. Names the one of `mcpServers` holding the conversation's workspace (on Ti, `workspace`), where a client puts files a person attaches. Sessions then list `files` while the tenant's tool lists leave one of that server's tools on, and prompts take `file` parts ([`api.md`](api.md#files)). When an empty url turns that server off, there are no files and the agent still loads. A name no server has stops startup |
| `archive` | `{ "url", "authUrl", "clientId", "clientSecret", "feedSeconds" (5), "retryMaxSeconds" (30), "backlogLimit" (10,000) }`: ships every session's neutral record to t10-sessions and applies its lifecycle feed, as the workspace's `contracts/sessions/` says, with this runtime's own `client_credentials` token from `authUrl`. An empty `url` turns it off. The manifest then lists `archive` and reports `archive.lag_records` and `lag_seconds`; past `backlogLimit` waiting records `/readyz` answers 503 while sessions keep running. See [storage.md](storage.md#the-session-archive) |
| `mcpServers[].resultsVisible` | `true` lets an archive record carry a short result of this server's tools; by default none, because a tool can return what the person may not read |
| `instructions[].namedFile` | agent-ti only: a second file for a non-slot instruction, used in its place when the turn's tenant configuration carries `identity`, which t10-agent-control sends only for an agent teammate's account. `{{agent.name}}` and `{{agent.description}}` become the teammate's name and description as data: control characters become spaces, `<` and `>` become `‹` and `›`, and `{{`/`}}` are split, so a value can't open a section or a placeholder. Read and checked at startup like `file`; Ti's `identity` instruction uses it |
| `instructions[].slot` | agent-ti only: `{ "name": "tenant", "slot": true }`, with no file, marks where the tenant's text goes, under an `<organization>` heading that says the instructions above come first. Without a slot it goes after the agent's own instructions, before the skill index. A profile with `speech` gets the tenant's short call text there instead, and nothing when that's empty |
| What a customization changes | Its tools `off`, and `on` within those, name a tool by its owner as the tool gateway does (`collab:work_delete`, `crm:*` for a connector). With `tools.mode: "allow"` only tools `on` names are offered; an unknown mode offers no owned tool. Kept tools are the agent's `keepTools` plus any `keep_tools` control sends for a teammate, and stay on in either mode. The rule is the workspace's `contracts/agent/tool-lists.json`, whose copy in `tests/testdata/` the tests run; `/mcp/modules` tools carry their module in `_meta` as `t10/module`. A tool that's off is never offered, found by `search_tools`, preloaded, or listed as enabled by `load_skill`, though a session may keep it active for a later version. `keepTools` are never off. Skills it turns off leave the index, `load_skill`, preloading and `skills.list`. A session created on a profile without `speech` records the tenant's model entry in its `origin.model` and keeps it, falling back to the profile's if the agent drops that entry. `metadata.configDraft: true` uses the session owner's draft (for a teammate's test session, its `draftAuthor`'s draft of the teammate's configuration), read every turn, and makes the session simulated ([api.md](api.md)). The manifest then reports `tenant_config` and its `models` |
| `progress`, `profiles.<name>.progress` | agent-ti only: acknowledgements while a run starts (`docs/progress.md`), off unless set. The agent's block (`enabled`, `model`, `timeoutMs` 5,000, `waitingAfterMs` 15,000, `steer` true) is each profile's default; a profile's `true`, `false` or block changes it. `enabled` takes `"true"`/`"false"`, so `"${AGENT_PROGRESS:-true}"` lets operators switch it off. agent-pi's `progressModel` is shorthand for `{"enabled": true, "model": …}`. A prompt's `progress: false` turns it off for that turn; `progress: true` says a viewer is about to open the session's stream, so the turn is acknowledged though nobody follows it yet |
| `profiles.<name>.excludeTools` | agent-ti only: `[server:]glob` patterns a session on this profile is never offered, whatever `alwaysOnTools`, a skill, `search_tools` or preload would switch on. One agent can then keep tools for typed requests out of its conversations |
| `profiles.<name>.endTurnTools` | agent-ti only: offered tool names that hand work to someone else. A round whose calls are all these, and all succeed, ends the turn without another model call; any text the model wrote with the calls is the reply. Children always answer in text |
| `profiles.<name>.alwaysOnTools` | agent-pi's meaning, and a session also gets any pinned tool added since it began on its next prompt |
| `profiles.<name>.firstTool` | agent-ti only: an offered tool name the model is told to call before it answers each new message, for work that must start by looking something up. It's a line in the instructions, the same on every round that can call tools so the prefix stays cacheable, not a forced `tool_choice`: the newest models (Claude Opus 5.5, Sonnet 5.5 and others) refuse forced tool calls, and some models refuse them in reasoning modes. A model can still answer without it, so a caller that needs the lookup checks for it |
| An agent-pi field whose feature isn't ported yet (`mcpEndpoint`, …) | Accepted with a startup warning naming the missing feature; the feature isn't advertised in `/v1/runtime` |
| A field agent-pi doesn't know either | Rejected, so a typo stops startup |

`plugins[].use` names a plugin compiled into the binary; each plugin validates its own `options` at startup and reads any file it needs through the agent's snapshot. An unknown plugin name or invalid options stops startup, so a misconfigured agent never serves.

## Changing an agent

As with agent-pi:

- **Prompts, profiles, built-in skills, plugin options:** change them in the agent's source (the image, a mounted ConfigMap, or the remote config API) and restart.
- **A tenant's skills and connectors:** published in Workbench through `t10-agent-control`; the next turn uses them, with no restart.
- **A new plugin:** Rust code, so a new binary ([plugins.md](plugins.md)). A tenant's own check needs neither: it's [published at t10-agent-control](tenant-hooks.md).

Each session records the config version it started under: the agent's `bundle` field, as agent-pi shows in `/v1/runtime`, or else its snapshot's version. A session continues under the config the process has now; agent-pi works the same way.

## Retention and backups

Both are off unless the host file asks, since removing conversations and where copies of them go are the operator's decisions. Every agent in the host follows the same settings.

```json
{
  "retention": { "eventsDays": 30, "closedSessionsDays": 90 },
  "backup": { "dir": "/backups", "intervalMinutes": 60, "keep": 24 }
}
```

| Field | Effect |
| --- | --- |
| `retention.eventsDays` | A session idle this long loses its events and finished steps. Its transcript stays, and a stream resuming from before them starts with a `snapshot` |
| `retention.closedSessionsDays` | A session closed and idle this long is removed whole, its children with it |
| `backup` | SQLite only: a host with `storage.kind: postgres` refuses it. Back up the database instead |
| `backup.dir` | Each agent's copies go in `<dir>/<agent>/<millis>.sqlite`. Put it on another volume: a copy on the same volume doesn't survive losing it |
| `backup.intervalMinutes`, `backup.keep` | How often (default 60), and how many to keep (default 24) |

Retention runs at startup and hourly, and never touches a session with queued or running work. A backup runs at startup and then at each interval. To restore, stop the replica, put the copy in place as `<storage.dir>/<agent>.sqlite`, remove any `-wal` and `-shm` beside it, and start: unfinished work in the copy runs again, as after a crash.

`limits.hookTimeoutMs` (default 10,000) bounds each asynchronous plugin hook. `authenticate`, `before_prompt` and `before_tool_call` refuse when one fails or takes too long; `session_created`, `session_closed` and `after_model_response` are logged and ignored.
