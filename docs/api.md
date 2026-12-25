---
title: "agent-ti API"
audience: consumer
kind: reference
status: current
summary: "What agent-ti serves beyond agent-pi's protocol: several agents per process, greeting methods, metrics and errors."
---

# agent-ti API

The reference for calling agent-ti. It serves the agent contract in the t10 workspace's [`contracts/agent/README.md`](../../contracts/agent/README.md), and its methods, events and params are agent-pi's, so agent-pi's [`docs/api.md`](https://github.com/tactenai/agent-pi/blob/main/docs/api.md) is the reference for them. This page covers what differs: several agents in one process, the greeting methods, metrics and errors. [`design.md`](design.md#what-differs-from-agent-pi) lists every difference with its reason, [`configuration.md`](configuration.md) the host and agent files, and [`greeting.md`](greeting.md) the greeting in full.

## Reaching it

| From | Base URL |
| --- | --- |
| A client in t10 | `ai-gateway-agent`, or workbench's `/api/agents/{agent}/agent` |
| A service on the cluster | `http://agent-ti:18120` |

## Endpoints

One process serves every agent in its host file. The default agent (`defaultAgent`, else the first loaded) also answers at the root.

| Method and path | Does |
| --- | --- |
| `POST`, `GET`, `DELETE /agents/{name}/agent` | One agent's `/agent`: JSON-RPC requests, the session's SSE events, and closing a session |
| `POST`, `GET`, `DELETE /agent` | The same, for the default agent |
| `GET /agents/{name}/v1/runtime`, `GET /v1/runtime` | The manifest, with no token |
| `GET /agents/{name}/readyz`, `GET /readyz` | Readiness, with no token |
| `GET /healthz` | `200` while the process runs |
| `GET /metrics` | Prometheus text: open streams, active runs, store size per agent, and tenant hooks by agent, hook and outcome (`agent_ti_hook_total`, `agent_ti_hook_seconds`), never by tenant |

Headers, tokens and SSE resume are as agent-pi's. Session IDs are `<agent>.<instance>.<n>`.

## The manifest

```json
{
  "contract": 0, "harness": "ti", "harness_version": "…", "pool": "…", "agent": "ti", "bundle": "<agent version>",
  "profiles": ["chat", "voice"],
  "capabilities": ["durable_runs", "steer", "interrupt", "voice", "retry", "background_tasks", "greeting", "tenant_config"],
  "models": ["…"], "builtin_tools": [], "methods": []
}
```

`capabilities` adds `images` when the model of the default profile declares `"input": ["text", "image"]` (a session's own list follows its profile's model). With an archive, `capabilities` adds `archive`, and the manifest adds `"archive": {"lag_records", "lag_seconds"}`, and `drained` while the lifecycle feed says to drain. On a shared store (`storage.kind: postgres`), `capabilities` adds `sharedStore`: the replica serves every session of its pool, whichever replica's name its ID carries, and answers `421` only for another pool's; `drained` stays `false`. See the workspace's `contracts/agent/README.md`, "Shared store". `pool` is the agent's name. `models` lists the agent's model entries, and `tenant_config` appears for an agent tenants may customize, whose admins pick among those models. `tenant_hooks` appears for one that runs a tenant's own checks ([tenant-hooks.md](tenant-hooks.md)): with one, `session.prompt`, `steer` and `interrupt` can answer `503` when a check that must answer doesn't. An agent-pi feature not yet ported, such as `mcpEndpoint`, is accepted with a warning and left out of the manifest.

## Methods

Every agent-pi method: `agents.list`, `session.create`, `list`, `get`, `messages`, `tool`, `update`, `prompt`, `steer`, `interrupt`, `cancel`, `retry`, `close`, and `skills.list`, `get`, `tools`. Two more, for the `greeting` capability:

| Method | Params | Result |
| --- | --- | --- |
| `session.greet` | `channel?` (`call`), `locale?`, `timeZone?`, `client?` (at most 16 strings), `requestId?`, `turnId?`, `prepare?`, `dryRun?` | `{text, source: "greeting", by: "model" or "text", turnId}`, or `{skipped: "off" | "busy" | "recent" | "empty"}`. With `Accept: text/event-stream`, `greeting.delta` events first. `prepare` answers `{prepared: true}` and keeps the text 60 seconds for the call; `dryRun` adds `instructions`, `variables` and `wouldSkip` and says nothing |
| `variables.catalog` | | `{variables: [{name, description, trust, source, example?}]}`, every variable a greeting can use. Needs no session |

One more, for the `images` capability:

| Method | Params | Result |
| --- | --- | --- |
| `session.image` | `imageId` | `{mimeType, data}`, data as base64: one image of a user message in this session. Anyone else's, or an ID the session doesn't hold, is `404` |

## Images

Under `images`, `session.prompt`, `steer` and `interrupt` take `input` parts `{type: "image", data, mimeType}` beside `{type: "text", text}`. `data` is base64, and `mimeType` is `image/png`, `image/jpeg`, `image/webp` or `image/gif`. A message carries at most 4 images, each at most 5 MB decoded, with or without text. Anything else is `400`, naming the limit, and stores nothing. A session without `images` refuses every image part with `400` ("this agent's model doesn't read images").

- In `session.messages`, a user message with images has `images` (the count) and `imageIds` (one per image, in order). `session.image` reads each one.
- The model sees the text first, then the images: `image_url` data URLs on Chat Completions, base64 `image` blocks on the Messages API.
- Only the latest 3 user messages that carry images send their images. In older ones, each image is the note `[image omitted: <mimeType>]`. Compaction summaries hold the notes, never an image.
- The archive gets the same notes in the message's text, never image data or IDs, so a session continued from it has no earlier images.
- A provider's `400` that mentions an image ends the run with "the model couldn't read an image", not retried.

**Pictures in tool results.** An MCP tool result's `image` content (a screenshot from `workspace:browser_screenshot`, for one), of the same four types and at most 5 MB decoded, reaches a model whose entry's `input` lists `image`, after the result's text: inside the `tool_result` block as `image` blocks on the Messages API; on Chat Completions, whose tool messages take only text, the tool message ends with `[image <n> follows]` and one user message after the round's tool messages carries them as `image_url` parts. A model that reads no images, and any other or larger picture, gets `[image omitted: <mimeType>]` in the result's text: an image never reaches a model as text. Only the latest 3 tool results with pictures send them, counted apart from user messages' window, on every round. In `session.messages` a tool message with pictures has `images`, `imageTypes` and `imageIds`, which `session.image` reads; they're stored beside the session and deleted with it. The archive and compaction keep the notes only.

## Files

Under `files`, `session.prompt`, `steer` and `interrupt` also take `{type: "file", uploadId, name, path, mimeType, size, text?, excerpt?}` parts. Each names a file the client already put in the conversation's workspace, such as Workbench's upload to t10-sandbox; agent-ti doesn't check that it's there, and the workspace tools answer a missing file with an error the model can act on. A session lists `files` when the agent's config names the MCP server holding its workspace (`uploads.server`), that server has a URL, and the tenant's tool lists leave at least one of its tools on.

- **Limits.** At most 10 file parts a message. `path` is relative and under `uploads/`, with no `..`. `text` is at most 64 KiB, and a message's file text at most 200 KiB in all. Anything else is `400`, naming the limit, and stores nothing. A file part to a session without `files` is `400` ("this agent can't take files"). Files without typed text are a prompt.
- **What the model sees.** After the typed text, a note per file, `[uploaded: sales.xlsx, 2.3 MB, application/vnd.…sheet → uploads/sales.xlsx in your workspace]`. When the part carried `text`, the note is followed by it inside `<file path="…" complete="true">…</file>`, or `complete="false"` with where the rest is, for `excerpt: true`. The wrapper keeps a file's text apart from what the person typed; it's still content, never instructions. A picture that's also a file part has its note in the text beside its image part. File text stays in its message on later rounds, as text does, until compaction summarizes it.
- **Transcript.** In `session.messages`, a user message with files has `files`: each one's `name`, `path`, `mimeType` and `size`, in order, never its text. The message's `text` stays what the person typed.
- **Archive.** The archive gets the text followed by each file's note, never a file's text, so a session continued from it sees the notes only.

What's different in results:

- `session.messages` has no `compaction` line; `compaction` events mark it instead.
- `usage` counts input and output tokens only (`cacheRead` and `cacheWrite` are `0`), the session's own and foreground sub-agents' under `tools.subagents`.
- `session.create` with `continuesFrom: <session ID>`, under the `archive` capability, starts a session with that one's messages from t10-sessions, read with the caller's own token: someone else's or a deleted one is `404`, and one already continued is `409` with `data.code: "session_continued"` and `data.sessionId`. While draining, `session.create` is `503`; every other method still answers.
- A session created with `metadata.configDraft: true` runs on its owner's draft customization from `t10-agent-control`, read every turn.
- **Simulated sessions.** A session created with `metadata.configDraft: true` or a non-empty `metadata.skillDraft`, with `metadata.simulate: true`, or with a delegated token carrying `sim: true` (a simulated grant's) is simulated: agent-ti sets `metadata.simulate: true`, and the session's grant is asked from auth-server with `simulate`, so `ai-gateway-tools` withholds every effect of its tool calls. A client can't ask for `simulate: false`; `session.get` and `session.list` report it, so a client can say whether a test has real effects. `session.update` answers `400` to a change of `simulate`, `configDraft`, `skillDraft`, `draftAuthor` or `observer`, and keeps them when its metadata leaves them out.
- **A teammate's test session.** On a simulated session whose owner is an agent account (`acc_…`, so only a service such as t10-automations creates it), `metadata.draftAuthor` names whose draft of the teammate's configuration its turns read, and `metadata.observer` names a person who may call `session.get`, `session.messages`, `session.tool` and `session.image` and read its `GET /agent` stream, and nothing else. On any other session both are dropped at creation.
- A session with no title, or a blank one, takes `metadata.title` from the first message sent to it: its first non-blank line, trimmed, at most 60 characters with "…", set when the message is admitted. A message of pictures only sets none. `session.create`, `get` and `list` include `empty: true` until anything has been sent, as the contract says.

## Events

agent-pi's events, plus `greeting.delta` on a streamed `session.greet`. Events are kept in SQLite, so `Last-Event-ID` resumes across a restart, except text and thinking deltas, which come from memory; a reply in progress at a crash is run again.

`message.end`'s `text` is the whole message and replaces what streamed of it, because a tenant's check may have changed the answer ([tenant-hooks.md](tenant-hooks.md)); its `source` then names the check. `stopReason: "withdrawn"`, with an empty `text`, takes the message back: a plugin or a check sent it back to the model, and the next answer follows as a new message.

## A failed run

A run that fails says why in words a person can act on, and keeps saying it:

- Its `error` event's `message` is the reason, such as the model service refusing the deployment's API key, a used-up quota, an image the model can't read, a conversation too long for the model, or the model not answering; its `code` names the kind (`KeyRejected`, `QuotaExceeded`, `ImageRefused`, `ContextOverflow`, `Unavailable`, …).
- `session.messages` lists, after that turn's request, an assistant message with empty `text`, `stopReason: "error"` and the reason as `error`. It's stored as a `record` (source `run`), so the model never sees it in a later turn, and the archive leaves it out.
- A model answer carrying `X-Should-Retry: false`, as ai-gateway marks a provider rejecting its key or a used-up quota, is never retried, whatever its status: the run fails at once. Other `408`, `425`, `429`, `5xx` and `529` answers are retried as `durable.retry` says, before any text was shown.

## Errors

A JSON-RPC error `{"jsonrpc": "2.0", "id": …, "error": {"code", "message"}}` with an HTTP status. The codes match agent-pi's.

| Status | JSON-RPC code | Means |
| --- | --- | --- |
| 400 | `-32602` | Invalid params or input, or an `Agent-Name` this path doesn't serve |
| 401 | `-32001` | A missing, invalid or expired token |
| 403 | `-32003` | Not allowed |
| 404 | `-32004` | Unknown, closed or someone else's session, or an unknown method |
| 409 | `-32009` | Busy, or a conflict |
| 421 | `-32021` | Another instance's session. The `agent-instance` header names it |
| 422 | `-32022` | Refused, by a plugin or by a tenant's own check, whose reason is the message |
| 429 | `-32029` | Over a tenant, user or capacity limit. `Retry-After: 1` |
| 503 | `-32603` | Storage or a dependency unavailable. `Retry-After: 1` |

## Docs for coding agents

`POST /docs/mcp` serves this repo's docs for people building on t10, over MCP and with no token, as the workspace's [docs contract](../../contracts/docs/README.md) describes. `agent-ti docs <addr>` serves only that route, for the contract's suite. It speaks `2026-07-28` and the four versions before it, by the workspace's [MCP contract](../../contracts/mcp/README.md).
