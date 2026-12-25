---
title: "Plugins"
audience: contributor
kind: design
status: current
summary: "agent-ti's plugin hooks, following agent-pi's hook list."
---

# Plugins

Status: revised 2026-11-05. The hook list is agent-pi's ([`plugins/types.ts`](../../agent-pi/packages/agent-pi/src/plugins/types.ts), [lifecycle](../../agent-pi/docs/lifecycle.md)). What the code has today is in the [plan](records/implementation-plan.md#current-code-against-the-design).

## Shape

A plugin is a Rust type implementing `Plugin`. Every member has a default that does nothing, as every member of an agent-pi plugin is optional. Plugins are compiled into the binary and registered by name in a `PluginCatalog`; `agent.json` chooses them with `{ "use": "<name>", "options": {...} }`, and hooks run in that order.

```rust
/// Builds a plugin from its `options`, reading any file it needs from the agent's snapshot.
/// An error stops startup, so a misconfigured agent never serves.
pub type Factory = fn(&Value, &Snapshot) -> Result<Arc<dyn Plugin>, String>;

pub trait Plugin: Send + Sync {
    fn name(&self) -> &str;
    fn version(&self) -> &str { env!("CARGO_PKG_VERSION") }
    fn tools(&self) -> Vec<PluginTool> { vec![] }
    // setup, dispose, instructions, authenticate, session_created, session_closed, before_prompt,
    // before_model_request, after_model_response, on_final_answer, before_tool_call,
    // after_tool_call, after_run, map_event, rpc: same pattern
}
```

`crates/agent-ti-plugin-sdk` has the exact signatures.

A product with plugins of its own builds its own binary, and starts the host with them beside the built-in ones (`audit`, `clock`, `guardrails`, `shortcuts`):

```rust
let plugins = PluginCatalog::builtin().with("acme", Acme::build)?;
agent_ti::server::start_with(host, plugins).await
```

A name defined twice is an error there, and a name in `agent.json` that nothing defines stops startup. The shipped binary runs the built-in ones alone. A tenant can't add a plugin: its own checks are [tenant hooks](tenant-hooks.md), which run on the tenant's server.

## Hooks

| Member | When | Can |
|---|---|---|
| `setup(host)` | After services are built, before listening and resuming runs | Read services and the agent's config snapshot (never the filesystem); keep a session handle for background work |
| `dispose()` | Shutdown, reverse order | Close clients |
| `instructions` | Every request | System prompt sections, after the configured ones and before the skill index |
| `tools` | Like MCP tools | In-process tools owned by the plugin; see below |
| `rpc` | `POST /agent` | Extra JSON-RPC methods, scoped to the caller's own session |
| `authenticate` | Each request, after the credential is verified | Map roles, check entitlement, reject. Can't change tenant or user |
| `session_created` / `session_closed` | Session lifecycle | Greet, seed state |
| `before_prompt` | Each input, before admission | `input` rewrite, `activate_tools`, `reply` without the model, `reject` (422) |
| `before_model_request` | Each model request | Messages for this request only; not stored |
| `after_model_response` | Each model response | Observe |
| `on_final_answer` | A final answer, or the text of a turn that ends on a tool | A correction to send back to the model instead of ending. The turn keeps neither the answer nor the correction, and clients get `message.end` with `stopReason: "withdrawn"`. Only `maxToolRounds` limits how often, and the run fails there |
| `before_tool_call` / `after_tool_call` | Around each tool | Block, rewrite arguments, redact results. Arguments are validated again after a rewrite |
| `after_run` | A submission settled | Audit, analytics; never delays the answer |
| `map_event` | Each client event, before it is stored | Change, split or drop events; can't change event IDs, order or terminal events |

A rewritten `input` is what gets stored and what later turns see.

## Tools

A plugin's tool is named `<plugin>:<tool>`, in skills, `alwaysOnTools` and a tenant's tool list, which turns it on and off as any owned tool. Its handler gets a `ToolContext` beside the arguments: the agent, the tenant, the principal, the session, the turn, and a call ID that's the same when the call is repeated. They come from the verified run, never from the model.

The call stays in the process, so the tool gateway doesn't see it: tenant policy, approvals and the gateway's audit don't apply. A tool that changes a business record belongs in an MCP server behind the gateway.

## History and state

As in agent-pi: `history.say(text)`, `history.exchange(input, answer)` and `history.record(type, data)` write to the transcript, committed at once when the session is idle and at the next turn boundary when busy. `session.state` is the plugin's own JSON per session, stored under the plugin's name.

## Replay

Model and tool hooks run inside journaled steps. After a crash a step's recorded result is reused, so a hook in it may run again for a step whose result was never recorded. These hooks get read-only state and `memo(name, compute)`; `memo` records the value the first time and returns it on replay. A side effect in a hook needs its own idempotency key, because `memo` can't close the gap between doing something and recording it. `before_prompt` decisions are recorded with the command, so a retried `requestId` returns the same decision without running the hook again.

A failing security hook (`authenticate`, `before_tool_call`) fails closed. A failing observer (`after_model_response`, `session_created`, `session_closed`) is logged and ignored. Each asynchronous hook has a timeout, `limits.hookTimeoutMs`. `after_run`, `after_tool_call` and `map_event` are synchronous, so they can't be timed out and must not block.

## Library

Memory isn't a plugin: it needs the session's metadata, the turn's grant and a journaled step, so it's built into the runtime ([memory.md](memory.md)).


agent-pi's `agent-pi/plugins` library is the list to port: `guardrails`, `shortcuts` (FAQ answers without the model, from agent-pi's FAQ file format), `clock`, `audit`.

## Plugin identity

A session's logs record each plugin by name and crate version, not a hash of its source, so editing a comment changes nothing a session depends on.
