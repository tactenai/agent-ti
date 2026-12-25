---
title: "Tenant hooks"
audience: contributor
kind: design
status: current
summary: "How agent-ti runs a tenant's own checks before a tool call and before a message: order, failures, voice, replays, and what the session keeps."
---

# Tenant hooks

Built by the workspace's OpenSpec change `add-tenant-hooks` (December 2026). A tenant binds a read-only tool on its own connector to a point in the run, and agent-ti follows its answer. The request, the answers and what counts as a failure are the workspace's [`contracts/agent/hooks.md`](../../contracts/agent/hooks.md); its cases run here from `tests/testdata/hooks.json`. How a tenant binds one is t10-agent-control's [`docs/tenant-hooks.md`](../../t10-agent-control/docs/tenant-hooks.md).

`src/tenant_hooks.rs` holds it. It isn't a plugin, because a plugin has no configuration per tenant, no session grant and no connector.

## Turning it on

`tenantConfig.hooks: true` in `agent.json`, which needs `tenantConnectors`. Where its `gatewayUrl` is empty, a deployment with no tool gateway, the agent runs without claiming the capability, and a binding that reaches it all the same counts as unanswered. Otherwise the agent lists the `tenant_hooks` capability, which t10-agent-control needs before a platform admin can let tenants bind hooks.

The bindings come with the tenant's configuration, so they're pinned to a turn with it, a child session uses its parent's, a teammate has its own, and a draft's run in its author's test conversation.

## Order

- **A tool call:** the platform's plugins, the tenant's hooks in order, the plugins again if a hook changed the arguments, the tool's schema, the call. The second pass keeps a tenant's change from undoing a platform rule.
- **A message,** sent, steered or interrupting: the same, before admission. A plugin that replies or rejects ends it first, so what a plugin redacts never leaves t10.

`before_tool_call` covers tools with an owner, in every kind of run: typed, spoken, scheduled, a teammate's and a child session's. The harness's own tools have no owner and no check. Reads the harness makes itself, such as the memory block and a greeting's variables, aren't tool calls. In a call, `before_prompt` runs only bindings with `inCalls`.

## The call

It goes to `ai-gateway-tools` at `/mcp/connector/{id}`, with the session's grant and `X-T10-Hook`. The gateway checks the binding too, and refuses the model a bound tool. agent-ti leaves bound tools out of offers, searches, preloading and context variables.

Each binding has its timeout, and those at one point share 10 seconds. The ones left when it's up count as failures.

## When nobody knows the bindings

Nothing but the harness runs a hook. So when agent-ti has never read a principal's configuration and can't, or can't read a binding in it, calls to owned tools are refused, and people can still chat. A `before_prompt` check isn't guaranteed then. A copy read before, on disk included, is used with no time limit.

## Repeats

- An owned tool is an unsafe step: after a crash it comes back as interrupted and isn't repeated, nor is its hook.
- A `requestId` already admitted asks no hook.
- A crash between a hook's answer and admission asks again, with the same `call_id`.

## What's kept

Each decision but `allow` is a `record` event with `recordType` `hook.decision` and `data` `{hook, binding, decision, reason, ms, on_failure?}`, which the model never reads. `decision` is `failure` when there was no usable answer. A refused message leaves nothing in the session, so it's only in the log, without its text. `GET /metrics` counts and times hooks by agent, hook and outcome.
