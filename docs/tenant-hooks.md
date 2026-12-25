---
title: "Tenant hooks"
audience: contributor
kind: design
status: current
summary: "How agent-ti runs a tenant's own checks before a tool call, before a message and on an answer: order, failures, voice, replays, and what the session keeps."
---

# Tenant hooks

Built by the workspace's OpenSpec changes `add-tenant-hooks` and `add-tenant-answer-hooks` (December 2026). A tenant binds a read-only tool on its own connector to a point in the run, and agent-ti follows its answer. The request, the answers and what counts as a failure are the workspace's [`contracts/agent/hooks.md`](../../contracts/agent/hooks.md); its cases run here from `tests/testdata/hooks.json`. How a tenant binds one is t10-agent-control's [`docs/tenant-hooks.md`](../../t10-agent-control/docs/tenant-hooks.md).

`src/tenant_hooks.rs` holds it. It isn't a plugin, because a plugin has no configuration per tenant, no session grant and no connector.

## Turning it on

`tenantConfig.hooks: true` in `agent.json`, which needs `tenantConnectors`. Where its `gatewayUrl` is empty, a deployment with no tool gateway, the agent runs without claiming the capability, and a binding that reaches it all the same counts as unanswered. Otherwise the agent lists the `tenant_hooks` and `tenant_answer_hooks` capabilities, which t10-agent-control needs before a platform admin can let tenants bind hooks, the second for `on_final_answer`. A release that had only the first can't read such a binding, and would refuse the agent's tools.

The bindings come with the tenant's configuration, so they're pinned to a turn with it, a child session uses its parent's, a teammate has its own, and a draft's run in its author's test conversation.

## Order

- **A tool call:** the platform's plugins, the tenant's hooks in order, the plugins again if a hook changed the arguments, the tool's schema, the call. The second pass keeps a tenant's change from undoing a platform rule.
- **A message,** sent, steered or interrupting: the same, before admission. A plugin that replies or rejects ends it first, so what a plugin redacts never leaves t10.

- **An answer:** the plugins, the tenant's hooks in order, the plugins again if a hook wrote the text. A turn that ends on a tool (`endTurnTools`) has its text checked the same way.

`before_tool_call` covers tools with an owner, in every kind of run: typed, spoken, scheduled, a teammate's and a child session's. The harness's own tools have no owner and no check. Reads the harness makes itself, such as the memory block and a greeting's variables, aren't tool calls. In a call, `before_prompt` runs only bindings with `inCalls`, and `on_final_answer` only those with `inCalls` and `hold`. A child session's answer isn't checked: its parent's is.

## Answers

`on_final_answer` (`src/worker.rs`) runs when the model has finished an answer. Four things make it unlike the other two:

- **Holding.** `hold` on any binding that runs in the turn holds the whole turn. No `text.delta`, `thinking.delta` or partial text goes out, and a child session of the turn sends none either. Text beside a tool call has no `message.end`, isn't stored, and isn't read again by the model. When the checks are done, the answer goes out as one `text.delta`, then `message.end`. Acknowledgements keep running: another model call writes them, from the request.
- **Correcting.** Without `hold` the person has read the answer. A replaced or blocked one ends with `message.end` holding the new text for the same `messageId`. One sent back ends with an empty text and `stopReason: "withdrawn"`, and the next is a new message.
- **Sending back.** Two a turn, over all bindings. `revisions_left` is 0 after that, and on the last tool round, where `revise` is a failure. A plugin's corrections don't count, and are limited by `maxToolRounds` as before.
- **What the turn keeps.** The last answer, with `source: "hook:<id>"` when a hook wrote it. Answers sent back and the corrections are read by the model in that turn only. The step journal, which nobody is served, has them as long as the conversation's events, and the model gateway's audit has every reply.

A failure with `block` puts a fixed sentence in the answer's place and completes the run. Failing it would keep only the reason, and the agent would forget what its tools did.

## The call

It goes to `ai-gateway-tools` at `/mcp/connector/{id}`, with the session's grant and `X-T10-Hook`. The gateway checks the binding too, and refuses the model a bound tool. agent-ti leaves bound tools out of offers, searches, preloading and context variables.

Each binding has its timeout, and those at one point share 10 seconds. The ones left when it's up count as failures.

## When nobody knows the bindings

Nothing but the harness runs a hook. So when agent-ti has never read a principal's configuration and can't, or can't read a binding in it, calls to owned tools are refused, and people can still chat. A `before_prompt` or `on_final_answer` check isn't guaranteed then, held or not. A copy read before, on disk included, is used with no time limit.

## Repeats

- An owned tool is an unsafe step: after a crash it comes back as interrupted and isn't repeated, nor is its hook.
- A `requestId` already admitted asks no hook.
- What was decided about an answer is a step of the run (`answer:<n>`), so a run that starts again follows it. A crash before the step is recorded asks again, with the same `call_id`.
- A crash between a hook's answer and admission asks again, with the same `call_id`.

## What's kept

Each decision but `allow` is a `record` event with `recordType` `hook.decision` and `data` `{hook, binding, decision, reason, ms, on_failure?}`, which the model never reads. `decision` is `failure` when there was no usable answer. A refused message leaves nothing in the session, so it's only in the log, without its text. `GET /metrics` counts and times hooks by agent, hook and outcome.
