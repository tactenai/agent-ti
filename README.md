# agent-ti

> **Part of [t10](https://github.com/tactenai/t10)**, the self-hosted platform for AI agents that act for a whole team, each with the permissions of the person who asked. Start there to run everything in about five minutes, and star it if it helps.

A multi-user AI agent server in Rust: many agents in one small process, durable sessions in SQLite or Postgres, streaming answers over one JSON-RPC/SSE endpoint, and tools over MCP.

[![test](https://github.com/tactenai/agent-ti/actions/workflows/test.yml/badge.svg)](https://github.com/tactenai/agent-ti/actions/workflows/test.yml)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
![Rust](https://img.shields.io/badge/Rust-2024-dea584.svg)

## Why agent-ti

- **Small and fast under load.** In a side-by-side load test against its TypeScript sibling [agent-pi](https://github.com/tactenai/agent-pi), same agent and mock model, it used a seventh of agent-pi's memory at 100 users, peaked at twice its throughput, and failed no turns up to 1,600 users ([numbers below](#performance)).
- **Work survives a crash.** Sessions, turns and tool calls are journaled as they happen. The test suite kills the process with SIGKILL mid-model-call and mid-tool-call, and checks that the session resumes, and that a tool not safe to repeat isn't.
- **Many agents per process.** One host file loads several agents, each with its own store, at `/agents/{name}/agent`.
- **A drop-in for agent-pi.** It reads the same `agent.json` (models, profiles, skills, MCP servers, plugins) and speaks the same protocol, so clients and configs move between the two.
- **Built for chat and voice.** Streaming text, speakable `speech` sentences for TTS, steer and interrupt (barge-in), background sub-agents, and images in prompts.

agent-ti is part of [t10](https://github.com/tactenai/t10), a platform for running AI agents for a team, but runs on its own.

## Quick start

You need Docker. This starts agent-ti with three demo agents and a test fixture that plays the model, an MCP tool server and a token issuer, so no model key is needed.

```bash
git clone https://github.com/tactenai/agent-ti && cd agent-ti
docker compose up -d --build            # agent-ti on :28120, the fixture on :28121 (the first build takes a few minutes)
TOKEN=$(curl -s localhost:28121/token | sed 's/.*"token":"\([^"]*\)".*/\1/')
RPC=(-s localhost:28120/agent -H "authorization: Bearer $TOKEN" -H 'content-type: application/json')
SID=$(curl "${RPC[@]}" -d '{"jsonrpc":"2.0","id":1,"method":"session.create","params":{}}' | sed 's/.*"sessionId":"\([^"]*\)".*/\1/')
curl -N "${RPC[@]}" -H 'accept: text/event-stream' \
  -d '{"jsonrpc":"2.0","id":2,"method":"session.prompt","params":{"sessionId":"'$SID'","requestId":"r1","input":"say hello"}}'
```

The answer streams back as `text.delta` events, then `message.end` and the result. The fixture's model repeats what follows "say". For a real model, point `models` in an agent's `agent.json` at any OpenAI-compatible endpoint, and `auth` in the host file at your JWT issuer's JWKS: see [Configuration](docs/configuration.md). The demo agents are in [`deploy/k8s/overlays/smoke/agents/`](deploy/k8s/overlays/smoke/agents/), and the protocol is [agent-pi's](https://github.com/tactenai/agent-pi#protocol).

## Performance

From the [validation record](docs/records/validation.md#load-agent-ti-against-agent-pi), 2026-11-05: `scripts/perf-compare.mjs`, agent-pi's assistant `agent.json` unchanged on both, one process each with its own SQLite file, a mock model (300 ms to first token, then 30 tokens at 20 ms, no tools), client, mocks and runtime on one 16-CPU laptop. Each user takes 3 turns. Read it as a comparison between the two, not as a server's capacity.

| Users | agent-ti turns/s | TTFT p50 / p95 (ms) | Failed | Peak RSS | agent-pi turns/s | TTFT p50 / p95 (ms) | Failed | Peak RSS |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 10 | 10.2 | 335 / 357 | 0 | 26 MiB | 9.5 | 445 / 609 | 0 | 205 MiB |
| 100 | 69.5 | 331 / 398 | 0 | 59 MiB | 48.6 | 601 / 1559 | 0 | 401 MiB |
| 400 | 96.9 | 1648 / 2232 | 0 | 147 MiB | 40.2 | 757 / 13756 | 68 of 1200 | 553 MiB |
| 1600 | 67.8 | 14928 / 19437 | 0 | 459 MiB | 26.3 | 1621 / 15604 | 3347 of 4800 | 672 MiB |

Idle RSS: agent-ti 16.7 MiB, agent-pi 139.9 MiB. The record has every row and what limits throughput.

## What it is

**agent-ti** is a reimplementation of `agent-pi` in Rust. It follows agent-pi's network protocol, `agent.json` schema, plugin hooks, skills and tool loading, and adds several agents per process and its own write-ahead journal in place of pi-durable.

## Documents

Design (the target):

- [Design](docs/design.md): how agent-ti follows agent-pi, where and why it differs
- [Configuration](docs/configuration.md): config sources (local files or a remote API), the host file and agent-pi's `agent.json`
- [API](docs/api.md): what differs from agent-pi's protocol: several agents per process, greeting, and images in prompts (`images`, `session.image`)
- [Plugins](docs/plugins.md): agent-pi's hooks in Rust, replay rules
- [Storage and recovery](docs/storage.md): the SQLite journal that replaces pi-durable

Work and operation:

- [Implementation plan](docs/records/implementation-plan.md): what is built, how the code differs from the design, what to fix, what to port next
- [Deployment](deploy/README.md): Compose and Kubernetes test environments
- [Validation record](docs/records/validation.md): test runs and their results

## Build and verify

Run from this directory with a current Rust toolchain supporting edition 2024:

```sh
cargo build --locked
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo doc --workspace --no-deps --locked
node scripts/test-local.mjs
```

From the parent workspace, run the shared HTTP contract:

```sh
node contracts/agent/conformance.ts agent-ti
```

The local test runs the smoke against a real child process, kills it with SIGKILL during a model call and again during an unsafe tool call, and checks recovery. Kubernetes tests repeat that against the container and PVC:

```sh
docker build -t agent-ti:dev .
./scripts/test-k8s.sh
```

`agent-ti serve <host file>` starts the server, and `agent-ti check <host file>` loads every agent and exits. [`examples/agent-ti.json`](examples/agent-ti.json) runs agent-pi's assistant from the workspace's agent-pi checkout:

```sh
cargo run --locked -- check examples/agent-ti.json
```
