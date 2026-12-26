---
title: "Storage and recovery"
audience: contributor
kind: design
status: current
summary: "agent-ti's storage and recovery, on SQLite or a Postgres store its replicas share: no lost input, resumed runs, reused results, resumable streams."
---

# Storage and recovery

Status: revised 2026-11-29: a Postgres store that replicas share (`storage.kind: postgres`), beside SQLite. This is the part of agent-ti that replaces pi-durable, so it has to give the guarantees agent-pi gets from it: accepted input is never lost, a restarted process continues unfinished runs, a recorded model or tool result is reused rather than repeated, and event streams resume. What the code has today is in the [plan](records/implementation-plan.md#current-code-against-the-design).

## Store

Each agent has its own SQLite file, holding every tenant's sessions of that agent, even when one process serves several agents. One process owns each file, as in agent-pi:

- An exclusive OS lock on `<file>.owner.lock`, released by the OS if the process dies. A second process fails at startup.
- The file records its agent and refuses to open as another.
- Files live in the host file's `storage.dir`, as `<agent>.sqlite`. Adding an agent to a host adds a file; moving an agent to another host moves its file.
- WAL, `synchronous=FULL`, foreign keys, numbered migrations under `crates/agent-ti-store/migrations/sqlite`.
- Short `BEGIN IMMEDIATE` write transactions; no transaction spans a model call, tool call or client stream.
- Each file has one writer. Writes are admitted by count and bytes, so a burst returns 429 instead of growing memory. A storage error [pauses the agent](#when-the-store-fails); new work isn't taken into memory.
- A small read pool next to the single writer, so SSE catch-up and listings don't queue behind writes.

The runtime calls domain operations (`create`, `admit`, `claim`, `prepare`, `record`, `finish`, `cancel`, `events`, …), not SQL, and doesn't know which store is under them: one `AgentStore` runs on SQLite or Postgres through sqlx's `Any` driver, with the same SQL for both (`$n` placeholders, which SQLite reads too). Postgres's schema defines SQLite's `json_valid`, `json_extract` and `json_each` for that SQL, and integers are `BIGINT`. Every operation takes the tenant, agent and user scope; another user's session returns not found.

## Tables

All keyed by `(tenant_id, agent_id, session_id, …)`, with composite foreign keys so a row can't point into another tenant.

| Table | Holds |
|---|---|
| `sessions` | Owner, profile, origin, name, metadata, status, timestamps, next message/event sequence, grant ID, config identity |
| `create_keys` | Idempotent `session.create`: request key, fingerprint, session |
| `commands` | Each accepted input: request key and fingerprint, turn ID, input, status (`queued`, `running`, `completed`, `failed`, `cancelled`, `parked`), cancel flag, attempt, admission order |
| `steps` | Each model call, tool call or hook decision of a command: operation ID, kind, input digest, whether it is an unsafe effect, recorded result |
| `messages` | The transcript: ordered model-visible messages per command. An assistant reply from an `anthropic-messages` model also keeps its thinking blocks (text and signature), under the session's own retention, because Claude needs them back within a turn; they reach no client beyond the thinking events it already got |
| `tasks` | agent-pi's `app.tasks`: a session's background tasks, their status, child, pending inputs, deadlines' clocks and last report |
| `task_messages` | Inputs to a task's child and reports to its parent, each with the request key that dedupes its submission, and how far the supervisor has moved it |
| `session_images` | A prompt's images, base64, by a random `image_id`, with the command that brought them. A user message's payload names them (`images: [{id, mime_type}]`), never their bytes, which join a model request only. Removed with the session |
| `compactions` | pi-durable's compaction entries: a summary of a session's messages before `head`, the first message kept. Model requests start from the newest; messages stay |
| `events` | Client events in order, the source for SSE replay and snapshots |
| `cancel_keys` | Idempotent cancellation |

The matching features add: the session inbox (steers, follow-ups and plugin history writes waiting for a boundary), active tools and loaded skills per session, plugin state per session and plugin, and child runs for sub-agents and background tasks.

Each file also has `store_meta`, which records its agent and, when the host file sets none, the replica's instance ID. `commands` counts restarts in a row without a new step (`stalls`), which is how a crash loop is told apart from progress.

## Admission

1. Authenticate, resolve the session, check size, run `before_prompt`.
2. In one transaction: check the owner and status, deduplicate by request key and fingerprint (same key with a different payload is a conflict), check queue limits, insert the command, user message and `submission` event.
3. Reply "accepted" only after that commit. Wake the scheduler in-process; a periodic scan catches anything missed.

## Runs and steps

The scheduler is in memory and spans every agent's store. It claims the oldest runnable command of the least recently served tenant, one at a time per session, within the process and tenant run limits. Each store keeps its own queue; the round-robin position isn't stored, so fairness starts afresh after a restart. The worker then runs the model/tool loop, and each external call is a step:

1. Commit `prepared` with the call's input and digest.
2. Make the call outside the transaction.
3. Commit the result with its messages and events.

On restart, `running` commands become runnable again with `attempt + 1`, and the worker replays: a step with a recorded result returns it without calling again, and a changed input digest for the same step is an error.

| Interrupted step | After restart |
|---|---|
| Hook decision | Reused if recorded, otherwise run again (hooks must be replay-safe, see [plugins.md](plugins.md)) |
| Model call | Called again; a partial reply already sent is marked aborted and replaced |
| Tool with `replay: "safe"` | Called again |
| Unsafe tool (every MCP tool, and plugin tools by default) | Not called again. Recorded as an `interrupted` tool result and returned to the model, which carries on, as in agent-pi |

A command restarted `durable.restartLimit` times in a row (default 5) without recording a new step is **parked**: its session stays busy and `session.get` shows it, `session.retry` runs it again, and `session.cancel` or `session.interrupt` gives up on it.

This isn't exactly-once execution of external effects; no crash-recovery scheme gives that. Passing the step ID to an MCP server as an idempotency key, where the server supports it, is the way to narrow the gap.

A tool error that the call itself returned (an MCP error, invalid arguments, a denied call, a timeout without a crash) is not a step failure. It's recorded as the tool's result with `isError` and goes back to the model, as in agent-pi.

## Cancellation and interrupt

`session.cancel` and `session.interrupt` set the durable cancel flag and the cancel key in one transaction, then signal the running worker through an in-process cancellation token. The flag matters only after a restart. An interrupt's replacement input is admitted in the same transaction, so a retried interrupt can't cancel its own replacement.

## Events and streaming

Events are written with the state change that causes them and published only after commit. `GET /agent` with `Last-Event-ID` reads events after that sequence; without one, or with an unknown one, the stream starts with a `snapshot` of current state. Snapshot and replay read the same high-water mark, so nothing falls between them.

Text and thinking deltas are the exception. They are published from memory, batched at most every 100 ms or 16 KiB, and never written; the committed `message.end` carries the whole text. They take IDs from the session's event sequence: `<session>:<seq>.<n>` is the `n`th delta after committed event `seq`, so committed events and deltas share one order without deltas being written. Committed events reach the in-memory hub only after their transaction commits, and the hub publishes both kinds in that order. A subscriber catches up from SQLite up to the hub's high-water mark, merged with the deltas still in the ring, then follows the hub.

Deltas are kept in a per-session memory ring (1,024 deltas or 1 MiB); a session nobody follows is forgotten after a minute without events, as agent-pi's hub is. A cursor inside the ring resumes from it; a cursor that names a delta no longer there, or any delta cursor after a restart, gets a `snapshot` whose `partial` is the reply in progress. A committed cursor resumes from SQLite even when older deltas were dropped, since each finished message's `message.end` carries its whole text; only a dropped delta of the reply still in progress forces a snapshot. Each model call is its own message (`<command>:<n>`), ended by a committed `message.end`, so text before a tool call ends cleanly and a cancelled reply ends with the text already sent. Slow subscribers are disconnected and resume from their cursor rather than blocking the worker. Old committed events are pruned after a retention period.

## Retention and backups

Off unless the host file asks ([configuration](configuration.md#retention-and-backups)). Retention works in batches of 100 sessions, so the writer isn't held for long: a session idle past `eventsDays` loses its events and steps, and one closed and idle past `closedSessionsDays` loses everything. Sessions with queued or running work are skipped. `next_event` stays, so a stream can tell its events are gone and start with a snapshot. Backups are `VACUUM INTO` on a reader connection, which gives a consistent copy while writers carry on (copying the file alone while WAL is active is not a backup). Restoring one with pending commands is tested: they run again, as after a crash.

## The session archive

With an `archive` section in the agent file, the store keeps a neutral copy of every top-level session in t10-sessions (the workspace's `contracts/sessions/`). Migration 0013's triggers add a numbered row to `archive_outbox` for each new session, each user or assistant message, each title change and each close, in the same transaction as the change, so a crash between commit and shipping loses nothing. The rows are pointers: the shipper (`src/archive.rs`) builds each record from the session and message they name, drops thinking and tool arguments, adds a tool's short result only from a server marked `resultsVisible`, and waits for that result while its turn runs. It removes rows once the archive answers `stored_through`. Child sessions aren't archived.

The triggers write once `store_meta` has `archive = on`. The first start with an archive sets it after numbering every existing session in one transaction (`session.created`, its messages, `session.closed`), and it stays on, so a store run later without an archive keeps its outbox and ships it when one is back. A row the archive refused, or one it's missing because it was restored, is logged as an error; the lag `GET /v1/runtime` reports keeps it visible.

The lifecycle feed's deletions remove a session whole, children, outbox rows and all, after cancelling its work, and are then confirmed. Its holds are kept in `archive_holds`, and retention below skips any closed session they cover.

## A shared store

With `storage.kind: postgres`, every agent a process runs keeps its own schema, `ti_<agent>`, in one database, and every replica of the pool opens the same schema. So any replica serves any session of its pool, with its full history, and a replica can be removed or lost without losing a conversation. Migrations are under `migrations/postgres`, twins of the SQLite ones, and a test compares the two schemas' columns. The manifest lists `sharedStore`.

- **One writer at a time.** Each write transaction takes the schema's advisory lock (`pg_advisory_xact_lock`) as it begins, so writes stay serialized across replicas exactly as SQLite's `BEGIN IMMEDIATE` serializes them. Quotas, request keys and numbering rely on that. Reads take no lock.
- **Leases.** Each replica registers under its `instanceId` in `replicas` and renews a heartbeat every 5 s. Times come from the database's clock. A command records the replica that admitted it and the one running it. A run whose runner's heartbeat is older than 15 s goes back on the queue, as after a crash, and any replica's scheduler claims it. A command another live replica admitted waits 3 s first, so a run normally happens where its client streams from. A restarted process takes its name over; an old one still alive finds out at its next heartbeat and stops.
- **Fencing.** A claim increments the command's `attempt`, and every write a run makes checks it, so the runner a takeover replaced can't write: its writes fail with `Fenced`, and it ends the run without a terminal write. A replica that couldn't renew for 10 s stops its runs itself before anyone may take them, then queues them again once a heartbeat gets through. An unsafe call that was prepared but has no result isn't repeated, as after a crash.
- **Notices.** A commit that wrote events sends `pg_notify` on the schema's channel inside its transaction, and a cancel names the runs it cancelled. Each replica listens: it reads another replica's events into its own streams, in order, catches the sessions it follows up after a lost connection, and cancels the runs named for it. Text deltas stay on the replica running the turn.
- **The archive.** One replica ships the outbox at a time, holding a session-level advisory lock. Each replica follows its own lifecycle feed; a deletion another already applied is a no-op it still confirms. A replica of a shared store needs no drain.
- **Moving a store.** `agent-ti store copy <host.json> <agent> <file.sqlite>` copies an agent's SQLite file, with its process stopped, into an empty schema in one transaction, keeping every ID.
- **Backups** are the database's, as for every other t10 service; the `backup` setting is for SQLite only.

## When the store fails

The same on SQLite and Postgres. When reading the queue, claiming a command or storing a run's end fails, the agent pauses: `session.create` and `session.prompt` answer 503, `/readyz` answers 503, and nothing new starts. Other agents in the process carry on. Every second it tries a write, its own heartbeat. Once one succeeds:

- commands the store says this process runs, but which it doesn't, go back on the queue: a claim or an ending whose commit's answer was lost;
- the agent admits work again, with no restart.

An answer already made waits in memory and is stored then, without asking the model again. On Postgres that lasts until the lease lapses; after that the run is queued again and replays its recorded steps.

A command whose claim or ending still fails after five tries on a store that otherwise works fails alone, and says so in its conversation, so it can't hold up the others.

One stop is for good: a process that finds its replica name taken by a newer one never takes work again.

## Compaction

As pi-durable: before a run, its context is estimated at 3.5 characters a token. Above `contextWindow - reserveTokens` the run waits for a summary; above that less `backgroundTokens` (32,768) a summary is made in the background for later runs. The cut keeps about `keepRecentTokens` of recent messages and never separates a tool call from its result; the summarizer gets the earlier summary and the messages before the cut as a transcript, with pi-durable's prompt. A summary is placed only if it cuts further than the newest one, so when several are made at once the furthest stays. A provider's context-overflow error compacts and runs the command once more.

Which summary a run starts from is its `context` step, so a replay after a restart rebuilds the same history even if a newer summary was placed meanwhile; the retry after an overflow is a second generation whose step IDs start with `g1:`, so its requests don't meet the first generation's recorded ones.

## Background tasks

Each step the supervisor takes is one transaction, and every message has a request key that names its cause, so a restart repeats nothing: an input settled and its report queued commit together, and a wake is an ordinary command deduped by its key. A report that an interrupt withdraws before it was placed comes back as a note under `<key>:note`. A note is placed only when the session has no work running or queued, checked in the same transaction as the write, so it can't land between a run's input and the request that run makes. Deadlines are stored, so time a process is down counts toward them, as in agent-pi.

## Connections

On Postgres, eight connections per store, shared by reads and writes, plus one listening for notices and, on the replica that ships, one holding the shipping lock. On SQLite, one writer connection and four read-only ones per store. Under WAL, readers don't wait for the writer or each other, and they see every committed transaction. Commits still go one at a time, which is what bounds a store's throughput (see the [measurements](records/validation.md#2026-11-05-step-12-operations)).
