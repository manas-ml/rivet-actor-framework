# Rivet Actors PoC

A proof of concept for evaluating [Rivet Actors](https://github.com/rivet-dev/rivet)
(`rivetkit` 3.1.1, TypeScript, local only). It is a small multi-tenant chat app
that uses most of the framework's features, plus experiments that measure
Rivet's claims about durability, concurrency, fan-out and density.
**Short version: see the [verdict](#verdict).**

| Phase | Scope | Status |
|---|---|---|
| 1 | Actors, CLI client, tests | **Done** |
| 2 | Data survives sleep, crash recovery, concurrency, scheduling across restarts | **Done**, see [Phase 2 results](#phase-2-results) |
| 3 | Realtime fan-out, density and cold start, developer experience, findings write-up | **Done**, see [Phase 3 results](#phase-3-results) and the [verdict](#verdict) |

## Run it

Requires Node.js 22+.

```sh
npm install
npm run dev            # node + local control plane on http://localhost:6420
npm test               # Vitest; each file starts its own registry
npm run check-types
```

In another terminal:

```sh
npm run cli -- chat acme general ada         # interactive; /who, /summaries, /quit
npm run cli -- send acme general bob "hi"    # one message
npm run cli -- history acme general
npm run cli -- summaries acme general
npm run cli -- rooms acme
```

Experiments (each starts its own isolated server and writes `results/<name>.json`):

```sh
npm run exp -- crash-recovery    # or sleep-wake, concurrency, scheduling, fanout, density
npm run exp                      # all six; about 25 minutes, density alone is ~15
```

## Actors

```
client ──connect──▶ room [tenant, room] ──consume──▶ rateLimiter [tenant, user]
                     │  │
                     │  └─recordActivity──▶ roomIndex [tenant]
                     └─ingest──▶ digest [tenant, room] ──create──▶ digestJob [tenant, room, batch]
                                   ▲  │                               │ (workflow)
                                   │  └─publishSummary──▶ room        │
                                   └────────completeBatch─────────────┘
```

| Actor | Key | What it shows |
|---|---|---|
| `room` (`src/actors/room.ts`) | `[tenant, roomId]` | SQLite message history, presence in `c.vars`, typed events (`newMessage`, `presence`, `summary`), connection params and hooks, `UserError` codes |
| `roomIndex` (`src/actors/room-index.ts`) | `[tenant]` | Coordinator pattern: rooms register on `onCreate` and report activity, so listing rooms never wakes them |
| `rateLimiter` (`src/actors/rate-limiter.ts`) | `[tenant, userId]` | Fixed window done in one atomic `UPDATE … RETURNING`, so concurrent calls don't lose updates |
| `digest` (`src/actors/digest.ts`) | `[tenant, roomId]` | A durable job queue in SQLite; batches are cut in a transaction; `c.schedule.after` flushes partial batches; `c.cron.every` retries stuck jobs; idempotent `ingest` and `completeBatch` |
| `digestJob` (`src/actors/digest-job.ts`) | `[tenant, roomId, batchId]` | One-shot durable workflow (`load-job → fetch-messages → summarize → deliver → destroy`) that destroys itself when done; a watchdog cron wakes it so it resumes after a crash (see Phase 2) |
| `lab`, `lite` (`src/actors/lab.ts`) | any | Used only by the experiments: broken and correct counters, probes that record when schedules and cron fire, and a minimal actor with no database |

The summarizer (`src/summarizer.ts`) is a stub that only simulates LLM latency,
so no API key is needed. Settings such as batch size, flush delay and rate limit
are environment variables, listed in `src/config.ts`. `vitest.config.ts` sets
small values so the tests run fast.

## Phase 1 findings

What we learned while building, beyond what the docs say up front:

1. **State moved to SQLite in 3.0.** `c.state` and queues (`c.queue`,
   `handle.send`, `ctx.queue.*` in workflows) are deprecated. Most blog posts and
   many examples still use them. Durable data goes in `c.db`; in-memory data in
   `c.vars`. Here, "send work to an actor" is an action that inserts a row, and
   a drain or workflow processes that row.
2. **Stateless calls are short-lived connections.** `onBeforeConnect` and
   `onConnect` also run for plain `handle.action()` calls, including calls from
   other actors. At first `room.onBeforeConnect` required a username, which
   silently broke `digest → room.publishSummary`. Fix: no params means an
   anonymous, read-only caller. Any auth hook needs to plan for this.
3. **Workflows can't receive messages yet.** Queues were the way to feed a
   running workflow; the docs say a replacement is "coming soon". The
   one-actor-per-job workflow pattern (`digestJob`) avoids the problem and gives
   a clean unit to crash-test in Phase 2.
4. **Interleaving at `await` is real.** Concurrent actions on one actor
   interleave, so every read-modify-write is a single SQL statement or a
   `db.transaction`. A test runs 50 concurrent `consume` calls with no lost
   updates.
5. **Typing across files is weaker.** With actors in separate files and
   `c.client<Registry>()` (a type-only cycle), action return types are inferred
   fine, but `conn.on(...)` event payloads come back as `unknown` in clients.
   Tests cast them. Explicit return types on cross-actor actions avoid the
   circular-inference errors the docs warn about.
6. **Cron intervals must be at least 5 s** (`cron.every`).
7. **Test and dev ergonomics.**
   - `setupTest` starts a real local engine, so tests are integration tests. The
     suite takes about 30 s.
   - Vitest's fake timers don't drive the scheduler, so tests poll.
   - The engine's `rivet-services` process **outlives the Vitest run**. It then
     blocks `npm run dev` with `Services failed to start`. Fixed in Phase 2:
     `tests/isolated-engine.ts` gives the test run its own `HOME` (the engine
     keeps its data in `$HOME/.rivetkit`) and port, and sets
     `RIVET_RUN_SERVICES=0`. Nothing is left running after `npm test`.
   - Rejected actions log `unhandled action promise rejection` warnings even
     when the client handles the `UserError`.
8. **Data survives restarts locally.** Messages and summaries were still there
   after stopping and restarting `npm run dev`.

## Phase 2 results

Four experiments in `experiments/`, run with `npm run exp`. Each one starts its
own server in a child process, with its own engine data (a temporary `HOME`)
and port, and kills or stops it as needed. Actors write trace events to
`$EXPERIMENT_LOG` (`src/trace.ts`), so an experiment can see which steps ran in
which process across a crash. Machine-readable results are in `results/`.

There are two ways to crash (`experiments/lib/server.ts`):
- **Machine crash** (`engine: "embedded"`, as in `npm run dev`): `SIGKILL`
  the node and the engine it spawned.
- **Node crash** (`engine: "separate"`, like production): `rivet-engine`
  runs as its own process (started with the same `RIVET__*` settings RivetKit
  uses locally, including a 7 s node-lost threshold), the node connects to it
  with `RIVET_ENDPOINT`, and only the node is killed.

Numbers are from one machine, local engine, client round trips included, over
the separate runs and one full `npm run exp` run (45/45 checks passed). They
show orders of magnitude, not production performance.

### 1. Sleep and wake (`experiments/sleep-wake.ts`): 6/6 checks pass

- An actor sleeps about 1.0 s after its last connection closes (with
  `sleepTimeout` 1 s). SQLite data survives sleep; `c.vars` (presence) is reset.
- An open connection keeps an actor awake (no sleep in 4x the timeout).
- Client round trip, p50 / p95 over 30 actors: create a new actor
  **22–24 / 31–35 ms**, wake a sleeping one **23–24 / 28–35 ms**, call an awake
  one **7.5 / 10 ms** (ranges cover two runs). So a wake costs about 15 ms more
  than a call to an awake actor.

### 2. Crash recovery (`experiments/crash-recovery.ts`): 19/19 checks pass

A digest job is killed in the middle of its 8 s `summarize` step. Then a new
node starts on the same data, and nothing calls the job.

| Scenario | Restart to ready | Crash to summary |
|---|---|---|
| Node crash, engine keeps running, watchdog 5 s | 2.2 s | ~19 s |
| Machine crash (node + engine), watchdog 5 s | ~18 s | ~20 s |
| Node crash, **no watchdog** (control) | 2.2 s | never: no step ran in the 60 s after restart; one request then finished it in 3.6–4.2 s |

In both recovering scenarios the workflow did exactly what the docs promise:
- completed steps (`load-job`, `fetch-messages`) were not rerun
- the interrupted step (`summarize`) ran once more
- `deliver` and `destroy` ran once
- exactly one summary was saved, and the job actor destroyed itself

**Key finding: Rivet does not restart actors that were running when their node
died.** The engine notices the dead node (7 s threshold locally), ends those
actors' runs, and then waits. An actor comes back only on its next request or
schedule. A durable workflow that nothing calls never resumes. The fix is to
give it a wake source: `digestJob` now installs a watchdog `cron.every` in
`onCreate`, which disappears when the job destroys itself
(`DIGEST_JOB_WATCHDOG_MS`, minimum 5 s). The digest's stuck-batch retry cron is
a second layer. Any long-running workflow in a real app needs the same pattern.

A machine crash also slows the engine's next start: about 18 s, against 2–4 s
after a clean stop or for a fresh engine.

### 3. Concurrency on one actor (`experiments/concurrency.ts`): 7/7 checks pass

| 100 concurrent increments | Lost updates |
|---|---|
| SQL read, `await`, write (`incrementSqlNaive`) | **96–97** |
| Single `UPDATE … SET n = n + 1` | 0 |
| Read + write in `db.transaction` | 0 |
| `c.vars` read, `await`, write (`incrementVarsNaive`) | **84–86** |
| `c.vars` change with no `await` in between | 0 |

- **SQLite queue limit:** 500 concurrent writes to one actor: 134 applied, 366
  rejected with `sqlite.transaction_queue_full`. This also happens without an
  explicit transaction, and the client sees only "An internal error occurred".
  No write was half-applied. The same burst of in-memory updates all succeeds.
  So callers that burst into one actor need backpressure or retries, or the
  writes should be batched.
- **Throughput:** about 160–180 actions/s per actor whether or not the action
  writes to SQLite. That points at the per-actor call path, not SQLite.
  Sequential durable write: p50 9–12 ms, p95 12–16 ms (round trip).

### 4. Scheduling across downtime (`experiments/scheduling.ts`): 13/13 checks pass

- A `schedule.after` that came due while the server was down fired
  **exactly once**, after a machine crash, a node crash and a clean stop. It
  fired soon after the server was back: 0–4 s after ready for a machine crash
  or clean stop, and about 6 s after ready for a node crash (the engine first
  has to declare the old node dead).
- `cron.every` (5 s) with about 3 slots missed during downtime: **the missed
  slots were coalesced into one catch-up run**, then the 5 s cadence came back
  exactly. No slot ran twice. The catch-up run came 0–0.4 s after ready on a
  node crash, but 17–18 s after ready on a machine crash.
- The digest's flush timer, due during a crash, still produced its summary
  after restart.

## Phase 3 results

### 5. Fan-out (`experiments/fanout.ts`): 3/3 checks pass

One room, N anonymous WebSocket listeners, one sender sending 20 messages
100 ms apart. Latency runs from the sender's `sendMessage` call (which includes
the rate-limit check and the SQLite insert) to each listener's event.

| Listeners | Connect all | Latency p50 / p99 | Last listener, p50 / max | Server memory |
|---|---|---|---|---|
| 100 | 0.3 s | 20 / 41 ms | 22 / 41 ms | 258 MB |
| 500 | 1.2 s | 23 / 34 ms | 28 / 35 ms | 343 MB |
| 1,000 | 2.2 s | 27 / 43 ms | 36 / 47 ms | 413 MB |

Every listener got every message, in order. Fan-out cost grows slowly: going
from 100 to 1,000 listeners added about 7 ms at p50, and the server added about
0.17 MB per connection. All listeners ran in one client process, so at 1,000 the
client's own decoding is part of the measurement.

### 6. Density and cold start (`experiments/density.ts`): 1/2 checks pass; **local engine, not representative**

| | Measured locally | Rivet's claim |
|---|---|---|
| Memory per awake actor | node: ~240 KB (no database), node + engine: ~550 KB | 72 KB |
| Memory per sleeping actor | none: 10,000 sleeping actors, node back to 106 MB (baseline 141 MB) | none |
| Create a new actor (client round trip) | p50 49 ms, p99 121 ms; an awake call is p50 14 ms | 4.99 ms p99 cold start |
| Wake a sleeping actor | p50 49 ms, p99 82 ms (about 38 ms over an awake call) | about 12 ms |
| Create / wake throughput | about 13–20 per second | not stated |

The local engine's storage layer could not keep up:
- **Refusals:** at 100 concurrent creates it refused writes
  (`Storage(Overloaded { retry_after_ms: 100, … write_refused })`), so new
  actors' startup writes failed and they were stopped.
- **Errors:** the client got "Actor stopped before accepting the request" or
  `guard.actor_stopped_while_waiting`. Neither carries a retry hint, and the
  client doesn't retry them.
- **Even at 25 concurrent with retries:** 17,875 calls needed a retry and 2,222
  gave up after 8 attempts.
- **The engine's log says why:** a single flush slot, a 256-item keyed-work
  cap, and an "sqlite session capacity reached (4000)" warning logged 46,271
  times while waking actors. It suggests raising `depot.*` settings that the
  docs don't cover.
- **Not the disk:** it does about 2,800 synchronous 4 KB writes per second.

The local engine is sized for development. It can't confirm or refute Rivet's
density and cold-start numbers, which come from Rivet's own
[benchmark](https://github.com/rivet-dev/bench-rivet-actors-vs-durable-objects)
on cloud infrastructure. The lessons for us:
- Repeat this experiment on a self-hosted or Rivet Cloud control plane before
  relying on those numbers.
- Any code that creates or wakes many actors at once needs a concurrency cap
  and retries.
- Memory per awake actor here was 3–8x the claim. The figures came from
  sampling RSS while actors were being created, so they are rough.

## Developer experience

What it was like to build on, from Phases 1–3:

- **Getting started is easy.** It's one npm package and a TypeScript file.
  The local engine comes from npm, with no Docker and no account, and
  `registry.start()` runs everything on port 6420.
- **The programming model is small and fits the problem.** An actor is keys,
  actions, events, SQLite, `c.vars`, schedules, cron and workflows. Each
  chat-app concern mapped onto one of these without fighting the framework.
- **Types are good for actions, weaker elsewhere.** Clients get typed actions
  and return types across actors. Event payloads come back as `unknown` when
  actors live in separate files, and circular calls need explicit return types.
- **The docs lag the code.** 3.0 deprecated `c.state` and queues. Many guides,
  examples and blog posts still use them, including the workflow examples that
  feed workflows through queues, and the replacement for that is still "coming
  soon".
- **Surprises we only found by testing:**
  - plain calls run the connection hooks
  - interrupted workflows don't resume by themselves
  - 128 concurrent SQLite operations is a hard limit per actor
  - storage overload surfaces as a generic "internal error" or
    "actor stopped" error with no retry hint
  - recovery is slow after a crash: 7 s to declare a node dead, plus about
    18 s for the embedded engine to restart after an unclean exit

  None of these is in the docs' quickstarts.
- **Testing is real but slow.** `setupTest` runs a real engine, which is good
  for confidence. The 17 tests take about 30 s, fake timers don't drive the
  scheduler, and isolating the engine took the work in `tests/isolated-engine.ts`.
- **Logs are noisy.** Every handled `UserError` logs an "unhandled action
  promise rejection" warning, and every unnamed SQLite transaction logs a
  warning.
- **Not evaluated:** the inspector and dashboard, OpenTelemetry tracing,
  authentication with JWTs, deploying (Docker, Kubernetes, Rivet Cloud),
  multi-node failover, and upgrades of running actors.

## Verdict

**Rivet Actors are a good fit for per-entity, stateful, realtime backends**
(one actor per room, user, tenant, document or job). This PoC confirmed
locally:
- **Durability:** SQLite data survives sleep, crashes and restarts.
- **Workflows:** a workflow resumes from its last completed step and reruns
  only the step that was cut off.
- **Schedules:** one-off schedules fire exactly once after downtime, and cron
  folds missed runs into one catch-up run.
- **Realtime:** fan-out to 1,000 WebSocket clients took about 27 ms p50, with
  no message lost or out of order.
- **Developer experience:** the model is small, and developers will be
  productive quickly.

Before production, plan for these:

1. **Give every long-running workflow a wake source** (a watchdog cron, as in
   `digestJob`). Rivet won't restart an interrupted actor on its own.
2. **Make every action safe under interleaving.** Use one SQL statement, a
   transaction, or no `await` between a read and its write. Naive code lost
   96 of 100 updates.
3. **Rate-limit and retry at callers.** One actor handles about 160–180
   calls/s locally and rejects more than about 128 queued SQLite operations.
   Creating or waking many actors at once overloads storage, and those errors
   carry no retry hint.
4. **Check density, cold start and failover on real infrastructure.** The
   local engine can't measure them. Its numbers (about 240–550 KB per awake
   actor, 49 ms p50 create, about 15 actors/s) are far from the claims, most
   likely because of its development-sized storage settings.
5. **Expect API churn.** 3.0 deprecated core APIs (state, queues), and the
   replacement for feeding a running workflow isn't out yet. Pin versions
   (`rivetkit` 3.1.1 here).

Suggested next step: run `experiments/` against a self-hosted control plane
(Docker or Kubernetes, with S3) with two nodes. That would measure density,
cold start, the crash and failover timings, and what happens to a running
actor during an upgrade, which a local engine can't show.

## Known gaps (on purpose, for now)

- `room.sendMessage` saves the message before handing it to the digest. If
  `digest.ingest` fails, that message is left out of the digest (the failure is
  logged). An outbox table in the room would close the gap.
- Any caller can call `room.publishSummary` and `digest.completeBatch`; actor
  calls are not authenticated in this PoC.
