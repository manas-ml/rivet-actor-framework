# Rivet Actors PoC

A proof of concept for evaluating [Rivet Actors](https://github.com/rivet-dev/rivet)
(`rivetkit` 3.1.1, TypeScript, local only). It is a small multi-tenant chat app
that uses most of the framework's features. Later phases add experiments that
measure Rivet's claims about durability, concurrency, fan-out and density.

| Phase | Scope | Status |
|---|---|---|
| 1 | Actors, CLI client, tests | **Done** |
| 2 | Data survives sleep, crash recovery, concurrency, scheduling across restarts | Next |
| 3 | Realtime fan-out, density and cold start, developer experience, findings write-up | |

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
| `digestJob` (`src/actors/digest-job.ts`) | `[tenant, roomId, batchId]` | One-shot durable workflow (`load-job → fetch-messages → summarize → deliver → destroy`) that destroys itself when done |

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
     blocks `npm run dev` with `Services failed to start`. Workaround:
     `pkill -f rivet-services`.
   - Rejected actions log `unhandled action promise rejection` warnings even
     when the client handles the `UserError`.
8. **Data survives restarts locally.** Messages and summaries were still there
   after stopping and restarting `npm run dev`.

## Known gaps (on purpose, for now)

- `room.sendMessage` saves the message before handing it to the digest. If
  `digest.ingest` fails, that message is left out of the digest (the failure is
  logged). An outbox table in the room would close the gap.
- Any caller can call `room.publishSummary` and `digest.completeBatch`; actor
  calls are not authenticated in this PoC.
