import { actor, type ScheduledFireInfo } from "rivetkit";
import { db } from "rivetkit/db";
import { trace } from "../trace.ts";
import { lifecycle } from "./lifecycle.ts";

const life = lifecycle("lab");

const tick = () => new Promise<void>((resolve) => setImmediate(resolve));

export type FireRow = {
	kind: string;
	scheduled_at: number;
	fired_at: number;
	pid: number;
};

/**
 * Experiment-only actor (not part of the chat app). It holds the deliberately
 * broken and correct versions of the same counter, plus probes that record when
 * scheduled and cron work actually fires, for `experiments/`.
 */
export const lab = actor({
	options: { name: "Lab", icon: "flask", sleepTimeout: life.sleepTimeout },
	onWake: life.onWake,
	onSleep: life.onSleep,

	db: db({
		onMigrate: async (db) => {
			await db.execute(
				"CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY CHECK (id = 1), n INTEGER NOT NULL)",
			);
			await db.execute("INSERT OR IGNORE INTO counter (id, n) VALUES (1, 0)");
			await db.execute(`
				CREATE TABLE IF NOT EXISTS fires (
					seq INTEGER PRIMARY KEY AUTOINCREMENT,
					kind TEXT NOT NULL,
					scheduled_at INTEGER NOT NULL,
					fired_at INTEGER NOT NULL,
					pid INTEGER NOT NULL
				)
			`);
		},
	}),

	createVars: () => ({ n: 0 }),

	actions: {
		// --- Concurrency ---------------------------------------------------

		/** Broken: reads, awaits, then writes back. Concurrent calls overwrite each other. */
		incrementSqlNaive: async (c): Promise<void> => {
			const [{ n }] = await c.db.execute<{ n: number }>("SELECT n FROM counter WHERE id = 1");
			await c.db.execute("UPDATE counter SET n = ? WHERE id = 1", n + 1);
		},

		/** Correct: one statement, so there is no gap to interleave in. */
		incrementSqlAtomic: async (c): Promise<void> => {
			await c.db.execute("UPDATE counter SET n = n + 1 WHERE id = 1");
		},

		/** Correct: read and write in one transaction. */
		incrementSqlTransaction: async (c): Promise<void> => {
			await c.db.transaction(
				async (tx) => {
					const [{ n }] = await tx.execute<{ n: number }>("SELECT n FROM counter WHERE id = 1");
					await tx.execute("UPDATE counter SET n = ? WHERE id = 1", n + 1);
				},
				{ name: "lab-increment" },
			);
		},

		/** Broken: in-memory read-modify-write with an `await` in between. */
		incrementVarsNaive: async (c): Promise<void> => {
			const n = c.vars.n;
			await tick();
			c.vars.n = n + 1;
		},

		/** Correct: no `await` between read and write, so it can't interleave. */
		incrementVarsSync: (c): void => {
			c.vars.n += 1;
		},

		getCounts: async (c): Promise<{ sql: number; vars: number }> => {
			const [{ n }] = await c.db.execute<{ n: number }>("SELECT n FROM counter WHERE id = 1");
			return { sql: n, vars: c.vars.n };
		},

		reset: async (c): Promise<void> => {
			await c.db.execute("UPDATE counter SET n = 0 WHERE id = 1");
			c.vars.n = 0;
		},

		// --- Scheduling ----------------------------------------------------

		/** One-shot: `recordFire("after", dueAt)` runs after `delayMs`. */
		scheduleAfter: async (c, delayMs: number): Promise<number> => {
			const dueAt = Date.now() + delayMs;
			await c.schedule.after(delayMs, "recordFire", "after", dueAt);
			return dueAt;
		},

		/** Recurring: `cronTick` every `intervalMs` (minimum 5,000). */
		startCron: async (c, intervalMs: number): Promise<void> => {
			await c.cron.every({ name: "lab-tick", interval: intervalMs, action: "cronTick" });
		},

		stopCron: async (c): Promise<boolean> => c.cron.delete("lab-tick"),

		recordFire: async (c, kind: string, scheduledAt: number): Promise<void> => {
			trace("fire", { actor: "lab", key: c.key, kind, scheduledAt });
			await c.db.execute(
				"INSERT INTO fires (kind, scheduled_at, fired_at, pid) VALUES (?, ?, ?, ?)",
				kind,
				scheduledAt,
				Date.now(),
				process.pid,
			);
		},

		cronTick: async (c, fire: ScheduledFireInfo): Promise<void> => {
			trace("fire", { actor: "lab", key: c.key, kind: "cron", scheduledAt: fire.scheduledAt });
			await c.db.execute(
				"INSERT INTO fires (kind, scheduled_at, fired_at, pid) VALUES ('cron', ?, ?, ?)",
				fire.scheduledAt,
				Date.now(),
				process.pid,
			);
		},

		getFires: async (c): Promise<FireRow[]> =>
			c.db.execute<FireRow>("SELECT kind, scheduled_at, fired_at, pid FROM fires ORDER BY seq"),

		// --- Sleep ---------------------------------------------------------

		/** Cheap call used to wake the actor and time the round trip. */
		ping: (): number => process.pid,
	},
});

/**
 * Experiment-only: the smallest possible actor (no database, one number in
 * memory), to compare memory per actor against `lab`, which opens SQLite.
 */
export const lite = actor({
	options: { name: "Lite", icon: "feather", sleepTimeout: life.sleepTimeout },
	createVars: () => ({ hits: 0 }),
	actions: {
		ping: (c): number => ++c.vars.hits,
	},
});
