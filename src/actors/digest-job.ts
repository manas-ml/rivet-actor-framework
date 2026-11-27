import { actor } from "rivetkit";
import { db } from "rivetkit/db";
import { workflow } from "rivetkit/workflow";
import { config } from "../config.ts";
import type { Registry } from "../registry.ts";
import { summarize } from "../summarizer.ts";
import { trace } from "../trace.ts";
import { lifecycle } from "./lifecycle.ts";

export interface DigestJobInput {
	tenant: string;
	roomId: string;
	batchId: string;
}

const life = lifecycle("digestJob");

/**
 * One-shot job, one actor per [tenant, roomId, batchId]: summarizes one batch.
 *
 * `run` is a durable workflow. Each completed step is recorded, so if the
 * process crashes mid-job the workflow resumes after the last completed step
 * instead of starting over (Phase 2 tests this by killing the node). The step
 * that was running when it crashed runs again, so every step is idempotent.
 *
 * Rivet does not restart an actor that was running on a node that died: it
 * wakes it on the next request or schedule. So the job installs a watchdog
 * cron that wakes it until it destroys itself (which removes the cron).
 */
export const digestJob = actor({
	options: { name: "Digest Job", icon: "gears", sleepTimeout: life.sleepTimeout },
	onWake: life.onWake,
	onSleep: life.onSleep,

	db: db({
		onMigrate: async (db) => {
			await db.execute(`
				CREATE TABLE IF NOT EXISTS job (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					tenant TEXT NOT NULL,
					room_id TEXT NOT NULL,
					batch_id TEXT NOT NULL,
					phase TEXT NOT NULL
				)
			`);
		},
	}),

	onCreate: async (c, input: DigestJobInput) => {
		await c.db.execute(
			"INSERT INTO job (id, tenant, room_id, batch_id, phase) VALUES (1, ?, ?, ?, 'created')",
			input.tenant,
			input.roomId,
			input.batchId,
		);
		const { digestJobWatchdogMs } = config();
		if (digestJobWatchdogMs > 0) {
			await c.cron.every({ name: "watchdog", interval: digestJobWatchdogMs, action: "status" });
		}
	},

	run: workflow(async (ctx) => {
		// Every step body is wrapped in `traced`, so experiments can count how
		// often each step ran and in which process (see src/trace.ts).
		const key = ctx.key;
		const job = await ctx.step("load-job", traced(key, "load-job", async (step) => {
			const [row] = await step.db.execute<{ tenant: string; room_id: string; batch_id: string }>(
				"SELECT tenant, room_id, batch_id FROM job WHERE id = 1",
			);
			return { tenant: row.tenant, roomId: row.room_id, batchId: row.batch_id };
		}));

		const messages = await ctx.step("fetch-messages", traced(key, "fetch-messages", async (step) => {
			await setPhase(step.db, "fetching");
			return await step
				.client<Registry>()
				.digest.getOrCreate([job.tenant, job.roomId])
				.getBatchMessages(job.batchId);
		}));

		const summary = await ctx.step("summarize", traced(key, "summarize", async (step) => {
			await setPhase(step.db, "summarizing");
			return await summarize(messages);
		}));

		await ctx.step("deliver", traced(key, "deliver", async (step) => {
			await setPhase(step.db, "delivering");
			await step
				.client<Registry>()
				.digest.getOrCreate([job.tenant, job.roomId])
				.completeBatch(job.batchId, summary);
		}));

		await ctx.step("destroy", traced(key, "destroy", async (step) => {
			step.destroy();
		}));
	}),

	actions: {
		/** Lets the digest create or wake this job; also handy for debugging. */
		status: async (c): Promise<string> => {
			const [row] = await c.db.execute<{ phase: string }>("SELECT phase FROM job WHERE id = 1");
			return row?.phase ?? "unknown";
		},
	},
});

/** Wraps a step body with step-start / step-end (or step-error) trace events. */
function traced<S, T>(key: string[], step: string, run: (s: S) => Promise<T>): (s: S) => Promise<T> {
	return async (s) => {
		trace("step-start", { actor: "digestJob", key, step });
		try {
			const result = await run(s);
			trace("step-end", { actor: "digestJob", key, step });
			return result;
		} catch (error) {
			trace("step-error", { actor: "digestJob", key, step, error: String(error) });
			throw error;
		}
	};
}

async function setPhase(
	db: { execute: (sql: string, ...args: unknown[]) => Promise<unknown> },
	phase: string,
): Promise<void> {
	await db.execute("UPDATE job SET phase = ? WHERE id = 1", phase);
}
