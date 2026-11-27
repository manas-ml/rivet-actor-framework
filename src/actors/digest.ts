import { type ActionContextOf, actor } from "rivetkit";
import { db, type RawAccess } from "rivetkit/db";
import { config } from "../config.ts";
import type { Registry } from "../registry.ts";
import { trace } from "../trace.ts";
import type { ChatMessage, Summary } from "../types.ts";
import { lifecycle } from "./lifecycle.ts";

export type DigestStats = {
	unbatched: number;
	running: number;
	done: number;
}

type BatchRow = {
	batch_id: string;
	created_at: number;
	attempts: number;
}

const life = lifecycle("digest");

/**
 * Summarizes a room's messages in batches, one actor per [tenant, roomId].
 *
 * Messages arrive with `ingest` and wait in SQLite until a batch is cut:
 * - right away once `DIGEST_BATCH_SIZE` messages are waiting, or
 * - `DIGEST_FLUSH_MS` after the first waiting message (a one-shot schedule).
 *
 * Each batch is summarized by its own `digestJob` actor, which runs a durable
 * workflow and reports back through `completeBatch`. A cron job re-wakes jobs
 * that have not reported back, so a lost job is retried instead of dropped.
 */
export const digest = actor({
	options: { name: "Digest", icon: "file-lines", sleepTimeout: life.sleepTimeout },
	onWake: life.onWake,
	onSleep: life.onSleep,

	db: db({
		onMigrate: async (db) => {
			await db.execute(`
				CREATE TABLE IF NOT EXISTS pending (
					message_id INTEGER PRIMARY KEY,
					sender TEXT NOT NULL,
					text TEXT NOT NULL,
					timestamp INTEGER NOT NULL,
					batch_id TEXT
				)
			`);
			await db.execute(
				"CREATE INDEX IF NOT EXISTS pending_batch ON pending (batch_id, message_id)",
			);
			await db.execute(`
				CREATE TABLE IF NOT EXISTS batches (
					batch_id TEXT PRIMARY KEY,
					status TEXT NOT NULL CHECK (status IN ('running', 'done')),
					created_at INTEGER NOT NULL,
					attempts INTEGER NOT NULL DEFAULT 1,
					message_count INTEGER NOT NULL,
					first_message_id INTEGER NOT NULL,
					last_message_id INTEGER NOT NULL,
					summary TEXT,
					completed_at INTEGER
				)
			`);
			// One row: whether a flush is already scheduled.
			await db.execute(`
				CREATE TABLE IF NOT EXISTS flush (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					scheduled INTEGER NOT NULL
				)
			`);
			await db.execute("INSERT OR IGNORE INTO flush (id, scheduled) VALUES (1, 0)");
		},
	}),

	onCreate: async (c) => {
		await c.cron.every({
			name: "retry-stuck-batches",
			interval: config().digestRetryIntervalMs,
			action: "retryStuckBatches",
		});
	},

	actions: {
		/** Adds a message. Idempotent on `message.id`. */
		ingest: async (c, message: ChatMessage): Promise<void> => {
			await c.db.execute(
				"INSERT OR IGNORE INTO pending (message_id, sender, text, timestamp) VALUES (?, ?, ?, ?)",
				message.id,
				message.sender,
				message.text,
				message.timestamp,
			);

			const { digestBatchSize, digestFlushMs } = config();
			const started: string[] = [];
			for (;;) {
				const batchId = await cutBatch(c.db, digestBatchSize);
				if (!batchId) break;
				started.push(batchId);
			}
			await Promise.all(started.map((batchId) => startJob(c, batchId)));

			// Schedule one flush for leftover messages, unless one is pending.
			if ((await countUnbatched(c.db)) > 0) {
				const claimed = await c.db.execute(
					"UPDATE flush SET scheduled = 1 WHERE id = 1 AND scheduled = 0 RETURNING id",
				);
				if (claimed.length > 0) {
					trace("flush-scheduled", { actor: "digest", key: c.key, dueAt: Date.now() + digestFlushMs });
					await c.schedule.after(digestFlushMs, "flush");
				}
			}
		},

		/** Cuts batches from whatever is waiting, however few messages. */
		flush: async (c): Promise<number> => {
			trace("flush", { actor: "digest", key: c.key });
			await c.db.execute("UPDATE flush SET scheduled = 0 WHERE id = 1");
			const started: string[] = [];
			for (;;) {
				const batchId = await cutBatch(c.db, 1);
				if (!batchId) break;
				started.push(batchId);
			}
			await Promise.all(started.map((batchId) => startJob(c, batchId)));
			return started.length;
		},

		/** Used by a digest job to load its messages. */
		getBatchMessages: async (c, batchId: string): Promise<ChatMessage[]> => {
			return await c.db.execute<ChatMessage>(
				`SELECT message_id AS id, sender, text, timestamp FROM pending
				WHERE batch_id = ? ORDER BY message_id`,
				batchId,
			);
		},

		/**
		 * Used by a digest job to report its summary. Idempotent: a retried job
		 * returns `false` and does not publish the summary twice.
		 */
		completeBatch: async (c, batchId: string, text: string): Promise<boolean> => {
			const now = Date.now();
			const [row] = await c.db.execute<{
				message_count: number;
				first_message_id: number;
				last_message_id: number;
			}>(
				`UPDATE batches SET status = 'done', summary = ?, completed_at = ?
				WHERE batch_id = ? AND status = 'running'
				RETURNING message_count, first_message_id, last_message_id`,
				text,
				now,
				batchId,
			);
			if (!row) {
				trace("batch-complete-duplicate", { actor: "digest", key: c.key, batchId });
				return false;
			}
			trace("batch-complete", { actor: "digest", key: c.key, batchId });

			// The summary replaces the raw messages; the room keeps the originals.
			await c.db.execute("DELETE FROM pending WHERE batch_id = ?", batchId);

			const summary: Summary = {
				batchId,
				messageCount: row.message_count,
				firstMessageId: row.first_message_id,
				lastMessageId: row.last_message_id,
				text,
				createdAt: now,
			};
			const [tenant, roomId] = c.key;
			try {
				await c.client<Registry>().room.getOrCreate([tenant, roomId]).publishSummary(summary);
			} catch (error) {
				// The summary is saved; only the live notification was missed.
				c.log.warn({ msg: "failed to publish summary", batchId, error: String(error) });
			}
			return true;
		},

		/** Cron action: re-wakes jobs that have not reported back in time. */
		retryStuckBatches: async (c): Promise<number> => {
			trace("retry-cron", { actor: "digest", key: c.key });
			const cutoff = Date.now() - config().digestStuckAfterMs;
			const stuck = await c.db.execute<BatchRow>(
				`UPDATE batches SET attempts = attempts + 1, created_at = ?
				WHERE status = 'running' AND created_at < ?
				RETURNING batch_id, created_at, attempts`,
				Date.now(),
				cutoff,
			);
			for (const batch of stuck) {
				c.log.warn({ msg: "retrying stuck digest batch", batchId: batch.batch_id, attempts: batch.attempts });
				await startJob(c, batch.batch_id);
			}
			return stuck.length;
		},

		getSummaries: async (c, limit = 20): Promise<Summary[]> => {
			const rows = await c.db.execute<Summary>(
				`SELECT batch_id AS batchId, message_count AS messageCount,
					first_message_id AS firstMessageId, last_message_id AS lastMessageId,
					summary AS text, completed_at AS createdAt
				FROM batches WHERE status = 'done'
				ORDER BY completed_at DESC LIMIT ?`,
				Math.min(Math.max(limit, 1), 200),
			);
			return rows;
		},

		getStats: async (c): Promise<DigestStats> => {
			const [row] = await c.db.execute<DigestStats>(
				`SELECT
					(SELECT COUNT(*) FROM pending WHERE batch_id IS NULL) AS unbatched,
					(SELECT COUNT(*) FROM batches WHERE status = 'running') AS running,
					(SELECT COUNT(*) FROM batches WHERE status = 'done') AS done`,
			);
			return row;
		},
	},
});

async function countUnbatched(db: RawAccess): Promise<number> {
	const [{ n }] = await db.execute<{ n: number }>(
		"SELECT COUNT(*) AS n FROM pending WHERE batch_id IS NULL",
	);
	return n;
}

/**
 * Atomically assigns up to `DIGEST_BATCH_SIZE` waiting messages to a new
 * batch, if at least `minSize` are waiting. Returns the batch id, or null.
 * Runs in a transaction so concurrent `ingest` calls never share a message.
 */
async function cutBatch(db: RawAccess, minSize: number): Promise<string | null> {
	const { digestBatchSize } = config();
	return await db.transaction(
		async (tx) => {
			const [{ n }] = await tx.execute<{ n: number }>(
				"SELECT COUNT(*) AS n FROM pending WHERE batch_id IS NULL",
			);
			if (n < minSize || n === 0) return null;

			const batchId = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
			const claimed = await tx.execute<{ message_id: number }>(
				`UPDATE pending SET batch_id = ?
				WHERE message_id IN (
					SELECT message_id FROM pending WHERE batch_id IS NULL
					ORDER BY message_id LIMIT ?
				)
				RETURNING message_id`,
				batchId,
				digestBatchSize,
			);
			const ids = claimed.map((r) => r.message_id);
			trace("batch-cut", { actor: "digest", batchId, size: ids.length });
			await tx.execute(
				`INSERT INTO batches (batch_id, status, created_at, message_count, first_message_id, last_message_id)
				VALUES (?, 'running', ?, ?, ?, ?)`,
				batchId,
				Date.now(),
				ids.length,
				Math.min(...ids),
				Math.max(...ids),
			);
			return batchId;
		},
		{ name: "cut-batch" },
	);
}

/** Creates (or wakes) the job actor for a batch. */
async function startJob(
	c: ActionContextOf<typeof digest>,
	batchId: string,
): Promise<void> {
	const [tenant, roomId] = c.key;
	const client = c.client<Registry>();
	try {
		await client.digestJob
			.getOrCreate([tenant, roomId, batchId], {
				createWithInput: { tenant, roomId, batchId },
			})
			.status();
	} catch (error) {
		// Left as 'running'; the retry cron will try again.
		c.log.warn({ msg: "failed to start digest job", batchId, error: String(error) });
	}
}
