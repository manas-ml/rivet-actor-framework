import { actor } from "rivetkit";
import { db } from "rivetkit/db";
import { config } from "../config.ts";
import type { RateLimitResult } from "../types.ts";
import { lifecycle } from "./lifecycle.ts";

const life = lifecycle("rateLimiter");

/**
 * Fixed-window rate limiter, one actor per [tenant, userId].
 *
 * The whole check-and-increment is one SQL statement. Actions run
 * concurrently and interleave at every `await`, so a read-then-write version
 * would lose updates under load (Phase 2 measures exactly that).
 */
export const rateLimiter = actor({
	options: { name: "Rate Limiter", icon: "gauge", sleepTimeout: life.sleepTimeout },
	onWake: life.onWake,
	onSleep: life.onSleep,

	db: db({
		onMigrate: async (db) => {
			await db.execute(`
				CREATE TABLE IF NOT EXISTS bucket (
					id INTEGER PRIMARY KEY CHECK (id = 1),
					window_start INTEGER NOT NULL,
					count INTEGER NOT NULL
				)
			`);
			await db.execute(
				"INSERT OR IGNORE INTO bucket (id, window_start, count) VALUES (1, 0, 0)",
			);
		},
	}),

	actions: {
		/** Records one hit and says whether it is within the limit. */
		consume: async (c): Promise<RateLimitResult> => {
			const { rateLimit, rateWindowMs } = config();
			const now = Date.now();
			// Start a new window if the current one has expired, else count the hit.
			const [row] = await c.db.execute<{ window_start: number; count: number }>(
				`UPDATE bucket SET
					count = CASE WHEN ?1 >= window_start + ?2 THEN 1 ELSE count + 1 END,
					window_start = CASE WHEN ?1 >= window_start + ?2 THEN ?1 ELSE window_start END
				WHERE id = 1
				RETURNING window_start, count`,
				now,
				rateWindowMs,
			);
			return {
				allowed: row.count <= rateLimit,
				remaining: Math.max(0, rateLimit - row.count),
				resetAt: row.window_start + rateWindowMs,
			};
		},

		/** Current window, without counting a hit. */
		peek: async (c): Promise<{ count: number; resetAt: number }> => {
			const [row] = await c.db.execute<{ window_start: number; count: number }>(
				"SELECT window_start, count FROM bucket WHERE id = 1",
			);
			const { rateWindowMs } = config();
			const expired = Date.now() >= row.window_start + rateWindowMs;
			return {
				count: expired ? 0 : row.count,
				resetAt: row.window_start + rateWindowMs,
			};
		},
	},
});
