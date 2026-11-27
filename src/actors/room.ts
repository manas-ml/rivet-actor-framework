import { actor, event, UserError } from "rivetkit";
import { db } from "rivetkit/db";
import { config } from "../config.ts";
import type { Registry } from "../registry.ts";
import type { ChatMessage, Summary } from "../types.ts";
import { lifecycle } from "./lifecycle.ts";

export type RoomConnParams = {
	/** Omit for anonymous, read-only access. */
	username?: string;
};

const life = lifecycle("room");

/**
 * A chat room, one actor per [tenant, roomId].
 *
 * - Message history lives in the room's own SQLite database.
 * - Presence lives in `c.vars` (memory only): it is rebuilt from live
 *   connections, which all close when the actor sleeps.
 * - Each message is checked against the sender's rate limiter, then handed to
 *   the room's digest actor and reported to the tenant's room index.
 */
export const room = actor({
	options: { name: "Chat Room", icon: "comments", sleepTimeout: life.sleepTimeout },
	onWake: life.onWake,
	onSleep: life.onSleep,

	db: db({
		onMigrate: async (db) => {
			await db.execute(`
				CREATE TABLE IF NOT EXISTS messages (
					id INTEGER PRIMARY KEY AUTOINCREMENT,
					sender TEXT NOT NULL,
					text TEXT NOT NULL,
					timestamp INTEGER NOT NULL
				)
			`);
		},
	}),

	createVars: () => ({
		/** connection id -> username */
		online: new Map<string, string>(),
	}),

	events: {
		newMessage: event<ChatMessage>(),
		presence: event<string[]>(),
		summary: event<Summary>(),
	},

	onCreate: async (c) => {
		const [tenant, roomId] = c.key;
		await c.client<Registry>().roomIndex.getOrCreate([tenant]).register(roomId);
	},

	// Runs for `.connect()` and for stateless calls (including other actors'
	// calls), which RivetKit treats as short-lived connections. No params means
	// an anonymous, read-only caller; a username must be valid.
	onBeforeConnect: (_c, params: RoomConnParams | undefined) => {
		if (params?.username === undefined) return;
		const username = params.username.trim();
		if (!username || username.length > 32 || !/^[\w.-]+$/.test(username)) {
			throw new UserError(
				"username must be 1-32 letters, digits, '.', '_' or '-'",
				{ code: "invalid_username" },
			);
		}
	},

	onConnect: (c, conn) => {
		const username = conn.params?.username?.trim();
		if (!username) return;
		c.vars.online.set(conn.id, username);
		c.broadcast("presence", onlineUsers(c.vars.online));
	},

	onDisconnect: (c, conn) => {
		if (c.vars.online.delete(conn.id)) {
			c.broadcast("presence", onlineUsers(c.vars.online));
		}
	},

	actions: {
		/** Sends a message as the caller's username (from connection params). */
		sendMessage: async (c, text: string): Promise<ChatMessage> => {
			const sender = c.conn ? c.vars.online.get(c.conn.id) : undefined;
			if (!sender) {
				throw new UserError("pass a username in the connection params to send messages", {
					code: "not_connected",
				});
			}

			const body = typeof text === "string" ? text.trim() : "";
			const { maxMessageLength } = config();
			if (!body || body.length > maxMessageLength) {
				throw new UserError(`message must be 1-${maxMessageLength} characters`, {
					code: "invalid_message",
				});
			}

			const [tenant, roomId] = c.key;
			const client = c.client<Registry>();

			const limit = await client.rateLimiter.getOrCreate([tenant, sender]).consume();
			if (!limit.allowed) {
				throw new UserError("rate limit exceeded", {
					code: "rate_limited",
					metadata: { resetAt: limit.resetAt },
				});
			}

			const timestamp = Date.now();
			const [{ id }] = await c.db.execute<{ id: number }>(
				"INSERT INTO messages (sender, text, timestamp) VALUES (?, ?, ?) RETURNING id",
				sender,
				body,
				timestamp,
			);
			const message: ChatMessage = { id, sender, text: body, timestamp };
			c.broadcast("newMessage", message);

			// The message is already saved; downstream failures are logged, not
			// returned. (Known gap: a failed ingest leaves that message out of
			// the digest. An outbox table would close it; see README.)
			const results = await Promise.allSettled([
				client.digest.getOrCreate([tenant, roomId]).ingest(message),
				client.roomIndex.getOrCreate([tenant]).recordActivity(roomId, timestamp),
			]);
			for (const result of results) {
				if (result.status === "rejected") {
					c.log.warn({ msg: "post-send step failed", error: String(result.reason) });
				}
			}

			return message;
		},

		/** Newest-last page of history. Pass `beforeId` to page backwards. */
		getHistory: async (
			c,
			opts: { limit?: number; beforeId?: number } = {},
		): Promise<ChatMessage[]> => {
			const limit = Math.min(Math.max(opts.limit ?? 50, 1), 500);
			const rows = await c.db.execute<ChatMessage>(
				`SELECT id, sender, text, timestamp FROM messages
				WHERE id < ? ORDER BY id DESC LIMIT ?`,
				opts.beforeId ?? Number.MAX_SAFE_INTEGER,
				limit,
			);
			return rows.reverse();
		},

		getPresence: (c): string[] => onlineUsers(c.vars.online),

		/** Called by the digest actor when a batch summary is ready. */
		publishSummary: (c, summary: Summary): void => {
			c.broadcast("summary", summary);
		},
	},
});

function onlineUsers(online: Map<string, string>): string[] {
	return [...new Set(online.values())].sort();
}
