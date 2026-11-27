import { actor } from "rivetkit";
import { db } from "rivetkit/db";
import type { RoomInfo } from "../types.ts";
import { lifecycle } from "./lifecycle.ts";

const life = lifecycle("roomIndex");

/**
 * Coordinator actor, one per tenant: an index of that tenant's rooms.
 * Rooms register themselves on creation and report activity, so listing
 * rooms never has to wake every room actor.
 */
export const roomIndex = actor({
	options: { name: "Room Index", icon: "list", sleepTimeout: life.sleepTimeout },
	onWake: life.onWake,
	onSleep: life.onSleep,

	db: db({
		onMigrate: async (db) => {
			await db.execute(`
				CREATE TABLE IF NOT EXISTS rooms (
					room_id TEXT PRIMARY KEY,
					created_at INTEGER NOT NULL,
					last_message_at INTEGER,
					message_count INTEGER NOT NULL DEFAULT 0
				)
			`);
		},
	}),

	actions: {
		/** Idempotent: re-registering an existing room is a no-op. */
		register: async (c, roomId: string): Promise<void> => {
			await c.db.execute(
				"INSERT OR IGNORE INTO rooms (room_id, created_at) VALUES (?, ?)",
				roomId,
				Date.now(),
			);
		},

		/** Called by a room after each message. */
		recordActivity: async (c, roomId: string, at: number): Promise<void> => {
			await c.db.execute(
				`INSERT INTO rooms (room_id, created_at, last_message_at, message_count)
				VALUES (?1, ?2, ?2, 1)
				ON CONFLICT (room_id) DO UPDATE SET
					last_message_at = MAX(COALESCE(last_message_at, 0), ?2),
					message_count = message_count + 1`,
				roomId,
				at,
			);
		},

		listRooms: async (c): Promise<RoomInfo[]> => {
			return await c.db.execute<RoomInfo>(
				`SELECT room_id AS roomId, created_at AS createdAt,
					last_message_at AS lastMessageAt, message_count AS messageCount
				FROM rooms
				ORDER BY COALESCE(last_message_at, created_at) DESC`,
			);
		},
	},
});
