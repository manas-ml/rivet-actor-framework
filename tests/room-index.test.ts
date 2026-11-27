import { expect, test } from "vitest";
import { setupTest } from "rivetkit/test";
import { registry } from "../src/registry.ts";
import { uniqueTenant } from "./helpers.ts";

test("rooms register on creation and report activity", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const tenant = uniqueTenant();
	const index = client.roomIndex.getOrCreate([tenant]);

	// Creating a room (any call wakes it) registers it.
	await client.room.getOrCreate([tenant, "quiet"]).getHistory();
	const conn = client.room.getOrCreate([tenant, "busy"], { params: { username: "ada" } }).connect();
	await conn.sendMessage("one");
	await conn.sendMessage("two");

	const rooms = await index.listRooms();
	expect(rooms.map((r) => r.roomId)).toEqual(["busy", "quiet"]);
	expect(rooms[0]).toMatchObject({ messageCount: 2 });
	expect(rooms[1]).toMatchObject({ messageCount: 0, lastMessageAt: null });

	await conn.dispose();
});

test("tenants are isolated", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const a = uniqueTenant();
	const b = uniqueTenant();
	await client.room.getOrCreate([a, "lobby"]).getHistory();
	expect(await client.roomIndex.getOrCreate([b]).listRooms()).toEqual([]);
});
