import { expect, test, vi } from "vitest";
import { setupTest } from "rivetkit/test";
import { registry } from "../src/registry.ts";
import type { ChatMessage } from "../src/types.ts";
import { uniqueTenant } from "./helpers.ts";

test("connected users send messages that are saved and broadcast", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "general"];

	const ada = client.room.getOrCreate(key, { params: { username: "ada" } }).connect();
	const bob = client.room.getOrCreate(key, { params: { username: "bob" } }).connect();
	const received: ChatMessage[] = [];
	bob.on("newMessage", (m) => received.push(m as ChatMessage));

	const sent = await ada.sendMessage("  hello bob  ");
	expect(sent).toMatchObject({ sender: "ada", text: "hello bob" });

	await vi.waitFor(() => expect(received).toEqual([sent]));

	const history = await client.room.getOrCreate(key).getHistory();
	expect(history).toEqual([sent]);

	await ada.dispose();
	await bob.dispose();
});

test("history pages backwards with beforeId", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "paging"];
	const conn = client.room.getOrCreate(key, { params: { username: "ada" } }).connect();
	const sent: ChatMessage[] = [];
	for (const text of ["one", "two", "three", "four"]) sent.push(await conn.sendMessage(text));

	const handle = client.room.getOrCreate(key);
	const latest = await handle.getHistory({ limit: 2 });
	expect(latest.map((m) => m.text)).toEqual(["three", "four"]);
	const older = await handle.getHistory({ limit: 2, beforeId: latest[0].id });
	expect(older.map((m) => m.text)).toEqual(["one", "two"]);

	await conn.dispose();
});

test("presence follows connections", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "presence"];
	const handle = client.room.getOrCreate(key);

	const ada = client.room.getOrCreate(key, { params: { username: "ada" } }).connect();
	const updates: string[][] = [];
	ada.on("presence", (users) => updates.push(users as string[]));

	const bob = client.room.getOrCreate(key, { params: { username: "bob" } }).connect();
	await vi.waitFor(async () => expect(await handle.getPresence()).toEqual(["ada", "bob"]));

	await bob.dispose();
	await vi.waitFor(async () => expect(await handle.getPresence()).toEqual(["ada"]));
	await vi.waitFor(() => expect(updates.at(-1)).toEqual(["ada"]));

	await ada.dispose();
});

test("sending without a connection is rejected", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const handle = client.room.getOrCreate([uniqueTenant(), "stateless"]);
	await expect(handle.sendMessage("hi")).rejects.toMatchObject({ code: "not_connected" });
});

test("empty and oversized messages are rejected", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const conn = client.room
		.getOrCreate([uniqueTenant(), "validation"], { params: { username: "ada" } })
		.connect();
	await expect(conn.sendMessage("   ")).rejects.toMatchObject({ code: "invalid_message" });
	await expect(conn.sendMessage("x".repeat(2_001))).rejects.toMatchObject({
		code: "invalid_message",
	});
	await conn.dispose();
});

test("invalid usernames cannot connect", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const conn = client.room
		.getOrCreate([uniqueTenant(), "auth"], { params: { username: "not allowed!" } })
		.connect();
	await expect(conn.sendMessage("hi")).rejects.toMatchObject({ code: "invalid_username" });
	await conn.dispose();
});
