import { expect, test, vi } from "vitest";
import { setupTest } from "rivetkit/test";
import { registry } from "../src/registry.ts";
import type { Summary } from "../src/types.ts";
import { uniqueTenant } from "./helpers.ts";

// vitest.config.ts sets DIGEST_BATCH_SIZE=3 and DIGEST_FLUSH_MS=500.

test("a full batch is summarized by a workflow job and pushed to the room", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "general"];
	const conn = client.room.getOrCreate(key, { params: { username: "ada" } }).connect();
	const summaries: Summary[] = [];
	conn.on("summary", (s) => summaries.push(s as Summary));

	const sent = [];
	for (const text of ["first message", "second one", "third and last"]) {
		sent.push(await conn.sendMessage(text));
	}

	await vi.waitFor(() => expect(summaries).toHaveLength(1), { timeout: 10_000 });
	expect(summaries[0]).toMatchObject({
		messageCount: 3,
		firstMessageId: sent[0].id,
		lastMessageId: sent[2].id,
		text: '3 messages from ada (7 words). Last: "third and last"',
	});

	const digest = client.digest.getOrCreate(key);
	expect(await digest.getSummaries()).toEqual(summaries);
	expect(await digest.getStats()).toEqual({ unbatched: 0, running: 0, done: 1 });

	await conn.dispose();
});

test("a partial batch is flushed by the scheduled timer", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "slow"];
	const conn = client.room.getOrCreate(key, { params: { username: "bob" } }).connect();
	await conn.sendMessage("just one");

	const digest = client.digest.getOrCreate(key);
	expect((await digest.getStats()).unbatched).toBe(1);

	await expect
		.poll(async () => (await digest.getSummaries()).length, { timeout: 10_000, interval: 100 })
		.toBe(1);
	expect((await digest.getSummaries())[0]).toMatchObject({ messageCount: 1 });

	await conn.dispose();
});

test("overflow beyond one batch is split, not lost", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "burst"];
	const digest = client.digest.getOrCreate(key);
	// Ingest directly (bypassing the room's rate limit) and concurrently.
	await Promise.all(
		Array.from({ length: 7 }, (_, i) =>
			digest.ingest({ id: i + 1, sender: "ada", text: `m${i + 1}`, timestamp: Date.now() }),
		),
	);

	await expect
		.poll(async () => (await digest.getStats()).done, { timeout: 10_000, interval: 100 })
		.toBe(3);
	const counts = (await digest.getSummaries()).map((s) => s.messageCount).sort();
	expect(counts).toEqual([1, 3, 3]);
	expect(await digest.getStats()).toEqual({ unbatched: 0, running: 0, done: 3 });
});

test("ingest is idempotent per message id", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const digest = client.digest.getOrCreate([uniqueTenant(), "dupes"]);
	const message = { id: 42, sender: "ada", text: "hi", timestamp: Date.now() };
	await digest.ingest(message);
	await digest.ingest(message);
	expect((await digest.getStats()).unbatched).toBe(1);
});

test("completeBatch only publishes once", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const key = [uniqueTenant(), "once"];
	const digest = client.digest.getOrCreate(key);
	for (let i = 1; i <= 3; i++) {
		await digest.ingest({ id: i, sender: "ada", text: `m${i}`, timestamp: Date.now() });
	}
	await expect
		.poll(async () => (await digest.getStats()).done, { timeout: 10_000, interval: 100 })
		.toBe(1);
	const [summary] = await digest.getSummaries();
	expect(await digest.completeBatch(summary.batchId, "again")).toBe(false);
	expect((await digest.getSummaries())[0].text).toBe(summary.text);
});
