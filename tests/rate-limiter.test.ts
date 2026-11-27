import { expect, test } from "vitest";
import { setupTest } from "rivetkit/test";
import { registry } from "../src/registry.ts";
import { uniqueTenant } from "./helpers.ts";

// vitest.config.ts sets RATE_LIMIT=5 and RATE_WINDOW_MS=1000.

test("allows RATE_LIMIT hits per window, then rejects", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const limiter = client.rateLimiter.getOrCreate([uniqueTenant(), "ada"]);

	const results = [];
	for (let i = 0; i < 6; i++) results.push(await limiter.consume());
	expect(results.map((r) => r.allowed)).toEqual([true, true, true, true, true, false]);
	expect(results[4].remaining).toBe(0);
});

test("a new window starts after RATE_WINDOW_MS", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const limiter = client.rateLimiter.getOrCreate([uniqueTenant(), "ada"]);
	for (let i = 0; i < 6; i++) await limiter.consume();

	await expect
		.poll(async () => (await limiter.peek()).count, { timeout: 3_000, interval: 100 })
		.toBe(0);
	expect((await limiter.consume()).allowed).toBe(true);
});

test("concurrent hits are all counted (no lost updates)", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const limiter = client.rateLimiter.getOrCreate([uniqueTenant(), "ada"]);

	const results = await Promise.all(Array.from({ length: 50 }, () => limiter.consume()));
	// Assumes all 50 land in one 1 s window, which holds on a local engine.
	expect(results.filter((r) => r.allowed)).toHaveLength(5);
	expect((await limiter.peek()).count).toBe(50);
});

test("the room enforces the sender's limit", async (ctx) => {
	const { client } = await setupTest(ctx, registry);
	const conn = client.room
		.getOrCreate([uniqueTenant(), "general"], { params: { username: "spammer" } })
		.connect();
	for (let i = 0; i < 5; i++) await conn.sendMessage(`msg ${i}`);
	await expect(conn.sendMessage("one too many")).rejects.toMatchObject({ code: "rate_limited" });
	await conn.dispose();
});
