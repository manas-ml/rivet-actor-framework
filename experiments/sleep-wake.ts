import { Report, summarizeLatencies } from "./lib/report.ts";
import { ServerHarness, sleep } from "./lib/server.ts";

/**
 * Experiment 1: data survives sleep, and how long a wake takes.
 *
 * Actors sleep after ACTOR_SLEEP_TIMEOUT_MS (1 s here) of no connections and no
 * requests. SQLite data must survive; `c.vars` must not.
 */
export async function run(): Promise<Report> {
	const report = new Report("sleep-wake", "Data survives sleep; wake latency");
	const server = await ServerHarness.create({ env: { ACTOR_SLEEP_TIMEOUT_MS: "1000" } });
	try {
		await server.start();
		const { client } = server;
		const sleptAt = (actor: string, key: string[]) =>
			server.waitForTrace(
				(e) => e.event === "sleep" && e.actor === actor && JSON.stringify(e.key) === JSON.stringify(key),
				20_000,
				`${actor} ${key.join("/")} to sleep`,
			);

		// 1. A room's history survives sleep; presence (c.vars) does not.
		const roomKey = ["exp", "durable"];
		const conn = client.room.getOrCreate(roomKey, { params: { username: "ada" } }).connect();
		for (const text of ["one", "two", "three"]) await conn.sendMessage(text);
		const presenceBefore = await client.room.getOrCreate(roomKey).getPresence();
		const disposedAt = Date.now();
		await conn.dispose();
		const slept = await sleptAt("room", roomKey);
		report.metric("room_sleep_after_disconnect_ms", slept.t - disposedAt);

		const history = await client.room.getOrCreate(roomKey).getHistory();
		report.check(
			"room history survives sleep",
			history.map((m) => m.text).join(",") === "one,two,three",
			`${history.length} messages after wake`,
		);
		const woke = server.trace().filter((e) => e.event === "wake" && e.actor === "room" && e.t > slept.t);
		report.check("the read woke the room", woke.length === 1, `${woke.length} wake event(s) after sleep`);
		report.check(
			"presence (c.vars) is reset by sleep",
			presenceBefore.includes("ada") && (await client.room.getOrCreate(roomKey).getPresence()).length === 0,
			`before: [${presenceBefore}]`,
		);

		// 2. An open connection keeps an actor awake.
		const awakeKey = ["exp", "connected"];
		const held = client.room.getOrCreate(awakeKey, { params: { username: "bob" } }).connect();
		await held.getPresence();
		const heldFrom = Date.now();
		await sleep(4_000);
		const sleptWhileConnected = server
			.trace()
			.some((e) => e.event === "sleep" && e.actor === "room" && e.t > heldFrom && JSON.stringify(e.key) === JSON.stringify(awakeKey));
		report.check("an open connection prevents sleep (4 s = 4x timeout)", !sleptWhileConnected);
		await held.dispose();
		await sleptAt("room", awakeKey);
		report.check("the actor sleeps once the connection closes", true);

		// 3. Latency: create a new actor, wake a sleeping one, call an awake one.
		const n = 30;
		const keys = Array.from({ length: n }, (_, i) => ["lat", String(i)]);
		const create: number[] = [];
		for (const key of keys) {
			const t0 = performance.now();
			await client.lab.getOrCreate(key).ping();
			create.push(performance.now() - t0);
		}
		await Promise.all(keys.map((key) => sleptAt("lab", key)));
		const wake: number[] = [];
		const warm: number[] = [];
		for (const key of keys) {
			const handle = client.lab.getOrCreate(key);
			let t0 = performance.now();
			await handle.ping();
			wake.push(performance.now() - t0);
			t0 = performance.now();
			await handle.ping();
			warm.push(performance.now() - t0);
		}
		summarizeLatencies(report, "create", create);
		summarizeLatencies(report, "wake", wake);
		summarizeLatencies(report, "warm", warm);
		report.note(
			"Latencies are client round trips through the local gateway (HTTP action call), so they include more than the actor start itself.",
		);
		const wakes = server.trace().filter((e) => e.event === "wake" && e.actor === "lab" && e.key && (e.key as string[])[0] === "lat");
		report.check("each sleeping actor woke exactly once more", wakes.length === n * 2, `${wakes.length} wake events for ${n} actors`);
	} finally {
		await server.shutdown();
	}
	return report;
}
