import { execFileSync } from "node:child_process";
import { join } from "node:path";
import { percentile, Report } from "./lib/report.ts";
import { ServerHarness, sleep } from "./lib/server.ts";

const STEPS = [1_000, 2_500, 5_000];
/** Bursts of 100 overload local storage (see the notes); 25 is a polite caller. */
const CONCURRENCY = 25;
const SEQUENTIAL = 200;

type Kind = "lite" | "lab";

/**
 * Experiment 6: memory per actor, and cold start / wake latency at scale.
 *
 * Rivet's claims: about 72 KB of memory per actor, 4.99 ms p99 cold start.
 * - Creates up to 5,000 actors of each kind, awake (sleep timeout 10 min),
 *   and samples server memory (node + engine) as it goes. `lite` has no
 *   database; `lab` opens SQLite.
 * - Times sequential creates of new actors and wakes of sleeping ones, as
 *   client round trips, next to the round trip of a call to an awake actor.
 * - Restarts cleanly so every actor sleeps, and checks sleeping actors cost
 *   no memory.
 */
export async function run(): Promise<Report> {
	const report = new Report("density", "Memory per actor; cold start and wake latency");
	const server = await ServerHarness.create({ env: { ACTOR_SLEEP_TIMEOUT_MS: "600000" } });
	const rss = () => {
		const procs = server.memory();
		const node = procs.find((p) => p.pid === server.pid)?.rssKb ?? 0;
		const total = procs.reduce((a, p) => a + p.rssKb, 0);
		return { nodeKb: node, otherKb: total - node, totalKb: total };
	};
	const retries = new Map<string, number>();
	let gaveUp = 0;
	/**
	 * Calls one actor, retrying when storage sheds load: a new actor whose
	 * startup write is refused is stopped, and the client gets an error it does
	 * not retry by itself. Waits `retry_after_ms` when the error gives one.
	 */
	const call = async (kind: Kind, key: string[]): Promise<void> => {
		for (let attempt = 1; ; attempt++) {
			try {
				await (kind === "lite" ? server.client.lite.getOrCreate(key).ping() : server.client.lab.getOrCreate(key).ping());
				return;
			} catch (error) {
				const e = error as { group?: string; code?: string; message?: string; metadata?: { retry_after_ms?: number } };
				const what = e.group && e.code ? `${e.group}.${e.code}` : String(e.message);
				retries.set(what, (retries.get(what) ?? 0) + 1);
				if (attempt >= 8) {
					gaveUp++;
					return;
				}
				await sleep((e.metadata?.retry_after_ms ?? 100) * attempt);
			}
		}
	};

	try {
		await server.start();
		await sleep(3_000);
		const base = rss();
		report.metric("baseline_node_mb", base.nodeKb / 1024);
		report.metric("baseline_engine_and_services_mb", base.otherKb / 1024);

		// 1. Memory while awake.
		for (const kind of ["lite", "lab"] as const) {
			let created = 0;
			let prev = rss();
			const firstSample = prev;
			const t0 = performance.now();
			for (const target of STEPS) {
				await inParallel(target - created, CONCURRENCY, (i) => call(kind, ["density", String(created + i)]));
				created = target;
				await sleep(2_000);
				const now = rss();
				report.note(
					`${kind} ${target} awake: node ${(now.nodeKb / 1024).toFixed(0)} MB, engine+services ${(now.otherKb / 1024).toFixed(0)} MB`,
				);
				prev = now;
			}
			const seconds = (performance.now() - t0) / 1000;
			report.metric(`${kind}_create_per_s`, created / seconds);
			report.metric(`${kind}_node_kb_per_actor`, (prev.nodeKb - firstSample.nodeKb) / created);
			report.metric(`${kind}_total_kb_per_actor`, (prev.totalKb - firstSample.totalKb) / created);
		}

		// 2. Latency of single calls, no contention.
		const warm: number[] = [];
		const cold: number[] = [];
		for (let i = 0; i < SEQUENTIAL; i++) {
			let t0 = performance.now();
			await call("lab", ["cold", String(i)]);
			cold.push(performance.now() - t0);
			t0 = performance.now();
			await call("lab", ["cold", String(i)]);
			warm.push(performance.now() - t0);
		}
		report.metric("create_new_p50_ms", percentile(cold, 50));
		report.metric("create_new_p99_ms", percentile(cold, 99));
		report.metric("call_awake_p50_ms", percentile(warm, 50));
		report.metric("call_awake_p99_ms", percentile(warm, 99));

		const beforeStop = rss();
		const diskMb = Number(execFileSync("du", ["-sk", join(server.home, ".rivetkit")], { encoding: "utf8" }).split("\t")[0]) / 1024;
		report.metric("disk_mb_for_10k_actors", diskMb);

		// 3. Sleep everything with a clean restart, then wake.
		await server.stop();
		await server.start();
		await sleep(3_000);
		const asleep = rss();
		report.metric("all_asleep_node_mb", asleep.nodeKb / 1024);
		report.check(
			"10,000 sleeping actors cost no node memory",
			asleep.nodeKb < base.nodeKb * 1.25,
			`node ${(asleep.nodeKb / 1024).toFixed(0)} MB asleep vs ${(beforeStop.nodeKb / 1024).toFixed(0)} MB awake, baseline ${(base.nodeKb / 1024).toFixed(0)} MB`,
		);

		const wake: number[] = [];
		const warm2: number[] = [];
		for (let i = 0; i < SEQUENTIAL; i++) {
			let t0 = performance.now();
			await call("lab", ["density", String(i)]);
			wake.push(performance.now() - t0);
			t0 = performance.now();
			await call("lab", ["density", String(i)]);
			warm2.push(performance.now() - t0);
		}
		report.metric("wake_sleeping_p50_ms", percentile(wake, 50));
		report.metric("wake_sleeping_p99_ms", percentile(wake, 99));
		report.metric("wake_minus_awake_p50_ms", percentile(wake, 50) - percentile(warm2, 50));

		const t0 = performance.now();
		await inParallel(2_000, CONCURRENCY, (i) => call("lab", ["density", String(SEQUENTIAL + i)]));
		report.metric("wake_sleeping_per_s", 2_000 / ((performance.now() - t0) / 1000));
		const totalRetries = [...retries.values()].reduce((a, b) => a + b, 0);
		report.metric("retried_calls", totalRetries);
		report.note(`errors retried: ${JSON.stringify(Object.fromEntries(retries))}`);
		report.check("the local engine sustains 25 concurrent creates/wakes (8 attempts each)", gaveUp === 0, `${gaveUp} calls gave up after 8 attempts`);
		report.note("Latencies are client round trips through the local gateway; `call_awake` is the floor that a create or wake adds to.");
	} finally {
		await server.shutdown();
	}
	return report;
}

async function inParallel(count: number, limit: number, fn: (i: number) => Promise<unknown>): Promise<void> {
	let next = 0;
	await Promise.all(
		Array.from({ length: Math.min(limit, count) }, async () => {
			while (next < count) await fn(next++);
		}),
	);
}
