import type { FireRow } from "../src/actors/lab.ts";
import { Report } from "./lib/report.ts";
import { ServerHarness, sleep } from "./lib/server.ts";

type Engine = "embedded" | "separate";

/**
 * Experiment 4: scheduled work survives the server being down.
 *
 * - A one-shot `schedule.after` that comes due during downtime: after a machine
 *   crash (node + engine), a node-only crash, and a clean stop.
 * - A recurring `cron.every` with several intervals missed during downtime:
 *   are missed runs caught up, coalesced, or skipped, and does the cadence
 *   come back?
 * - End to end: the digest's flush timer comes due during a crash.
 */
export async function run(): Promise<Report> {
	const report = new Report("scheduling", "Schedules and cron across downtime");
	await oneShot(report, "machine-crash", "embedded", "crash");
	await oneShot(report, "node-crash", "separate", "crash");
	await oneShot(report, "clean-stop", "embedded", "stop");
	await cron(report, "machine-crash", "embedded");
	await cron(report, "node-crash", "separate");
	await digestFlush(report);
	return report;
}

async function oneShot(report: Report, id: string, engine: Engine, how: "crash" | "stop"): Promise<void> {
	console.log(`  -- schedule.after, ${id}`);
	const server = await ServerHarness.create({ engine });
	try {
		await server.start();
		const lab = () => server.client.lab.getOrCreate(["after"]);
		const dueAt = await lab().scheduleAfter(3_000);
		await sleep(300);
		await (how === "crash" ? server.crash() : server.stop());
		await sleep(5_000); // due 2.7 s into the downtime
		const readyMs = await server.start();
		const readyAt = Date.now();
		const rows = await poll(() => lab().getFires(), (r) => r.length >= 1, 60_000);
		await sleep(3_000);
		const fires = await lab().getFires();
		report.check(`[${id}] schedule.after due during downtime fires`, rows.length >= 1);
		report.check(`[${id}] ... exactly once`, fires.length === 1, `${fires.length} fire(s)`);
		report.metric(`after_${id}_restart_to_ready_ms`, readyMs);
		if (fires[0]) {
			report.metric(`after_${id}_late_by_ms`, fires[0].fired_at - dueAt);
			report.metric(`after_${id}_fired_after_ready_ms`, fires[0].fired_at - readyAt);
		}
	} finally {
		await server.shutdown();
	}
}

async function cron(report: Report, id: string, engine: Engine): Promise<void> {
	console.log(`  -- cron.every 5 s, ${id}`);
	const interval = 5_000;
	const server = await ServerHarness.create({ engine });
	try {
		await server.start();
		const lab = () => server.client.lab.getOrCreate(["cron"]);
		await lab().startCron(interval);
		await poll(() => lab().getFires(), (r) => r.length >= 2, 20_000);
		const downAt = Date.now();
		await server.crash();
		await sleep(16_000);
		await server.start();
		const readyAt = Date.now();
		await sleep(35_000);
		await lab().stopCron();
		const fires = (await lab().getFires()).filter((f) => f.kind === "cron");

		const rel = (t: number) => `${((t - downAt) / 1000).toFixed(1)}s`;
		report.note(`[${id}] cron fires (scheduled -> fired, from crash): ${fires.map((f) => `${rel(f.scheduled_at)}->${rel(f.fired_at)}`).join(", ")}; ready at ${rel(readyAt)}`);

		const slotsMissed = fires.length > 0 ? Math.floor((readyAt - downAt) / interval) : 0;
		const missedRuns = fires.filter((f) => f.scheduled_at >= downAt && f.scheduled_at < readyAt);
		const afterReady = fires.filter((f) => f.fired_at >= readyAt);
		const firstAfter = fires.find((f) => f.fired_at >= downAt);
		report.metric(`cron_${id}_slots_in_downtime`, slotsMissed);
		report.metric(`cron_${id}_missed_slots_run`, missedRuns.length);
		if (firstAfter) report.metric(`cron_${id}_first_fire_after_ready_ms`, firstAfter.fired_at - readyAt);
		report.check(`[${id}] missed cron slots are coalesced into one catch-up run`, missedRuns.length === 1, `${missedRuns.length} of ~${slotsMissed} missed slots ran`);

		const onTime = afterReady.filter((f) => f.scheduled_at >= readyAt);
		const gaps = onTime.slice(1).map((f, i) => f.scheduled_at - onTime[i].scheduled_at);
		report.check(
			`[${id}] the ${interval / 1000} s cadence comes back after restart`,
			onTime.length >= 3 && gaps.every((g) => g === interval),
			`${onTime.length} on-schedule fires after restart, gaps ${[...new Set(gaps)].join("/")} ms`,
		);
		const slots = fires.map((f) => f.scheduled_at);
		report.check(`[${id}] no cron slot fires twice`, new Set(slots).size === slots.length);
	} finally {
		await server.shutdown();
	}
}

async function digestFlush(report: Report): Promise<void> {
	console.log("  -- digest flush timer, machine crash");
	const server = await ServerHarness.create({ env: { DIGEST_FLUSH_MS: "3000" } });
	try {
		await server.start();
		const roomKey = ["exp", "flush"];
		const conn = server.client.room.getOrCreate(roomKey, { params: { username: "ada" } }).connect();
		await conn.sendMessage("lonely message");
		await conn.dispose();
		await server.crash();
		await sleep(5_000);
		await server.start();
		const summaries = await poll(() => server.client.digest.getOrCreate(roomKey).getSummaries(), (s) => s.length > 0, 60_000);
		report.check("[digest] flush due during a crash still produces the summary", summaries.length === 1, summaries[0]?.text ?? "none");
	} finally {
		await server.shutdown();
	}
}

async function poll<T>(read: () => Promise<T>, done: (value: T) => boolean, timeoutMs: number): Promise<T> {
	const deadline = Date.now() + timeoutMs;
	for (;;) {
		const value = await read();
		if (done(value) || Date.now() > deadline) return value;
		await sleep(250);
	}
}

export type { FireRow };
