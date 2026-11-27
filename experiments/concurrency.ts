import { Report } from "./lib/report.ts";
import { ServerHarness } from "./lib/server.ts";

/** Below the per-actor SQLite queue limit (128), so every call can succeed. */
const CALLS = 100;
/** Above it, to see how an actor sheds a burst. */
const BURST = 500;

const errorKey = (reason: unknown) => {
	const e = reason as { group?: string; code?: string; message?: string };
	return e.group && e.code ? `${e.group}.${e.code}` : String(e.message ?? reason);
};

/**
 * Experiment 3: concurrent actions on one actor.
 *
 * 1. Lost updates: CALLS increments at once, for each implementation in the
 *    `lab` actor. Actions interleave at every `await`, so read-then-write
 *    versions lose updates and single-statement / transaction / sync ones don't.
 * 2. Bursts: BURST writes at once exceed the actor's SQLite queue. Every call
 *    must either apply or fail cleanly (no call half-applied).
 * 3. Latency and throughput of one actor.
 */
export async function run(): Promise<Report> {
	const report = new Report("concurrency", "Lost updates, burst limits and throughput on one actor");
	const server = await ServerHarness.create();
	try {
		await server.start();
		const lab = server.client.lab.getOrCreate(["concurrency"]);

		const variants = [
			{ action: "incrementSqlNaive", store: "sql", expectLoss: true },
			{ action: "incrementSqlAtomic", store: "sql", expectLoss: false },
			{ action: "incrementSqlTransaction", store: "sql", expectLoss: false },
			{ action: "incrementVarsNaive", store: "vars", expectLoss: true },
			{ action: "incrementVarsSync", store: "vars", expectLoss: false },
		] as const;

		for (const v of variants) {
			await lab.reset();
			const t0 = performance.now();
			const results = await Promise.allSettled(Array.from({ length: CALLS }, () => lab[v.action]()));
			const ms = performance.now() - t0;
			const failed = results.filter((r) => r.status === "rejected");
			const final = (await lab.getCounts())[v.store];
			const lost = CALLS - failed.length - final;
			report.metric(`${v.action}_lost_of_${CALLS}`, lost);
			report.metric(`${v.action}_ops_per_s`, (CALLS / ms) * 1000);
			if (failed.length > 0) report.note(`${v.action}: ${failed.length} failed (${errorKey(failed[0].reason)})`);
			report.check(
				v.expectLoss ? `${v.action} loses updates (the pitfall is real)` : `${v.action} loses nothing`,
				v.expectLoss ? lost > 0 : lost === 0 && failed.length === 0,
				`${CALLS} calls, final ${final}, lost ${lost}`,
			);
		}

		// Bursts above the queue limit.
		for (const action of ["incrementSqlAtomic", "incrementVarsSync"] as const) {
			await lab.reset();
			const results = await Promise.allSettled(Array.from({ length: BURST }, () => lab[action]()));
			const errors = new Map<string, number>();
			for (const r of results) if (r.status === "rejected") errors.set(errorKey(r.reason), (errors.get(errorKey(r.reason)) ?? 0) + 1);
			const failed = [...errors.values()].reduce((a, b) => a + b, 0);
			const final = (await lab.getCounts())[action === "incrementSqlAtomic" ? "sql" : "vars"];
			report.metric(`burst_${action}_rejected_of_${BURST}`, failed);
			report.note(`burst of ${BURST} ${action}: ${final} applied, rejected: ${JSON.stringify(Object.fromEntries(errors))}`);
			report.check(`burst ${action}: every call applied or rejected, none lost`, final + failed === BURST, `${final} + ${failed}`);
		}

		// Latency and throughput.
		await lab.reset();
		const sequential: number[] = [];
		const t0 = performance.now();
		for (let i = 0; i < 200; i++) {
			const s = performance.now();
			await lab.incrementSqlAtomic();
			sequential.push(performance.now() - s);
		}
		report.metric("sequential_write_ops_per_s", (200 / (performance.now() - t0)) * 1000);
		sequential.sort((a, b) => a - b);
		report.metric("sequential_write_p50_ms", sequential[100]);
		report.metric("sequential_write_p95_ms", sequential[190]);
		const r0 = performance.now();
		for (let i = 0; i < 200; i++) await lab.ping();
		report.metric("sequential_noop_ops_per_s", (200 / (performance.now() - r0)) * 1000);
	} finally {
		await server.shutdown();
	}
	return report;
}
