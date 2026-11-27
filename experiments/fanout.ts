import type { ChatMessage } from "../src/types.ts";
import { percentile, Report } from "./lib/report.ts";
import { ServerHarness, sleep } from "./lib/server.ts";

const SIZES = [100, 500, 1_000];
const MESSAGES = 20;

/**
 * Experiment 5: realtime fan-out from one room to many WebSocket clients.
 *
 * N listeners connect to one room anonymously (no username, so joining doesn't
 * broadcast presence to everyone). One named sender sends MESSAGES messages,
 * 100 ms apart. Each listener records when each message arrived. Latency is
 * from the sender's call to each listener's receipt, on one machine's clock.
 *
 * All listeners live in this one client process, so at large N the client
 * itself (decoding N frames) is part of what is measured.
 */
export async function run(): Promise<Report> {
	const report = new Report("fanout", "Broadcast latency to many connected clients");
	const server = await ServerHarness.create({ env: { RATE_LIMIT: "100000" } });
	try {
		await server.start();
		const { client } = server;
		for (const n of SIZES) {
			console.log(`  -- ${n} listeners`);
			const key = ["fanout", String(n)];

			const connectStart = performance.now();
			const listeners: { conn: ReturnType<ReturnType<typeof client.room.getOrCreate>["connect"]>; got: Map<number, number> }[] = [];
			for (let i = 0; i < n; i += 50) {
				const batch = Array.from({ length: Math.min(50, n - i) }, () => {
					const conn = client.room.getOrCreate(key).connect();
					const got = new Map<number, number>();
					conn.on("newMessage", (m) => got.set((m as ChatMessage).id, performance.now()));
					return { conn, got };
				});
				// An action over each connection proves it is open.
				await Promise.all(batch.map((l) => l.conn.getPresence()));
				listeners.push(...batch);
			}
			const connectMs = performance.now() - connectStart;
			report.metric(`n${n}_connect_all_ms`, connectMs);

			const sender = client.room.getOrCreate(key, { params: { username: "sender" } }).connect();
			const sentAt = new Map<number, number>();
			for (let i = 0; i < MESSAGES; i++) {
				const t0 = performance.now();
				const m = await sender.sendMessage(`message ${i}`);
				sentAt.set(m.id, t0);
				await sleep(100);
			}
			// Let stragglers arrive.
			const deadline = Date.now() + 10_000;
			while (Date.now() < deadline && listeners.some((l) => l.got.size < MESSAGES)) await sleep(100);

			const latencies: number[] = [];
			const lastArrival: number[] = [];
			let missing = 0;
			for (const [id, t0] of sentAt) {
				let last = 0;
				for (const l of listeners) {
					const t = l.got.get(id);
					if (t === undefined) {
						missing++;
						continue;
					}
					latencies.push(t - t0);
					last = Math.max(last, t - t0);
				}
				lastArrival.push(last);
			}
			report.metric(`n${n}_latency_p50_ms`, percentile(latencies, 50));
			report.metric(`n${n}_latency_p99_ms`, percentile(latencies, 99));
			report.metric(`n${n}_all_delivered_p50_ms`, percentile(lastArrival, 50));
			report.metric(`n${n}_all_delivered_max_ms`, Math.max(...lastArrival));
			report.check(`[${n}] every listener got every message, in order`, missing === 0 && listeners.every((l) => inOrder(l.got)), `${missing} missing of ${n * MESSAGES}`);

			const memory = server.memory();
			report.metric(`n${n}_server_rss_mb`, memory.reduce((a, p) => a + p.rssKb, 0) / 1024);

			await sender.dispose();
			await Promise.all(listeners.map((l) => l.conn.dispose()));
		}
	} finally {
		await server.shutdown();
	}
	return report;
}

function inOrder(got: Map<number, number>): boolean {
	const byArrival = [...got.entries()].sort((a, b) => a[1] - b[1]).map(([id]) => id);
	return byArrival.every((id, i) => i === 0 || id > byArrival[i - 1]);
}
