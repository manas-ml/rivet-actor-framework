import { mkdirSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import type { Report } from "./lib/report.ts";

const EXPERIMENTS = {
	"sleep-wake": () => import("./sleep-wake.ts"),
	"crash-recovery": () => import("./crash-recovery.ts"),
	concurrency: () => import("./concurrency.ts"),
	scheduling: () => import("./scheduling.ts"),
	fanout: () => import("./fanout.ts"),
	density: () => import("./density.ts"),
} as const;

type Name = keyof typeof EXPERIMENTS;

const RESULTS = resolve(import.meta.dirname, "../results");

async function main(): Promise<void> {
	const arg = process.argv[2] ?? "all";
	const names = (arg === "all" ? Object.keys(EXPERIMENTS) : arg.split(",")) as Name[];
	for (const name of names) {
		if (!(name in EXPERIMENTS)) {
			console.error(`unknown experiment "${name}"; one of: ${Object.keys(EXPERIMENTS).join(", ")}, all`);
			process.exit(1);
		}
	}

	mkdirSync(RESULTS, { recursive: true });
	const reports: Report[] = [];
	for (const name of names) {
		console.log(`\n== ${name}`);
		const t0 = Date.now();
		let report: Report;
		try {
			report = await (await EXPERIMENTS[name]()).run();
		} catch (error) {
			const { Report } = await import("./lib/report.ts");
			report = new Report(name, name);
			report.check("experiment ran to completion", false, String(error));
		}
		report.metric("duration_s", (Date.now() - t0) / 1000);
		reports.push(report);
		writeFileSync(
			resolve(RESULTS, `${name}.json`),
			`${JSON.stringify({ ...report, pass: report.pass, ranAt: new Date().toISOString() }, null, 2)}\n`,
		);
	}

	console.log("\n== summary");
	for (const r of reports) {
		console.log(`${r.pass ? "PASS" : "FAIL"}  ${r.name}  (${r.checks.filter((c) => c.pass).length}/${r.checks.length} checks)`);
	}
	process.exit(reports.every((r) => r.pass) ? 0 : 1);
}

main();
