import { Report } from "./lib/report.ts";
import { ServerHarness, sleep } from "./lib/server.ts";

type Scenario = {
	id: string;
	label: string;
	engine: "embedded" | "separate";
	/** The digest job's watchdog cron interval; 0 disables it. */
	watchdogMs: number;
	expectResume: boolean;
};

const SCENARIOS: Scenario[] = [
	{
		id: "node",
		label: "node crash (engine keeps running), watchdog 5 s",
		engine: "separate",
		watchdogMs: 5_000,
		expectResume: true,
	},
	{
		id: "machine",
		label: "machine crash (node + engine), watchdog 5 s",
		engine: "embedded",
		watchdogMs: 5_000,
		expectResume: true,
	},
	{
		id: "nowatchdog",
		label: "node crash, no watchdog (control)",
		engine: "separate",
		watchdogMs: 0,
		expectResume: false,
	},
];

/** How long the control scenario waits to show the job does not resume. */
const NO_RESUME_WAIT_MS = 60_000;

/**
 * Experiment 2: a workflow interrupted by SIGKILL mid-step.
 *
 * The first process runs a slow summarizer (8 s), so the digest job's
 * `summarize` step is still running when the node is killed. The node restarts
 * on the same data with a fast summarizer and nothing calls the job. The
 * digest's retry cron is disabled, so only the job's own watchdog can wake it.
 */
export async function run(): Promise<Report> {
	const report = new Report("crash-recovery", "Workflow resumes after SIGKILL mid-step");
	for (const scenario of SCENARIOS) {
		console.log(`  -- ${scenario.label}`);
		await runScenario(report, scenario);
	}
	return report;
}

async function runScenario(report: Report, s: Scenario): Promise<void> {
	const server = await ServerHarness.create({
		engine: s.engine,
		env: {
			DIGEST_BATCH_SIZE: "3",
			DIGEST_RETRY_INTERVAL_MS: "3600000",
			DIGEST_JOB_WATCHDOG_MS: String(s.watchdogMs),
		},
	});
	const p = (name: string) => `[${s.id}] ${name}`;
	try {
		await server.start({ SUMMARIZER_DELAY_MS: "8000" });
		const firstPid = server.pid;
		const { client } = server;
		const roomKey = ["exp", "crash"];

		const conn = client.room.getOrCreate(roomKey, { params: { username: "ada" } }).connect();
		for (const text of ["alpha", "beta", "gamma"]) await conn.sendMessage(text);
		await conn.dispose();

		const started = await server.waitForTrace(
			(e) => e.event === "step-start" && e.step === "summarize",
			15_000,
			"the summarize step to start",
		);
		const jobKey = started.key as string[];
		await sleep(500);
		const crashedAt = Date.now();
		await server.crash();
		report.check(p("killed while summarize was running"), !server.trace().some((e) => e.event === "step-end" && e.step === "summarize"));

		const readyMs = await server.start({ SUMMARIZER_DELAY_MS: "100" });
		const readyAt = Date.now();
		const secondPid = server.pid;
		report.metric(`${s.id}_restart_to_ready_ms`, readyMs);

		if (!s.expectResume) {
			await sleep(NO_RESUME_WAIT_MS);
			const resumed = server.trace().some((e) => e.event === "step-start" && e.pid === secondPid && JSON.stringify(e.key) === JSON.stringify(jobKey));
			report.check(
				p(`without a wake source the job does not resume (${NO_RESUME_WAIT_MS / 1000} s after restart)`),
				!resumed,
				resumed ? "it resumed" : "no step ran in the new process",
			);
			// Any request wakes it, and then it finishes.
			const t0 = Date.now();
			await client.digestJob.get(jobKey).status();
			await server.waitForTrace((e) => e.event === "step-end" && e.step === "destroy", 30_000, "the job to finish");
			report.metric(`${s.id}_poke_to_done_ms`, Date.now() - t0);
			report.check(p("a single request wakes it and the workflow finishes"), true);
			return;
		}

		// No client call: only the watchdog can wake the job.
		const resumedAt = await server.waitForTrace(
			(e) => e.event === "wake" && e.actor === "digestJob" && e.pid === secondPid,
			90_000,
			"the job to wake in the new process",
		);
		await server.waitForTrace((e) => e.event === "step-end" && e.step === "destroy", 30_000, "the job to finish");
		const done = server.trace().find((e) => e.event === "batch-complete");
		report.metric(`${s.id}_ready_to_job_wake_ms`, resumedAt.t - readyAt);
		report.metric(`${s.id}_crash_to_summary_ms`, (done?.t ?? Number.NaN) - crashedAt);

		const steps = server.trace().filter((e) => e.event === "step-start" && JSON.stringify(e.key) === JSON.stringify(jobKey));
		const ran = (step: string, pid: number | undefined) => steps.filter((e) => e.step === step && e.pid === pid).length;
		const names = ["load-job", "fetch-messages", "summarize", "deliver", "destroy"];
		report.note(`[${s.id}] step runs before/after crash: ${names.map((n) => `${n} ${ran(n, firstPid)}/${ran(n, secondPid)}`).join(", ")}`);

		report.check(p("completed steps are not rerun"), ran("load-job", secondPid) === 0 && ran("fetch-messages", secondPid) === 0);
		report.check(p("the interrupted step reruns once"), ran("summarize", firstPid) === 1 && ran("summarize", secondPid) === 1);
		report.check(p("later steps run once, in the new process"), ran("deliver", secondPid) === 1 && ran("destroy", secondPid) === 1);
		report.check(p("no duplicate completion"), !server.trace().some((e) => e.event === "batch-complete-duplicate"));

		const summaries = await client.digest.getOrCreate(roomKey).getSummaries();
		report.check(p("exactly one summary was saved"), summaries.length === 1, summaries[0]?.text ?? "none");
		const history = await client.room.getOrCreate(roomKey).getHistory();
		report.check(p("room history survived the crash"), history.length === 3);

		let code = "";
		try {
			await client.digestJob.get(jobKey).status();
			code = "still exists";
		} catch (error) {
			const e = error as { group?: string; code?: string };
			code = `${e.group}.${e.code}`;
		}
		report.check(p("the job actor destroyed itself (and its watchdog with it)"), code.includes("not_found"), code);
	} finally {
		await server.shutdown();
	}
}
