import { type ChildProcess, spawn, spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { closeSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, writeFileSync } from "node:fs";
import { getEnginePath } from "@rivetkit/engine-cli";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { createClient } from "rivetkit/client";
import type { Registry } from "../../src/registry.ts";
import type { TraceEvent } from "../../src/trace.ts";

const ROOT = resolve(import.meta.dirname, "../..");

export type HarnessOptions = {
	/** Env vars for every start of the node. */
	env?: Record<string, string>;
	/**
	 * "embedded" (default): the node spawns its own local engine, as in
	 * `npm run dev`, so `crash()` kills node and engine together, like a
	 * machine dying.
	 * "separate": the engine runs as its own long-lived process and the node
	 * connects to it with RIVET_ENDPOINT, like production, so `crash()` kills
	 * only the node and the engine has to notice it is gone.
	 */
	engine?: "embedded" | "separate";
};

/**
 * A PoC server (`src/server.ts`) in its own process, with its own engine data
 * (a temporary HOME) and port, so experiments never touch `~/.rivetkit`.
 * `start()` after `crash()` brings the node back on the same data.
 */
export class ServerHarness {
	readonly home: string;
	readonly logPath: string;
	readonly tracePath: string;
	readonly port: number;
	readonly endpoint: string;
	readonly client;
	private child?: ChildProcess;
	private env: Record<string, string>;
	private starts = 0;
	private readonly mode: "embedded" | "separate";
	private engine?: ChildProcess;
	private readonly token = randomBytes(24).toString("hex");

	private constructor(port: number, options: HarnessOptions) {
		this.home = mkdtempSync(join(tmpdir(), "rivet-exp-"));
		this.logPath = join(this.home, "server.log");
		this.tracePath = join(this.home, "trace.jsonl");
		this.port = port;
		this.endpoint = `http://127.0.0.1:${port}`;
		this.env = options.env ?? {};
		this.mode = options.engine ?? "embedded";
		this.client = createClient<Registry>({
			endpoint: this.endpoint,
			disableMetadataLookup: true,
			...(this.mode === "separate" ? { token: this.token } : {}),
		});
	}

	static async create(options: HarnessOptions = {}): Promise<ServerHarness> {
		return new ServerHarness(await freePort(), options);
	}

	get pid(): number | undefined {
		return this.child?.pid;
	}

	/** Starts the server and waits until an action round-trips. Returns ms to ready. */
	async start(extraEnv: Record<string, string> = {}): Promise<number> {
		if (this.child) throw new Error("already running");
		const t0 = Date.now();
		if (this.mode === "separate" && !this.engine) await this.startEngine();
		const out = openSync(this.logPath, "a");
		this.child = spawn(process.execPath, ["--import", "tsx", "src/server.ts"], {
			cwd: ROOT,
			detached: true, // own process group, so crash() can kill everything
			stdio: ["ignore", out, out],
			env: {
				...process.env,
				HOME: this.home,
				RIVET_RUN_ENGINE_PORT: String(this.port),
				EXPERIMENT_LOG: this.tracePath,
				...(this.mode === "separate"
					? { RIVET_ENDPOINT: this.endpoint, RIVET_TOKEN: this.token, RIVET_RUN_SERVICES: "0" }
					: {}),
				...this.env,
				...extraEnv,
			},
		});
		closeSync(out);
		this.starts++;
		const child = this.child;
		let exited = false;
		child.once("exit", () => {
			exited = true;
		});
		const deadline = Date.now() + 60_000;
		for (;;) {
			if (exited) throw new Error(`server exited during start; see ${this.logPath}`);
			if (Date.now() > deadline) throw new Error(`server not ready after 60 s; see ${this.logPath}`);
			try {
				// A fresh key each start, so readiness measures the engine coming
				// up, not the recovery of an actor that lived in the old process.
				await withTimeout(this.client.lab.getOrCreate(["__ready__", String(this.starts), String(t0)]).ping(), 2_000);
				return Date.now() - t0;
			} catch {
				await sleep(200);
			}
		}
	}

	/** SIGKILL the server and its engine processes, with no chance to clean up. */
	async crash(): Promise<void> {
		await this.kill("SIGKILL");
	}

	/** SIGTERM, so actors get their normal sleep sequence. Falls back to SIGKILL. */
	async stop(timeoutMs = 30_000): Promise<void> {
		await this.kill("SIGTERM", timeoutMs);
	}

	/** Stops the node and, in "separate" mode, the engine. */
	async shutdown(): Promise<void> {
		await this.stop();
		const engine = this.engine;
		this.engine = undefined;
		if (engine?.pid) {
			signalAll(-engine.pid, [engine.pid], "SIGTERM");
			const deadline = Date.now() + 15_000;
			while (alive(engine.pid) && Date.now() < deadline) await sleep(100);
			signalAll(-engine.pid, [engine.pid], "SIGKILL");
		}
	}

	/**
	 * Runs rivet-engine the way RivetKit spawns it for local development
	 * (same RIVET__* settings, including a 7 s node-lost threshold), but as a
	 * process of its own with a generated admin token.
	 */
	private async startEngine(): Promise<void> {
		const dir = join(this.home, ".rivetkit/var/engine");
		for (const sub of ["depot/log", "depot/objects"]) mkdirSync(join(dir, sub), { recursive: true });
		const configPath = join(dir, "config.json");
		writeFileSync(
			configPath,
			JSON.stringify({
				topology: {
					datacenter_label: 1,
					datacenters: {
						default: {
							datacenter_label: 1,
							is_leader: true,
							peer_url: `http://127.0.0.1:${this.port + 1}`,
							public_url: `http://127.0.0.1:${this.port}/`,
						},
					},
				},
			}),
		);
		const out = openSync(join(this.home, "engine.log"), "a");
		this.engine = spawn(getEnginePath(), ["--config", configPath], {
			detached: true,
			stdio: ["ignore", out, out],
			env: {
				PATH: process.env.PATH ?? "",
				HOME: this.home,
				RIVET__API_PEER__HOST: "127.0.0.1",
				RIVET__API_PEER__PORT: String(this.port + 1),
				RIVET__AUTH__ADMIN_TOKEN: this.token,
				RIVET__GUARD__HOST: "127.0.0.1",
				RIVET__GUARD__PORT: String(this.port),
				RIVET__METRICS__HOST: "127.0.0.1",
				RIVET__METRICS__PORT: String(this.port + 10),
				RIVET__OBJECT_STORAGE__PRIMARY__FILE_SYSTEM__PATH: join(dir, "depot/objects"),
				RIVET__PEGBOARD__NODE_LOST_THRESHOLD: "7000",
				RIVET__RUNTIME__FORCE_SHUTDOWN_DURATION: "10",
				RIVET__RUNTIME__GUARD_SHUTDOWN_DURATION: "1",
				RIVET__RUNTIME__WORKER_SHUTDOWN_DURATION: "1",
				RIVET__STORAGE__AUTO_PROVISION_PARTITIONS: "1",
				RIVET__STORAGE__BALANCING__ENABLED: "false",
				RIVET__STORAGE__COLD_STORE__DISK_CACHE_BYTES: "0",
				RIVET__STORAGE__LOG_DIRECTORY: join(dir, "depot/log"),
				RIVET__STORAGE__LOG_SHARD__MAX_DISK_BYTES: "4294967296",
				RIVET__STORAGE__STOP_TEARDOWN_MS: "2000",
				RIVET__STORAGE__STOP_TIMEOUT_MS: "6000",
				RIVET__STORAGE__WRITE_TO_COLD_AFTER_MS: "5000",
			},
		});
		closeSync(out);
		const deadline = Date.now() + 60_000;
		while (await isFree(this.port)) {
			if (this.engine.exitCode !== null) throw new Error(`engine exited; see ${join(this.home, "engine.log")}`);
			if (Date.now() > deadline) throw new Error("engine did not start within 60 s");
			await sleep(100);
		}
	}

	async restart(extraEnv: Record<string, string> = {}): Promise<number> {
		await this.crash();
		return this.start(extraEnv);
	}

	/**
	 * Resident memory of the node process and everything it spawned (the
	 * embedded engine, services), plus the separate engine if there is one.
	 */
	memory(): { pid: number; name: string; rssKb: number }[] {
		const roots = [this.child?.pid, this.engine?.pid].filter((p): p is number => p !== undefined);
		const pids = [...new Set(roots.flatMap((pid) => [pid, ...descendants(pid)]))];
		return pids.flatMap((pid) => {
			try {
				const status = readFileSync(`/proc/${pid}/status`, "utf8");
				const name = /^Name:\s+(.+)$/m.exec(status)?.[1] ?? "?";
				const rssKb = Number(/^VmRSS:\s+(\d+)/m.exec(status)?.[1] ?? 0);
				return [{ pid, name, rssKb }];
			} catch {
				return [];
			}
		});
	}

	/** Every trace event written so far (from every process of this harness). */
	trace(): TraceEvent[] {
		if (!existsSync(this.tracePath)) return [];
		return readFileSync(this.tracePath, "utf8")
			.split("\n")
			.filter(Boolean)
			.map((line) => JSON.parse(line) as TraceEvent);
	}

	/** Polls the trace until `predicate` matches an event, or throws. */
	async waitForTrace(
		predicate: (e: TraceEvent) => boolean,
		timeoutMs: number,
		what = "trace event",
	): Promise<TraceEvent> {
		const deadline = Date.now() + timeoutMs;
		for (;;) {
			const hit = this.trace().find(predicate);
			if (hit) return hit;
			if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs} ms waiting for ${what}`);
			await sleep(50);
		}
	}

	private async kill(signal: NodeJS.Signals, timeoutMs = 10_000): Promise<void> {
		const child = this.child;
		if (!child?.pid) return;
		this.child = undefined;
		const pids = [child.pid, ...descendants(child.pid)];
		const exited = new Promise<void>((resolve) => {
			if (child.exitCode !== null || child.signalCode !== null) resolve();
			else child.once("exit", () => resolve());
		});
		signalAll(-child.pid, pids, signal);
		const deadline = Date.now() + timeoutMs;
		while (pids.some(alive)) {
			if (Date.now() > deadline) {
				signalAll(-child.pid, pids, "SIGKILL");
				break;
			}
			await sleep(50);
		}
		await exited;
		// The embedded engine also listens on ports above `port`; wait for the main one to free up.
		if (this.mode === "embedded") while (!(await isFree(this.port))) await sleep(100);
	}
}

function descendants(pid: number): number[] {
	const direct = spawnSync("pgrep", ["-P", String(pid)], { encoding: "utf8" })
		.stdout.split("\n")
		.filter(Boolean)
		.map(Number);
	return direct.flatMap((child) => [child, ...descendants(child)]);
}

function signalAll(group: number, pids: number[], signal: NodeJS.Signals): void {
	for (const target of [group, ...pids]) {
		try {
			process.kill(target, signal);
		} catch {
			// Already gone.
		}
	}
}

function alive(pid: number): boolean {
	try {
		process.kill(pid, 0);
		return true;
	} catch {
		return false;
	}
}

/** A free port with room above it, because the engine also listens on the next ports. */
async function freePort(): Promise<number> {
	for (;;) {
		const port = 20_000 + Math.floor(Math.random() * 400) * 100;
		if ((await isFree(port)) && (await isFree(port + 1)) && (await isFree(port + 2))) return port;
	}
}

function isFree(port: number): Promise<boolean> {
	return new Promise((resolve) => {
		const server = createServer();
		server.once("error", () => resolve(false));
		server.listen(port, "127.0.0.1", () => server.close(() => resolve(true)));
	});
}

export function sleep(ms: number): Promise<void> {
	return new Promise((resolve) => setTimeout(resolve, ms));
}

export async function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
	let timer: NodeJS.Timeout | undefined;
	try {
		return await Promise.race([
			promise,
			new Promise<never>((_, reject) => {
				timer = setTimeout(() => reject(new Error(`timed out after ${ms} ms`)), ms);
			}),
		]);
	} finally {
		clearTimeout(timer);
	}
}
