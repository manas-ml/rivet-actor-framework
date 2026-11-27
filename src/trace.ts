import { appendFileSync } from "node:fs";

export type TraceEvent = {
	t: number;
	pid: number;
	event: string;
	[key: string]: unknown;
};

/**
 * Appends one JSON line to `$EXPERIMENT_LOG`, if set. Experiments read this file
 * to see what ran, in which process, and when, including across a crash. Writes
 * are synchronous so a line is on disk before the process can be killed.
 */
export function trace(event: string, data: Record<string, unknown> = {}): void {
	const path = process.env.EXPERIMENT_LOG;
	if (!path) return;
	const line: TraceEvent = { t: Date.now(), pid: process.pid, event, ...data };
	appendFileSync(path, `${JSON.stringify(line)}\n`);
}
