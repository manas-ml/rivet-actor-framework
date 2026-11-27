export type Check = { name: string; pass: boolean; detail: string };

/** Collects pass/fail checks and metrics for one experiment. */
export class Report {
	readonly checks: Check[] = [];
	readonly metrics: Record<string, number | string> = {};
	readonly notes: string[] = [];

	constructor(readonly name: string, readonly title: string) {}

	check(name: string, pass: boolean, detail = ""): boolean {
		this.checks.push({ name, pass, detail });
		console.log(`  ${pass ? "PASS" : "FAIL"}  ${name}${detail ? ` (${detail})` : ""}`);
		return pass;
	}

	metric(name: string, value: number | string): void {
		this.metrics[name] = typeof value === "number" ? Math.round(value * 100) / 100 : value;
		console.log(`  metric ${name} = ${this.metrics[name]}`);
	}

	note(text: string): void {
		this.notes.push(text);
		console.log(`  note  ${text}`);
	}

	get pass(): boolean {
		return this.checks.length > 0 && this.checks.every((c) => c.pass);
	}
}

/** Nearest-rank percentile of `values` (0-100). */
export function percentile(values: number[], p: number): number {
	if (values.length === 0) return Number.NaN;
	const sorted = [...values].sort((a, b) => a - b);
	const rank = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
	return sorted[rank];
}

export function summarizeLatencies(report: Report, prefix: string, values: number[]): void {
	report.metric(`${prefix}_p50_ms`, percentile(values, 50));
	report.metric(`${prefix}_p95_ms`, percentile(values, 95));
	report.metric(`${prefix}_max_ms`, Math.max(...values));
}
