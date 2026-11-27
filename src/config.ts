/**
 * Runtime settings, read from environment variables on every call so tests
 * (and benchmark scripts later) can change them without code edits.
 */
function int(name: string, fallback: number): number {
	const raw = process.env[name];
	if (raw === undefined || raw === "") return fallback;
	const value = Number.parseInt(raw, 10);
	if (!Number.isFinite(value)) {
		throw new Error(`${name} must be an integer, got "${raw}"`);
	}
	return value;
}

export function config() {
	return {
		/** Messages per digest batch. A full batch is summarized right away. */
		digestBatchSize: int("DIGEST_BATCH_SIZE", 5),
		/** A partial batch is summarized this long after its first message. */
		digestFlushMs: int("DIGEST_FLUSH_MS", 10_000),
		/** How often the digest re-spawns batches whose job never reported back. */
		digestRetryIntervalMs: int("DIGEST_RETRY_INTERVAL_MS", 60_000),
		/** A batch is "stuck" if its job hasn't completed after this long. */
		digestStuckAfterMs: int("DIGEST_STUCK_AFTER_MS", 30_000),
		/**
		 * Interval of each digest job's watchdog cron, which wakes the job so an
		 * interrupted workflow resumes after a crash. 0 disables it (Phase 2
		 * shows the job then never resumes on its own). Minimum 5,000.
		 */
		digestJobWatchdogMs: int("DIGEST_JOB_WATCHDOG_MS", 10_000),
		/** Simulated LLM latency for the stub summarizer. */
		summarizerDelayMs: int("SUMMARIZER_DELAY_MS", 200),
		/** Messages a user may send per window, across all rooms of a tenant. */
		rateLimit: int("RATE_LIMIT", 20),
		rateWindowMs: int("RATE_WINDOW_MS", 10_000),
		/** Idle time before an actor sleeps. Read once, when actors are defined. */
		sleepTimeoutMs: int("ACTOR_SLEEP_TIMEOUT_MS", 30_000),
		/** Max message length accepted by a room. */
		maxMessageLength: int("MAX_MESSAGE_LENGTH", 2_000),
	};
}
