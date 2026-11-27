import { config } from "../config.ts";
import { trace } from "../trace.ts";

/**
 * Options and hooks shared by every actor: the sleep timeout from config, and
 * wake/sleep trace events for the experiments.
 */
export function lifecycle(actor: string) {
	return {
		sleepTimeout: config().sleepTimeoutMs,
		onWake: (c: { key: string[] }) => trace("wake", { actor, key: c.key }),
		onSleep: (c: { key: string[] }) => trace("sleep", { actor, key: c.key }),
	};
}
