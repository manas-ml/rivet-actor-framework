import { config } from "./config.ts";

export interface SummarizerInput {
	sender: string;
	text: string;
}

/**
 * Stand-in for an LLM call. It waits `SUMMARIZER_DELAY_MS` to mimic inference
 * latency, then returns a deterministic summary so tests can assert on it.
 * Swap this for a real model call (e.g. the AI SDK) without touching the actors.
 */
export async function summarize(messages: SummarizerInput[]): Promise<string> {
	const delay = config().summarizerDelayMs;
	if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));

	const senders = [...new Set(messages.map((m) => m.sender))].sort();
	const words = messages.reduce(
		(total, m) => total + m.text.split(/\s+/).filter(Boolean).length,
		0,
	);
	const last = messages.at(-1);
	const preview = last ? ` Last: "${truncate(last.text, 60)}"` : "";
	return `${messages.length} messages from ${senders.join(", ")} (${words} words).${preview}`;
}

function truncate(text: string, max: number): string {
	return text.length <= max ? text : `${text.slice(0, max - 1)}…`;
}
