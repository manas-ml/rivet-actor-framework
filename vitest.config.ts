import { defineConfig } from "vitest/config";

export default defineConfig({
	test: {
		// Each test file starts its own registry and local engine.
		fileParallelism: false,
		setupFiles: ["./tests/isolated-engine.ts"],
		testTimeout: 30_000,
		hookTimeout: 60_000,
		env: {
			// Small batches and short timers so tests run fast.
			DIGEST_BATCH_SIZE: "3",
			DIGEST_FLUSH_MS: "500",
			DIGEST_RETRY_INTERVAL_MS: "60000",
			SUMMARIZER_DELAY_MS: "10",
			RATE_LIMIT: "5",
			RATE_WINDOW_MS: "1000",
		},
	},
});
