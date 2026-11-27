import { mkdtempSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

// Give the test run's local engine a fresh data directory (the engine keeps
// its data under $HOME/.rivetkit) and a free port, so tests never touch
// ~/.rivetkit and a lingering engine from an earlier run can't block this one,
// or `npm run dev`. RivetKit's runtime is one per process and keeps the engine
// it started first, so choose once per process, not once per test file.
if (!process.env.RIVET_TEST_ISOLATED) {
	process.env.RIVET_TEST_ISOLATED = "1";
	process.env.HOME = mkdtempSync(join(tmpdir(), "rivet-test-"));
	process.env.RIVET_RUN_ENGINE_PORT = String(await freePort());
	// The local "services" process outlives the test run and then blocks the
	// next `npm run dev` ("Services failed to start"). Tests don't need it.
	process.env.RIVET_RUN_SERVICES = "0";
}

/** A free port with room above it, because the engine also listens on the next ports. */
async function freePort(): Promise<number> {
	for (;;) {
		const port = 20_000 + Math.floor(Math.random() * 400) * 100;
		if ((await isFree(port)) && (await isFree(port + 1))) return port;
	}
}

function isFree(port: number): Promise<boolean> {
	return new Promise((resolve) => {
		const server = createServer();
		server.once("error", () => resolve(false));
		server.listen(port, "127.0.0.1", () => server.close(() => resolve(true)));
	});
}
