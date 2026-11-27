import { setup } from "rivetkit";
import { digest } from "./actors/digest.ts";
import { digestJob } from "./actors/digest-job.ts";
import { lab, lite } from "./actors/lab.ts";
import { rateLimiter } from "./actors/rate-limiter.ts";
import { room } from "./actors/room.ts";
import { roomIndex } from "./actors/room-index.ts";

/**
 * All actors in the PoC (`lab` and `lite` exist only for `experiments/`). This module does not start anything, so tests can
 * hand the registry to `setupTest`; `server.ts` starts it for real.
 */
export const registry = setup({
	use: { room, roomIndex, digest, digestJob, rateLimiter, lab, lite },
});

export type Registry = typeof registry;
