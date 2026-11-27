import { randomUUID } from "node:crypto";

/** A tenant id unique to one test, so tests never share actors. */
export function uniqueTenant(): string {
	return `t-${randomUUID().slice(0, 8)}`;
}
