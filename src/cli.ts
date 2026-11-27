import { createInterface } from "node:readline/promises";
import { createClient } from "rivetkit/client";
import type { Registry } from "./registry.ts";
import type { ChatMessage, Summary } from "./types.ts";

const USAGE = `Usage: npm run cli -- <command> [args]

  chat <tenant> <room> <username>       Interactive chat (/who, /summaries, /quit)
  send <tenant> <room> <username> <text> Send one message
  history <tenant> <room> [limit]       Print recent messages
  summaries <tenant> <room>             Print digest summaries
  rooms <tenant>                        List the tenant's rooms

Set RIVET_ENDPOINT to point at another server (default http://localhost:6420).`;

const client = createClient<Registry>(process.env.RIVET_ENDPOINT ?? "http://localhost:6420");

async function main(argv: string[]): Promise<void> {
	const [command, ...args] = argv;
	switch (command) {
		case "chat":
			return chat(need(args, 3));
		case "send": {
			const [tenant, roomId, username, ...words] = need(args, 4);
			const conn = client.room.getOrCreate([tenant, roomId], { params: { username } }).connect();
			try {
				printMessage(await conn.sendMessage(words.join(" ")));
			} finally {
				await conn.dispose();
			}
			return;
		}
		case "history": {
			const [tenant, roomId, limit] = need(args, 2);
			const messages = await client.room
				.getOrCreate([tenant, roomId])
				.getHistory({ limit: limit ? Number(limit) : 50 });
			messages.forEach(printMessage);
			return;
		}
		case "summaries": {
			const [tenant, roomId] = need(args, 2);
			const summaries = await client.digest.getOrCreate([tenant, roomId]).getSummaries();
			summaries.reverse().forEach(printSummary);
			return;
		}
		case "rooms": {
			const [tenant] = need(args, 1);
			const rooms = await client.roomIndex.getOrCreate([tenant]).listRooms();
			for (const r of rooms) {
				const last = r.lastMessageAt ? new Date(r.lastMessageAt).toLocaleString() : "never";
				console.log(`${r.roomId.padEnd(20)} ${String(r.messageCount).padStart(6)} msgs  last: ${last}`);
			}
			return;
		}
		default:
			console.log(USAGE);
			process.exitCode = command ? 1 : 0;
	}
}

async function chat([tenant, roomId, username]: string[]): Promise<void> {
	const conn = client.room.getOrCreate([tenant, roomId], { params: { username } }).connect();
	conn.on("newMessage", (m) => printMessage(m as ChatMessage));
	conn.on("presence", (users) => console.log(`* online: ${(users as string[]).join(", ")}`));
	conn.on("summary", (s) => printSummary(s as Summary));

	(await conn.getHistory({ limit: 20 })).forEach(printMessage);
	console.log(`* joined ${tenant}/${roomId} as ${username}. /who, /summaries, /quit`);

	const rl = createInterface({ input: process.stdin, output: process.stdout, terminal: false });
	for await (const line of rl) {
		const text = line.trim();
		if (!text) continue;
		try {
			if (text === "/quit") break;
			if (text === "/who") console.log(`* online: ${(await conn.getPresence()).join(", ")}`);
			else if (text === "/summaries") {
				(await client.digest.getOrCreate([tenant, roomId]).getSummaries()).reverse().forEach(printSummary);
			} else await conn.sendMessage(text); // echoed back through the newMessage event
		} catch (error) {
			const e = error as { code?: string; message?: string };
			console.log(`! ${e.code ?? "error"}: ${e.message}`);
		}
	}
	rl.close();
	await conn.dispose();
}

function printMessage(m: ChatMessage): void {
	const time = new Date(m.timestamp).toLocaleTimeString();
	console.log(`[${time}] ${m.sender}: ${m.text}`);
}

function printSummary(s: Summary): void {
	console.log(`~ digest #${s.firstMessageId}-${s.lastMessageId}: ${s.text}`);
}

function need(args: string[], n: number): string[] {
	if (args.length < n) {
		console.log(USAGE);
		process.exit(1);
	}
	return args;
}

main(process.argv.slice(2)).then(
	() => process.exit(),
	(error) => {
		console.error(error);
		process.exit(1);
	},
);
