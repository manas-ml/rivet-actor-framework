export type ChatMessage = {
	id: number;
	sender: string;
	text: string;
	timestamp: number;
}

export type Summary = {
	batchId: string;
	messageCount: number;
	firstMessageId: number;
	lastMessageId: number;
	text: string;
	createdAt: number;
}

export type RoomInfo = {
	roomId: string;
	createdAt: number;
	lastMessageAt: number | null;
	messageCount: number;
}

export type RateLimitResult = {
	allowed: boolean;
	remaining: number;
	resetAt: number;
}
