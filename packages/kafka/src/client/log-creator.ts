import type { InternalLogger } from "@gatwech/core/env";
import { type LogEntry, logLevel } from "kafkajs";

const TRANSIENT_LEADER_ERRORS = new Set([
	"This server does not host this topic-partition",
	"There is no leader for this topic-partition as we are in the middle of a leadership election",
	"This server is not the leader for that topic-partition",
]);

function isTransientLeaderLog(
	message: string,
	details: Record<string, unknown>,
): boolean {
	const errorText =
		typeof details.error === "string"
			? details.error
			: details.error instanceof Error
				? details.error.message
				: "";
	if (
		message.includes("KafkaJSNumberOfRetriesExceeded") ||
		errorText.includes("KafkaJSNumberOfRetriesExceeded")
	) {
		return false;
	}
	return (
		message.startsWith("Response ") && TRANSIENT_LEADER_ERRORS.has(errorText)
	);
}

/**
 * Sends what kafkajs warns about and fails on to the client's logger,
 * downgrading transient topic-leadership responses to `warn`.
 */
export const createLogCreator =
	(logger: InternalLogger) =>
	() =>
	({ level, log }: LogEntry) => {
		const { message, ...details } = log;
		if (level === logLevel.ERROR) {
			if (isTransientLeaderLog(message, details)) {
				logger.warn(message, details);
			} else {
				logger.error(message, details);
			}
		} else if (level === logLevel.WARN) {
			logger.warn(message, details);
		}
	};
