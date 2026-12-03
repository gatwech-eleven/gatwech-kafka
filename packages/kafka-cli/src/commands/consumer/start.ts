import chalk from "chalk";
import "dotenv/config";
import {
	createKafkaJsFromConfig,
	loadKafkaInstance,
	resolveBrokerTopicName,
} from "../../utils/load-kafka.js";

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

export async function startConsumer(
	topic: string,
	options: { group?: string },
) {
	const groupId =
		options.group || `kafka-cli-group-${Math.floor(Math.random() * 10000)}`;

	try {
		const kafka = await loadKafkaInstance();
		if (!kafka) {
			console.error(
				chalk.red("Error: Could not find kafka instance in src/kafka.config.ts"),
			);
			return;
		}

		const resolvedTopic = resolveBrokerTopicName(kafka, topic);
		console.log(
			chalk.blue(
				`Starting consumer for topic "${chalk.bold(resolvedTopic)}" with group ID "${chalk.bold(groupId)}"...`,
			),
		);

		const consumer = createKafkaJsFromConfig(kafka).consumer({ groupId });
		await consumer.connect();
		await consumer.subscribe({ topic: resolvedTopic, fromBeginning: false });

		console.log(
			chalk.green(
				"✔ Consumer started. Waiting for messages... (Press Ctrl+C to stop)",
			),
		);

		await consumer.run({
			eachMessage: async ({ topic: msgTopic, partition, message }) => {
				const prefix = `${chalk.dim(new Date().toISOString())} [${chalk.cyan(msgTopic)}:${chalk.yellow(partition)}]`;
				const key = message.key
					? chalk.magenta(message.key.toString())
					: chalk.dim("no-key");
				const value = message.value
					? message.value.toString()
					: chalk.dim("no-value");

				console.log(`${prefix} key: ${key} | value: ${value}`);

				if (message.headers) {
					const headersStr = Object.entries(message.headers)
						.map(([headerKey, headerVal]) => `${headerKey}=${headerVal?.toString()}`)
						.join(", ");
					if (headersStr) {
						console.log(`  ${chalk.dim("Headers:")} ${headersStr}`);
					}
				}
			},
		});

		const shutdown = async () => {
			console.log(chalk.yellow("\nDisconnecting consumer..."));
			await consumer.disconnect();
			process.exit(0);
		};

		process.on("SIGINT", shutdown);
		process.on("SIGTERM", shutdown);
	} catch (error: unknown) {
		console.error(chalk.red(`Error: ${messageOf(error)}`));
	}
}
