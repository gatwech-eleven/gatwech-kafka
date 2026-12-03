import chalk from "chalk";
import Table from "cli-table3";
import "dotenv/config";
import {
	createKafkaJsFromConfig,
	loadKafkaInstance,
	resolveBrokerTopicName,
} from "../../utils/load-kafka.js";

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

export async function describeTopic(topicName: string) {
	try {
		const kafka = await loadKafkaInstance();
		if (!kafka) {
			console.error(
				chalk.red("Error: Could not find kafka instance in src/kafka.config.ts"),
			);
			return;
		}

		const resolvedName = resolveBrokerTopicName(kafka, topicName);
		console.log(chalk.blue(`Fetching metadata for topic "${resolvedName}"...`));

		const admin = createKafkaJsFromConfig(kafka).admin();
		await admin.connect();
		try {
			const metadata = await admin.fetchTopicMetadata({
				topics: [resolvedName],
			});
			const topicMetadata = metadata.topics[0];

			if (!topicMetadata) {
				console.error(
					chalk.red(`Error: Topic "${resolvedName}" not found in cluster.`),
				);
				return;
			}

			console.log(chalk.bold(`\nTopic: ${chalk.green(topicMetadata.name)}`));

			const table = new Table({
				head: [
					chalk.cyan("Partition"),
					chalk.cyan("Leader"),
					chalk.cyan("Replicas"),
					chalk.cyan("ISRs"),
				],
				style: { head: [], border: [] },
			});

			for (const partition of topicMetadata.partitions) {
				table.push([
					partition.partitionId,
					partition.leader,
					partition.replicas.join(", "),
					partition.isr.join(", "),
				]);
			}

			console.log(table.toString());
		} finally {
			await admin.disconnect();
		}
	} catch (error: unknown) {
		console.error(chalk.red(`Error: ${messageOf(error)}`));
	}
}
