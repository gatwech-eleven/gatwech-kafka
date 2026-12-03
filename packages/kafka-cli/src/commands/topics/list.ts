import chalk from "chalk";
import Table from "cli-table3";
import { loadTopicsModule } from "../../utils/load-kafka.js";

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

export async function listTopics() {
	try {
		const topics = await loadTopicsModule();
		if (!topics) {
			console.error(
				chalk.red("Error: No topics definition found in src/topics.ts"),
			);
			return;
		}

		const table = new Table({
			head: [
				chalk.cyan("Key"),
				chalk.cyan("Name"),
				chalk.cyan("Partitions"),
				chalk.cyan("Replication"),
				chalk.cyan("Cleanup Policy"),
			],
			style: { head: [], border: [] },
		});

		for (const [key, config] of Object.entries(topics)) {
			table.push([
				key,
				config.name,
				config.partitions ?? "-",
				config.replicationFactor ?? "-",
				config.cleanupPolicy ?? "delete",
			]);
		}

		console.log(chalk.bold("\nConfigured Kafka Topics:"));
		console.log(table.toString());
	} catch (error: unknown) {
		if (
			typeof error === "object" &&
			error !== null &&
			"code" in error &&
			error.code === "ERR_MODULE_NOT_FOUND"
		) {
			console.error(
				chalk.red("Error: src/topics.ts not found. Run 'kafka-cli init' first."),
			);
		} else {
			console.error(chalk.red(`Error: ${messageOf(error)}`));
		}
	}
}
