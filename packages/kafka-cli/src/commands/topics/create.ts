import chalk from "chalk";
import "dotenv/config";
import { loadKafkaInstance } from "../../utils/load-kafka.js";

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

export async function createTopics() {
	try {
		const kafka = await loadKafkaInstance();
		if (!kafka) {
			console.error(
				chalk.red("Error: Could not find kafka instance in src/kafka.config.ts."),
			);
			return;
		}

		console.log(chalk.blue("Connecting and provisioning topics..."));
		await kafka.provision();

		console.log(chalk.green("✔ Topics provisioned successfully."));
		await kafka.disconnect();
	} catch (error: unknown) {
		console.error(chalk.red(`Error: ${messageOf(error)}`));
		if (
			typeof error === "object" &&
			error !== null &&
			"code" in error &&
			error.code === "ERR_MODULE_NOT_FOUND"
		) {
			console.log(
				chalk.yellow(
					"Hint: Ensure 'src/kafka.config.ts' and 'src/topics.ts' exist. Run 'kafka-cli init' to create them.",
				),
			);
		}
	}
}
