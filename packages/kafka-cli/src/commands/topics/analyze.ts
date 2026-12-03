import chalk from "chalk";
import Table from "cli-table3";
import "dotenv/config";
import type { Admin } from "kafkajs";
import {
	createKafkaJsFromConfig,
	loadKafkaInstance,
	resolveBrokerTopicName,
} from "../../utils/load-kafka.js";

export const DEFAULT_SKEW_THRESHOLD = 1.5;

/** Defines throughput metrics used by the 4-Pillar partition calculator. */
export interface ThroughputMetrics {
	targetThroughputMBps: number;
	producerPerPartitionMBps: number;
	consumerPerPartitionMBps: number;
	desiredParallelism: number;
	growthFactor: number;
}

export interface PartitionSkewResult {
	status: "BALANCED" | "SKEWED";
	hotPartitions: string[];
	distribution: number[];
	averageLoad: number;
}

export interface AnalyzeTopicOptions {
	skewThreshold?: number;
	targetThroughput?: number;
	producerPerPartition?: number;
	consumerPerPartition?: number;
	parallelism?: number;
	growth?: number;
}

function messageOf(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

/**
 * Calculates optimal partition count from throughput, parallelism, and growth (#52).
 */
export function calculateOptimalPartitions(metrics: ThroughputMetrics): number {
	const {
		targetThroughputMBps: T,
		producerPerPartitionMBps: P,
		consumerPerPartitionMBps: C,
		desiredParallelism,
		growthFactor,
	} = metrics;

	if (T < 0 || P < 0 || C < 0 || desiredParallelism < 0 || growthFactor < 0) {
		throw new Error("Throughput metrics cannot be negative.");
	}

	const producerMin = P > 0 ? T / P : Number.POSITIVE_INFINITY;
	const consumerMin = C > 0 ? T / C : Number.POSITIVE_INFINITY;

	let throughputBasedMin = 0;
	if (P === 0 && C === 0 && T > 0) {
		throughputBasedMin = Number.POSITIVE_INFINITY;
	} else if (P === 0 && C === 0 && T === 0) {
		throughputBasedMin = 0;
	} else {
		throughputBasedMin = Math.ceil(Math.max(producerMin, consumerMin));
	}

	const basePartitions = Math.max(throughputBasedMin, desiredParallelism);
	const scaledPartitions = Math.ceil(basePartitions * growthFactor);
	return Math.max(1, scaledPartitions);
}

/**
 * Identifies hot partitions whose load exceeds `averageLoad * skewThreshold`.
 */
export function checkPartitionSkew(
	distribution: number[],
	skewThreshold: number = DEFAULT_SKEW_THRESHOLD,
): PartitionSkewResult {
	if (skewThreshold <= 1.0) {
		throw new Error("skewThreshold must be greater than 1.0");
	}
	if (distribution.some((value) => value < 0)) {
		throw new Error("Distribution cannot contain negative values");
	}
	if (distribution.length === 0) {
		return {
			status: "BALANCED",
			hotPartitions: [],
			distribution: [],
			averageLoad: 0,
		};
	}

	const totalLoad = distribution.reduce((sum, value) => sum + value, 0);
	const averageLoad = totalLoad / distribution.length;

	const hotPartitions = distribution
		.map((load, index) =>
			load >= averageLoad * skewThreshold && averageLoad > 0
				? `Partition ${index} is 'Hot' (Load: ${load.toFixed(2)}, Avg: ${averageLoad.toFixed(2)})`
				: null,
		)
		.filter((entry): entry is string => entry !== null);

	return {
		status: hotPartitions.length > 0 ? "SKEWED" : "BALANCED",
		hotPartitions,
		distribution,
		averageLoad,
	};
}

/**
 * Inspects a real broker topic via `Admin` and returns its per-partition offset skew.
 */
export async function analyzeTopicDistribution(options: {
	admin: Admin;
	topic: string;
	skewThreshold?: number;
}): Promise<{
	topic: string;
	partitions: { partition: number; messages: number; leader: number }[];
	skew: PartitionSkewResult;
}> {
	const { admin, topic, skewThreshold = DEFAULT_SKEW_THRESHOLD } = options;
	const [offsets, metadata] = await Promise.all([
		admin.fetchTopicOffsets(topic),
		admin.fetchTopicMetadata({ topics: [topic] }),
	]);
	const topicMeta = metadata.topics.find(
		(candidate) => candidate.name === topic,
	);

	const partitions = [...offsets]
		.sort((a, b) => a.partition - b.partition)
		.map((entry) => {
			const meta = topicMeta?.partitions.find(
				(candidate) => candidate.partitionId === entry.partition,
			);
			const messages = Math.max(0, Number(entry.high) - Number(entry.low));
			return {
				partition: entry.partition,
				messages,
				leader: meta?.leader ?? -1,
			};
		});

	const skew = checkPartitionSkew(
		partitions.map((entry) => entry.messages),
		skewThreshold,
	);
	return { topic, partitions, skew };
}

export async function analyzeTopicCommand(
	topicName: string,
	options: AnalyzeTopicOptions = {},
) {
	try {
		const kafka = await loadKafkaInstance();
		if (!kafka) {
			console.error(
				chalk.red("Error: Could not find kafka instance in src/kafka.config.ts"),
			);
			return;
		}

		const resolvedName = resolveBrokerTopicName(kafka, topicName);
		console.log(chalk.blue(`Analyzing partitions for "${resolvedName}"...`));

		const admin = createKafkaJsFromConfig(kafka).admin();
		await admin.connect();
		try {
			const analysis = await analyzeTopicDistribution({
				admin,
				topic: resolvedName,
				skewThreshold: options.skewThreshold,
			});

			const table = new Table({
				head: [
					chalk.cyan("Partition"),
					chalk.cyan("Messages"),
					chalk.cyan("Leader"),
					chalk.cyan("Status"),
				],
				style: { head: [], border: [] },
			});

			const threshold = options.skewThreshold ?? DEFAULT_SKEW_THRESHOLD;
			for (const entry of analysis.partitions) {
				const isHot =
					analysis.skew.averageLoad > 0 &&
					entry.messages >= analysis.skew.averageLoad * threshold;
				table.push([
					entry.partition,
					entry.messages,
					entry.leader,
					isHot ? chalk.yellow("HOT") : chalk.green("OK"),
				]);
			}

			console.log(
				chalk.bold(`\nPartition Analysis: ${chalk.green(resolvedName)}`),
			);
			console.log(table.toString());
			console.log(
				`Status: ${
					analysis.skew.status === "SKEWED"
						? chalk.yellow("SKEWED")
						: chalk.green("BALANCED")
				} (avg ${analysis.skew.averageLoad.toFixed(2)} msgs/partition)`,
			);

			if (
				options.targetThroughput !== undefined ||
				options.producerPerPartition !== undefined ||
				options.consumerPerPartition !== undefined
			) {
				const recommended = calculateOptimalPartitions({
					targetThroughputMBps: options.targetThroughput ?? 10,
					producerPerPartitionMBps: options.producerPerPartition ?? 5,
					consumerPerPartitionMBps: options.consumerPerPartition ?? 5,
					desiredParallelism: options.parallelism ?? 1,
					growthFactor: options.growth ?? 1.5,
				});
				console.log(
					chalk.blue(`Recommended partitions (4-Pillar): ${recommended}`),
				);
			}
		} finally {
			await admin.disconnect();
		}
	} catch (error: unknown) {
		console.error(chalk.red(`Error: ${messageOf(error)}`));
	}
}
