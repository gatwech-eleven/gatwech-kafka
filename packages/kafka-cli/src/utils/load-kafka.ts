import path from "path";
import { pathToFileURL } from "url";
import type { Kafka as PayvoKafka } from "@gatwech/kafka";
import { Kafka as KafkaJS } from "kafkajs";

export interface LoadedKafkaConfig {
	kafka: PayvoKafka;
}

/**
 * Dynamically imports `src/kafka.config.ts` from the current working directory.
 */
export async function loadKafkaInstance(): Promise<PayvoKafka | undefined> {
	const kafkaConfigPath = path.resolve(process.cwd(), "src/kafka.config.ts");
	const mod = (await import(pathToFileURL(kafkaConfigPath).href)) as {
		kafka?: PayvoKafka;
	};
	return mod.kafka;
}

/**
 * Dynamically imports `src/topics.ts` from the current working directory.
 */
export async function loadTopicsModule(): Promise<
	| Record<
			string,
			{
				name: string;
				partitions?: number;
				replicationFactor?: number;
				cleanupPolicy?: string;
			}
	  >
	| undefined
> {
	const topicsPath = path.resolve(process.cwd(), "src/topics.ts");
	const mod = (await import(pathToFileURL(topicsPath).href)) as {
		topics?: Record<
			string,
			{
				name: string;
				partitions?: number;
				replicationFactor?: number;
				cleanupPolicy?: string;
			}
		>;
	};
	return mod.topics;
}

/**
 * Creates a raw kafkajs client matching the configured `@gatwech/kafka` instance.
 */
export function createKafkaJsFromConfig(kafka: PayvoKafka): KafkaJS {
	return new KafkaJS({
		clientId: kafka.options.clientId,
		brokers: kafka.options.brokers,
		ssl: kafka.options.ssl,
		sasl: kafka.options.sasl,
	});
}

/**
 * Resolves a CLI topic argument (either a declared topic key or broker topic name)
 * to its broker topic name.
 */
export function resolveBrokerTopicName(
	kafka: PayvoKafka,
	topicArg: string,
): string {
	const declared = (
		kafka.topics as Record<string, { name: string } | undefined>
	)[topicArg];
	return declared?.name ?? topicArg;
}
