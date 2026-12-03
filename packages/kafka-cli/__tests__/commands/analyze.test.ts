import { randomUUID } from "node:crypto";
import { createKafka, defineTopics } from "@gatwech/kafka";
import { z } from "@gatwech/utils/zod";
import { Kafka, logLevel } from "kafkajs";
import { describe, expect, it } from "vitest";
import {
	analyzeTopicDistribution,
	calculateOptimalPartitions,
	checkPartitionSkew,
} from "../../src/commands/topics/analyze";

describe("topics analyze - calculations", () => {
	it("calculates optimal partitions from the 4-Pillar formula", () => {
		expect(
			calculateOptimalPartitions({
				targetThroughputMBps: 100,
				producerPerPartitionMBps: 10,
				consumerPerPartitionMBps: 5,
				desiredParallelism: 12,
				growthFactor: 1.5,
			}),
		).toBe(30);
	});

	it("rejects negative throughput metrics", () => {
		expect(() =>
			calculateOptimalPartitions({
				targetThroughputMBps: -1,
				producerPerPartitionMBps: 5,
				consumerPerPartitionMBps: 5,
				desiredParallelism: 1,
				growthFactor: 1,
			}),
		).toThrow(/negative/i);
	});

	it("detects skewed hot partitions and balanced distributions", () => {
		const skewed = checkPartitionSkew([10, 10, 80]);
		expect(skewed.status).toBe("SKEWED");
		expect(skewed.hotPartitions).toHaveLength(1);
		expect(skewed.hotPartitions[0]).toContain("Partition 2");

		const balanced = checkPartitionSkew([10, 11, 9]);
		expect(balanced.status).toBe("BALANCED");
		expect(balanced.hotPartitions).toEqual([]);
	});

	it("validates threshold and distribution values", () => {
		expect(() => checkPartitionSkew([1, 2], 1.0)).toThrow(/skewThreshold/);
		expect(() => checkPartitionSkew([1, -2])).toThrow(/negative/);
	});

	it("reads real broker partition offsets and reports distribution skew", async () => {
		const brokers = (process.env.KAFKA_BROKERS ?? "localhost:9092").split(",");
		const id = randomUUID().slice(0, 8);
		const namespace = `clitest${id}`;
		const kafka = createKafka({
			clientId: `cli-analyze-test-${id}`,
			brokers,
			namespace,
			logger: { disabled: true, disableColors: true },
			topics: defineTopics({
				items: {
					name: "items.created",
					schema: z.object({ key: z.string() }),
					key: (event) => event.key,
					partitions: 3,
					replicationFactor: 1,
				},
			}),
		});

		const kafkaJs = new Kafka({
			clientId: `cli-analyze-admin-${id}`,
			brokers,
			logLevel: logLevel.NOTHING,
		});
		const admin = kafkaJs.admin();

		try {
			await kafka.connect();
			await Promise.all(
				["a", "b", "c", "d", "e", "f"].map((key) =>
					kafka.publish({ topic: "items", event: { key } }),
				),
			);

			await admin.connect();
			const analysis = await analyzeTopicDistribution({
				admin,
				topic: `${namespace}.items.created`,
			});

			expect(analysis.partitions).toHaveLength(3);
			const totalMessages = analysis.partitions.reduce(
				(sum, entry) => sum + entry.messages,
				0,
			);
			expect(totalMessages).toBe(6);
			expect(analysis.skew.distribution).toHaveLength(3);
		} finally {
			await admin
				.deleteTopics({
					topics: [`${namespace}.items.created`, `${namespace}.items.created.dlq`],
				})
				.catch(() => undefined);
			await admin.disconnect().catch(() => undefined);
			await kafka.disconnect().catch(() => undefined);
		}
	}, 20_000);
});
