#!/usr/bin/env node
import { Command } from "commander";
import { startConsumer } from "./commands/consumer/start.js";
import { generateConsumer } from "./commands/generate/consumer.js";
import { generateProducer } from "./commands/generate/producer.js";
import { initCommand } from "./commands/init.js";
import { analyzeTopicCommand } from "./commands/topics/analyze.js";
import { createTopics } from "./commands/topics/create.js";
import { describeTopic } from "./commands/topics/describe.js";
import { listTopics } from "./commands/topics/list.js";

const program = new Command();

program
	.name("kafka-cli")
	.description("CLI tool for @gatwech/kafka")
	.version("1.0.0-beta.0");

program
	.command("init")
	.description("Initialize a new Kafka project")
	.option("--name <name>", "Project name")
	.option("--brokers <brokers>", "Kafka brokers")
	.option("--docker", "Include docker-compose.yaml")
	.action(initCommand);

const topics = program.command("topics").description("Manage Kafka topics");

topics.command("list").description("List configured topics").action(listTopics);

topics
	.command("create")
	.description("Create missing topics")
	.action(createTopics);

topics
	.command("describe <topic>")
	.description("Describe a topic metadata")
	.action(describeTopic);

topics
	.command("analyze <topic>")
	.description("Analyze partition distribution skew and sizing for a topic")
	.option(
		"--skew-threshold <number>",
		"Hot partition ratio threshold",
		parseFloat,
	)
	.option("--target-throughput <mbps>", "Target throughput in MB/s", parseFloat)
	.option(
		"--producer-per-partition <mbps>",
		"Producer throughput per partition in MB/s",
		parseFloat,
	)
	.option(
		"--consumer-per-partition <mbps>",
		"Consumer throughput per partition in MB/s",
		parseFloat,
	)
	.option("--parallelism <count>", "Desired consumer parallelism", parseFloat)
	.option("--growth <factor>", "Projected growth factor", parseFloat)
	.action(analyzeTopicCommand);

const consumer = program
	.command("consumer")
	.description("Manage Kafka consumers");

consumer
	.command("start <topic>")
	.description("Start a simple consumer for a topic")
	.option("--group <group>", "Consumer group ID")
	.action(startConsumer);

const generate = program
	.command("generate")
	.description("Generate boilerplate code");

generate
	.command("consumer <name>")
	.description("Generate a new consumer")
	.option("--topic <topic>", "Kafka topic key")
	.option("--group <group>", "Consumer group ID")
	.action(generateConsumer);

generate
	.command("producer <name>")
	.description("Generate a new producer")
	.option("--topic <topic>", "Kafka topic key")
	.action(generateProducer);

program.parse();
