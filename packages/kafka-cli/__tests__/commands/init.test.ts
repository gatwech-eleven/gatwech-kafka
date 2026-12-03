import fs from "fs/promises";
import path from "path";
import ts from "typescript";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { generateConsumer } from "../../src/commands/generate/consumer";
import { generateProducer } from "../../src/commands/generate/producer";
import { initCommand } from "../../src/commands/init";

describe("init command", () => {
	const testDir = path.join(process.cwd(), "__test-output__");
	const packageRoot = path.resolve(process.cwd());

	beforeEach(async () => {
		await fs.mkdir(testDir, { recursive: true });
		process.chdir(testDir);
	});

	afterEach(async () => {
		process.chdir(packageRoot);
		await fs.rm(testDir, { recursive: true, force: true });
	});

	it("should create src directory", async () => {
		await initCommand({
			name: "test-app",
			brokers: "localhost:9092",
			docker: false,
		});

		const srcExists = await fs
			.access("src")
			.then(() => true)
			.catch(() => false);

		expect(srcExists).toBe(true);
	});

	it("should create kafka.config.ts using v1.0 createKafka API", async () => {
		await initCommand({
			name: "my-service",
			brokers: "broker1:9092,broker2:9092",
			docker: false,
		});

		const content = await fs.readFile("src/kafka.config.ts", "utf-8");

		expect(content).toContain("my-service");
		expect(content).toContain("broker1:9092,broker2:9092");
		expect(content).toContain("createKafka");
		expect(content).toContain("circuitBreaker");
		expect(content).not.toContain("createKafkaClient");
	});

	it("should create topics.ts with defineTopics and key resolvers", async () => {
		await initCommand({
			name: "test-app",
			brokers: "localhost:9092",
			docker: false,
		});

		const topicsContent = await fs.readFile("src/topics.ts", "utf-8");

		expect(topicsContent).toContain("defineTopics");
		expect(topicsContent).toContain("userRegistered");
		expect(topicsContent).toContain("key: (event) =>");
	});

	it("should create .env file with KAFKA_BROKERS", async () => {
		await initCommand({
			name: "test-app",
			brokers: "localhost:9092",
			docker: false,
		});

		const envContent = await fs.readFile(".env", "utf-8");

		expect(envContent).toContain("KAFKA_BROKERS=localhost:9092");
		expect(envContent).toContain("KAFKA_TOPIC_RF=1");
	});

	it("should create KRaft docker-compose.yaml when docker option is true", async () => {
		await initCommand({
			name: "test-app",
			brokers: "localhost:9092",
			docker: true,
		});

		const dockerContent = await fs.readFile("docker-compose.yaml", "utf-8");
		expect(dockerContent).toContain("apache/kafka:latest");
		expect(dockerContent).toContain("KAFKA_AUTO_CREATE_TOPICS_ENABLE");
		expect(dockerContent).toContain("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR");
	});

	it("should not create docker-compose.yaml when docker option is false", async () => {
		await initCommand({
			name: "test-app",
			brokers: "localhost:9092",
			docker: false,
		});

		const dockerExists = await fs
			.access("docker-compose.yaml")
			.then(() => true)
			.catch(() => false);

		expect(dockerExists).toBe(false);
	});

	it("should generate a project whose TypeScript code compiles cleanly against @gatwech/kafka", async () => {
		await initCommand({
			name: "orders-service",
			brokers: "localhost:9092",
			docker: true,
		});
		await generateProducer("Order", { topic: "orderPlaced" });
		await generateConsumer("Order", {
			topic: "orderPlaced",
			group: "orders-group",
		});

		const rootNames = [
			path.join(testDir, "src/topics.ts"),
			path.join(testDir, "src/kafka.config.ts"),
			path.join(testDir, "src/producers/order.ts"),
			path.join(testDir, "src/consumers/order.ts"),
		];
		const kafkaPkgRoot = path.resolve(packageRoot, "../kafka");
		const utilsEntry = path.resolve(
			packageRoot,
			"../../node_modules/@gatwech/utils",
		);
		const program = ts.createProgram(rootNames, {
			target: ts.ScriptTarget.ES2022,
			module: ts.ModuleKind.ESNext,
			moduleResolution: ts.ModuleResolutionKind.Bundler,
			strict: true,
			noEmit: true,
			skipLibCheck: true,
			baseUrl: testDir,
			paths: {
				"@gatwech/kafka": [path.join(kafkaPkgRoot, "dist/index.d.mts")],
				"@gatwech/utils/zod": [path.join(utilsEntry, "dist/zod.d.mts")],
			},
		});

		const diagnostics = ts
			.getPreEmitDiagnostics(program)
			.filter((d) => d.file && d.file.fileName.startsWith(testDir));

		expect(
			diagnostics.map((d) => ts.flattenDiagnosticMessageText(d.messageText, "\n")),
		).toEqual([]);
	});

	it("should use default values when options are not provided", async () => {
		await initCommand({});

		const configContent = await fs.readFile("src/kafka.config.ts", "utf-8");

		expect(configContent).toContain("my-kafka-app");
		expect(configContent).toContain("localhost:9092");
	});
});
