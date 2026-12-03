<div align="center">
  <picture>
    <source srcset="./banner-dark.png" media="(prefers-color-scheme: dark)"/>
    <source srcset="./banner-light.png" media="(prefers-color-scheme: light)"/>
    <img src="./banner-light.png" alt="Gatwech Kafka"/>
  </picture>

  [![npm downloads](https://img.shields.io/npm/dm/@gatwech/kafka?style=flat&colorA=000000&colorB=000000)](https://www.npmjs.com/package/@gatwech/kafka)
  [![npm version](https://img.shields.io/npm/v/@gatwech/kafka/beta?style=flat&colorA=000000&colorB=000000)](https://www.npmjs.com/package/@gatwech/kafka)
  [![CI](https://img.shields.io/github/actions/workflow/status/gatwech-eleven/gatwech-kafka/ci.yml?branch=main&style=flat&colorA=000000&colorB=000000)](https://github.com/gatwech-eleven/gatwech-kafka/actions/workflows/ci.yml)
  [![License: MIT](https://img.shields.io/badge/license-MIT-black?style=flat&colorA=000000&colorB=000000)](./LICENSE.md)

  <p>
    <a href="./packages/kafka/README.md">Documentation</a>
    ·
    <a href="./packages/kafka-cli">CLI</a>
    ·
    <a href="./packages/kafka/CHANGELOG.md">Changelog</a>
    ·
    <a href="https://github.com/gatwech-eleven/gatwech-kafka/issues">Issues</a>
  </p>
</div>

## @gatwech/kafka

`@gatwech/kafka` is a typed Kafka client and CLI toolkit for Node.js, built on [KafkaJS](https://kafka.js.org) and [Zod](https://zod.dev). Define topics and event schemas once, then `publish` and `consume` with compile-time topic keys, runtime schema checks on both ends, exponential retries, dead-letter queue backpressure, and a circuit breaker.

### Features

- **Single Topic Registry**: Declare topic names, schemas, partition keys, retention, and cleanup policies together in `defineTopics`.
- **Validated on Both Sides**: Events rejected by the topic schema throw `INVALID_EVENT` before publishing and route directly to `<topic>.dlq` on consume.
- **Bounded Retries & DLQ Backpressure**: Thrown handler errors retry with exponential back-off before moving to `<topic>.dlq`. If the DLQ is unreachable, the consumer pauses the partition and leaves the offset uncommitted so messages are never silently dropped.
- **Safe Connection Lifecycle**: `createKafka(options)` opens nothing at import time; operations connect and provision automatically when needed, with circuit breaker and background reconnection built in.
- **Full Type Inference**: Access payload types cleanly from `typeof kafka.$Infer.<topic>`.

### Quick Start

```sh
pnpm add @gatwech/kafka
```

```ts
import { createKafka, defineTopics } from "@gatwech/kafka";
import { z } from "@gatwech/utils/zod";

const topics = defineTopics({
  userRegistered: {
    name: "user.registered",
    schema: z.object({ userId: z.string(), email: z.string().email() }),
    key: (event) => event.userId,
  },
});

export const kafka = createKafka({
  clientId: "users-service",
  brokers: ["localhost:9092"],
  topics,
});

// Publish — connects, provisions missing topics, and validates payload
await kafka.publish({
  topic: "userRegistered",
  event: { userId: "usr_123", email: "ada@example.com" },
});

// Consume — `event` type is inferred from schema output
await kafka.consume({
  topic: "userRegistered",
  handler: async ({ event }) => {
    console.log(event.userId, event.email);
  },
});

await kafka.disconnect();
```

See [packages/kafka/README.md](./packages/kafka/README.md) for the complete API, error codes, DLQ payload format, and `0.x` to `1.0` migration guide.

## Packages

| Package | Description | Version |
| --- | --- | --- |
| [`@gatwech/kafka`](./packages/kafka) | Core typed Kafka client, schema validation, retries, circuit breaker, and DLQ | `1.0.0-beta.0` |
| [`@gatwech/kafka-cli`](./packages/kafka-cli) | CLI (`init`, `topics`, `analyze`, `consumer`, `generate`) for scaffolding and cluster inspection | `1.0.0-beta.0` |

## Contribution

`@gatwech/kafka` is open-source software licensed under the [MIT License](./LICENSE.md).

You can help improve the project by:

- [Contributing to the source code](./CONTRIBUTING.md)
- [Reporting bugs or requesting features](https://github.com/gatwech-eleven/gatwech-kafka/issues)

## Security

If you discover a security vulnerability, please report it privately via [GitHub Security Advisories](https://github.com/gatwech-eleven/gatwech-kafka/security/advisories/new). See [SECURITY.md](./SECURITY.md) for supported versions and disclosure timelines.
