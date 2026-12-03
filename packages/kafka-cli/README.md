# `@gatwech/kafka-cli`

CLI tool for scaffolding and inspecting `@gatwech/kafka` projects.

## Install

```sh
pnpm add -D @gatwech/kafka-cli
```

## Commands

| Command | Description |
| --- | --- |
| `kafka-cli init [--name <name>] [--brokers <brokers>] [--docker]` | Scaffold `src/topics.ts`, `src/kafka.config.ts`, `.env`, and optional KRaft `docker-compose.yaml` |
| `kafka-cli topics list` | List topics declared in `src/topics.ts` |
| `kafka-cli topics create` | Provision declared topics and DLQs via `kafka.provision()` |
| `kafka-cli topics describe <topic>` | Show live partition leaders, replicas, and ISRs |
| `kafka-cli topics analyze <topic> [--skew-threshold 1.5]` | Measure live partition offset skew and calculate 4-Pillar partition counts |
| `kafka-cli consumer start <topic> [--group <group>]` | Tail live messages from a topic |
| `kafka-cli generate producer <name> [--topic <key>]` | Generate a typed `kafka.publish` helper |
| `kafka-cli generate consumer <name> [--topic <key>] [--group <id>]` | Generate a typed `kafka.consume` worker |

See the [root README](../../README.md) and [`@gatwech/kafka` documentation](../kafka/README.md) for client usage.
