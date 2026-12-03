# Gatwech Kafka Development Guide

This is the `gatwech-kafka` monorepo: a typed Kafka client and CLI toolkit for Node.js, built on KafkaJS and Zod.

## Project Structure

- `packages/kafka` (`@gatwech/kafka`) — Core typed Kafka client (`client/`, `consumer/`, `topics/`, `error-codes.ts`, `test-utils/`)
- `packages/kafka-cli` (`@gatwech/kafka-cli`) — CLI tool (`commands/`, `utils/`, `templates/`)
- `docker-compose.yml` — Local Apache Kafka KRaft broker (`KAFKA_AUTO_CREATE_TOPICS_ENABLE` off)

## Commands

- ALWAYS use `pnpm` (never npm, yarn, or bun)
- Prefer scoped Vitest runs over running every package: `cd packages/kafka && pnpm vitest run src/client/client.test.ts -t "<pattern>"`
- Type check: `pnpm typecheck`
- Lint & format (Biome): `pnpm lint` (`pnpm lint:fix` to auto-fix)
- Build packages: `pnpm build`
- Full tests against a running broker: `docker compose up -d && KAFKA_BROKERS=localhost:9092 pnpm test`
- After changing a dependency in `package.json`, run `pnpm install --lockfile-only` (or `pnpm install`) and verify `pnpm install --frozen-lockfile` succeeds

## Writing Code

- Target modern Node.js ESM (`"type": "module"`); use `node:` protocol for built-ins (e.g. `node:crypto`)
- Biome rules: tabs for code, 2 spaces for JSON, LF endings, no floating or misused promises
- NEVER use `any`; prefer functions and closures over classes (except `KafkaError`)
- Use `import type` for type-only imports; import Zod schemas from `@gatwech/utils/zod`
- Strict `kebab-case` file names, colocated `*.test.ts` files, and thin `index.ts` barrel exports
- Inline single-use types instead of creating detached interfaces or grab-bag `types.ts` files; export `$Infer` and `$ERROR_CODES` inference surfaces
- All thrown library errors use `KafkaError` with codes from `KAFKA_ERROR_CODES` (`defineErrorCodes` from `@gatwech/core/utils`)
- Log only structured events through `@gatwech/core/env` `createLogger` (`Payvo Kafka` default tag) — never `console.*` in library code
- JSDoc comments on public options/APIs should be concise and carry `@default <value> <unit>` when defaulted

## Architecture & Issue Triage

- `createKafka(options)` opens no connections and reads no `process.env` variables at import or construction time
- Operations (`publish`, `publishBatch`, `consume`, `provision`) connect automatically; `healthCheck()` is read-only and never connects
- Topics are declared once in `defineTopics`: `publish` throws `INVALID_EVENT` on invalid payloads and `TOPIC_NOT_PROVISIONED` for missing broker topics; `consume` validates payloads, backs off (`retry.backoffMs` within `session.timeoutMs`), and routes failures to `<topic>.dlq`
- If publishing to `<topic>.dlq` fails, pause the partition (`consumer.paused()`) and leave the offset uncommitted rather than dropping messages
- Transient leader-election `kafkajs` `Response ...` logs (`UNKNOWN_TOPIC_OR_PARTITION`, `LEADER_NOT_AVAILABLE`, `NOT_LEADER_FOR_PARTITION`) log at `warn`; terminal retries (`KafkaJSNumberOfRetriesExceeded`) log at `error`
- Before changing API defaults or runtime contracts, verify existing docs (`packages/kafka/README.md`), `$Infer` types, and git history; prefer clearer errors or docs over weakening TypeScript types

## Testing

- Tests use Vitest against a real Kafka broker (`KAFKA_BROKERS`, default `localhost:9092`)
- Use `getTestInstance()` from `packages/kafka/src/test-utils/test-instance.ts` (unique namespaced topics and automatic cleanup); avoid mocking `kafkajs` to fake broker behavior
- Zero decorative mocks or spies: every mock/spy in a test must have explicit assertions proving why it exists
- Keep `packages/kafka-cli` template compilation tests verifying generated TypeScript compiles under strict `tsc` against built `@gatwech/kafka`
- Add a `@see` issue link on regression tests (not the current PR):

  ```typescript
  /**
   * @see https://github.com/gatwech-eleven/gatwech-kafka/issues/<id>
   */
  it("should handle the previously broken behavior", async () => {
    // ...
  });
  ```

## Development Workflow

- Bug fixes and new features MUST include tests (for reproducible bugs, write the failing test first)
- Keep `packages/kafka/README.md` and `packages/kafka-cli/templates/` in sync with public API changes
- Ensure `pnpm lint`, `pnpm typecheck`, `pnpm build`, and `pnpm test` pass before finishing
- Conventional Commits: `feat(scope):`, `fix(scope):`, `docs(scope):`, `chore(scope):` (with `!` for breaking changes); never add AI `Co-Authored-By` trailers
- Never commit unless requested
