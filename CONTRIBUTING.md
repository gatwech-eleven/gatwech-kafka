# Contributing to `@gatwech/kafka`

Thanks for your interest in contributing to `@gatwech/kafka`. By participating in this repository, you agree to abide by our [Code of Conduct](./CODE_OF_CONDUCT.md).

## Repository Setup

1. Fork the repository and clone it locally:

   ```sh
   git clone https://github.com/<your-username>/gatwech-kafka.git
   cd gatwech-kafka
   ```

2. Use Node.js `24` (see `.nvmrc`) and enable/install `pnpm` (`10.20.0`):

   ```sh
   nvm install
   nvm use
   corepack enable
   ```

3. Install workspace dependencies:

   ```sh
   pnpm install
   ```

4. Start a local Apache Kafka broker with Docker (with topic auto-creation disabled, matching CI):

   ```sh
   docker compose up -d
   ```

## Development Workflow

- **Typecheck**: `pnpm typecheck`
- **Format & Lint** (Biome): `pnpm lint` (`pnpm lint:fix` to auto-fix)
- **Build all packages**: `pnpm build`
- **Run full test suite** (requires a running broker on `localhost:9092` or `KAFKA_BROKERS`):

  ```sh
  KAFKA_BROKERS=localhost:9092 pnpm test
  ```

## Guidelines

- Follow [Conventional Commits](https://www.conventionalcommits.org/) (`feat:`, `fix:`, `docs:`, `refactor:`, `chore:`, `test:`).
- Code formatting and linting are enforced by `biome.json` (tab indentation, LF line endings, no floating or misused promises).
- Add integration tests against a real Kafka broker when changing client, provisioning, retry, or DLQ behavior—avoid mocking `kafkajs` for broker semantics.
- Keep `packages/kafka/README.md` and `packages/kafka-cli/templates/` in sync with public API changes.
