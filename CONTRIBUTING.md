# Contributing

Thanks for helping. Bug reports, fixes, documentation and review of the draft 2.x binding are all
welcome. Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md). Report security
problems privately, as [SECURITY.md](SECURITY.md) describes, never in a public issue.

## Set up

```bash
git clone https://github.com/VibeForge-Systems/amqp-mcp-transport
cd amqp-mcp-transport
npm install          # also builds dist/, via the prepare script
```

Node 22 or later. `npm test` needs no broker: those tests inject a fake connection. `npm run
test:integration` runs the `*.int.test.ts` files against RabbitMQ 4.x, which `.vibeforge/rabbitmq.sh
up` starts in Docker. To run the examples against a real broker, start one with `docker compose up -d`, as the
[README](README.md#quick-start) shows.

## Before you open a pull request

There is no hosted CI. The repository's own merge bar, `.vibeforge/gate.sh` (declared in
`.vibeforge/gates.yaml`), is the bar: `npm ci` arms git hooks that run its fast checks (lint,
typecheck, secret scan) before each commit and the full bar before each push. The full bar is lint,
typecheck, build, tests, the integration tests against RabbitMQ 4.x, the unit tests again at the SDK peer floor (SDK 1.17.1 with zod 3, in a
throwaway worktree), the examples build, `npm audit` and secret scans. Run it yourself with
`npm run gate`; `.vibeforge/gate.sh --explain <check>` says why a check exists. It runs on one Node
version, yours; `engines.node` is `>=22`, so test on 22 and on 24 when a change could differ.

## What a change needs

- **A test.** A bug fix comes with a test that fails without it.
- **Contract changes come with the contract.** [docs/TRANSPORT_CONTRACT.md](docs/TRANSPORT_CONTRACT.md)
  is normative for 1.x, and `src/transports/__tests__/contract.test.ts` pins each clause by
  number. A change to wire behaviour updates both in the same pull request.
- **Binding changes start as an issue.** [docs/BINDING.md](docs/BINDING.md) is the design 2.0.0 is
  built against. Propose a change to it in an issue before you write code for it.
- **A CHANGELOG entry** under `[Unreleased]`, for anything a user of the package would notice.
- **Strict TypeScript, and the existing ESLint config.** No new runtime dependencies without
  discussion first.

## Layout

```text
src/transports/   the 1.x client and server transports, AmqpServerRuntime and utilities
src/binding/      binding-core, exported as /binding
examples/         the client and server behind npm run example:*
docs/             the guides, the contract and the binding; docs/history/ holds dated records
```

## Pull requests

Branch from `main` and keep each pull request to one change. Say what it changes, why, and how you
tested it. By contributing, you agree that your contribution is licensed under the
[Apache License 2.0](LICENSE).
