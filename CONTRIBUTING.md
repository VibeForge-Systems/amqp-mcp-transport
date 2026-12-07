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

Node 22 or later. The unit suite needs no broker: it injects fakes. The integration suite
(`npm run test:integration`, the `*.int.test.ts` files), the two-instance conformance pins
(`npm run test:pool`, the `*.pool.test.ts` files) and the merge bar need RabbitMQ 4.x:
`.vibeforge/rabbitmq.sh up` starts a local `rabbitmq:4-management` container on port 5672, with the
management API on 15672. Set `AMQP_TEST_PORT` and `AMQP_TEST_MGMT_PORT` (or `AMQP_TEST_URL` and
`AMQP_TEST_MGMT_URL`) and `VF_RABBITMQ_CONTAINER` to use other ports or another container; the
script's header lists every variable.

`main` is the 2.0.0 line. The 1.x line is maintained on `release/1.x`; branch from there for a 1.x
fix.

## Before you open a pull request

There is no hosted CI. The repository's own merge bar, `.vibeforge/gate.sh` (declared in
`.vibeforge/gates.yaml`), is the bar: `npm ci` arms git hooks that run its fast checks (lint,
typecheck, package shape, secret scan) before each commit and the full bar before each push. The
full bar adds the build, the tarball contents, the unit suite, the integration suite against
RabbitMQ 4.x, the type check and unit suite on the newest SDK 2.x the peer range admits (in a
throwaway worktree), the examples build, `npm audit` and secret scans. Run it yourself with
`npm run gate`; `.vibeforge/gate.sh --explain <check>` says why a check exists. It runs on one Node
version, yours; `engines.node` is `>=22`, so test on 22 and on 24 when a change could differ.

## What a change needs

- **A test.** A bug fix comes with a test that fails without it.
- **Contract changes come with the contract.** [docs/TRANSPORT_CONTRACT.md](docs/TRANSPORT_CONTRACT.md)
  is normative for 1.x, and `src/legacy/transports/__tests__/contract.test.ts` pins each clause by
  number. A change to wire behaviour updates both in the same pull request.
- **Binding changes start as an issue.** [docs/BINDING.md](docs/BINDING.md) is the design 2.0.0 is
  built against. Propose a change to it in an issue before you write code for it.
- **A CHANGELOG entry** under `[Unreleased]`, for anything a user of the package would notice.
- **Strict TypeScript, and the existing ESLint config.** No new runtime dependencies without
  discussion first.

## Layout

```text
src/index.ts      the v2 entry point (in development)
src/binding/      binding-core, exported as /binding
src/bus/          AmqpServerEventBus, exported as /bus (in development)
src/testing/      test support, exported as /testing (in development)
src/legacy/       the 1.x transports, kept as source for the legacy-era path; not built or shipped
examples/legacy/  the 1.x client and server behind npm run example:legacy-*
docs/             the guides, the contract and the binding; docs/history/ holds dated records
```

## Pull requests

Branch from `main` and keep each pull request to one change. Say what it changes, why, and how you
tested it. By contributing, you agree that your contribution is licensed under the
[Apache License 2.0](LICENSE).
