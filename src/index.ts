/**
 * @vibeforge-systems/amqp-mcp-transport v2: MCP 2026-07-28 over AMQP 0-9.1 (RabbitMQ 4.x),
 * for the MCP TypeScript SDK 2.x.
 *
 * PRE-RELEASE. This entry is being built link by link; docs/BINDING.md is the design it
 * implements. It will export:
 *
 * - `serveAmqp(factory, options)`: the serving entry, which bridges each AMQP request to the
 *   SDK's `createMcpHandler` (engine B);
 * - `AmqpClientTransport`: a v2 SDK `Transport` over the binding;
 * - `connectAmqpClient(options)`: the convenience constructor for a client.
 *
 * Until then, this entry exports nothing. serveAmqp is built (src/serving) and driven by the
 * conformance suite, but it is not exported here yet: exporting it would make this entry load
 * amqplib, which is an optional peer, and that choice is left to the release-prep task. The other
 * entries are `./binding` (pure wire rules), `./bus` (the cross-instance event bus) and
 * `./testing` (an in-memory broker double).
 *
 * Version 1.x, the 2025-era transports for SDK 1.x, is maintained on the `release/1.x` branch
 * and published from it.
 */

export {};
