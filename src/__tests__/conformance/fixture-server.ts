/**
 * One conformance fixture instance: serveAmqp serving the FIXTURE_TOOLS, in a child process of
 * the test run (harness.ts startInstance), so the pool pins can kill it like a crashed server.
 *
 * It talks to its parent over the Node IPC channel:
 * - out: `ready` (with `{instance}`) or `failed`; one `dispatch` per request the instance hands to
 *   its engine, as it happens, so the log survives a SIGKILL; `reply` to each command.
 * - in: `sync`, `stopConsuming`, `changed` (publish a change event on the instance's bus) and
 *   `stop` (graceful close, then exit).
 *
 * Its configuration arrives as JSON in CONFORMANCE_INSTANCE. The broker is the test broker
 * (support/broker.ts reads the same AMQP_TEST_* variables as the parent).
 */

import type { ServerEvent } from '@modelcontextprotocol/server';
import type { BindingNames } from '../../binding/index.js';
import { serveAmqp } from '../../serving/index.js';
import { brokerUrl } from '../support/broker.js';
import { fixtureFactory } from './fixture-tools.js';

interface InstanceConfig {
    names: BindingNames;
    requestStateKey?: string;
    maxListenMs?: number;
}

type Command =
    | { op: 'sync'; id: number }
    | { op: 'stopConsuming'; id: number }
    | { op: 'changed'; id: number; kind: ServerEvent['kind'] }
    | { op: 'stop'; id: number };

function send(message: unknown): Promise<void> {
    return new Promise((resolve) => {
        if (!process.send) return resolve();
        process.send(message, undefined, {}, () => resolve());
    });
}

const config = JSON.parse(process.env['CONFORMANCE_INSTANCE'] ?? '{}') as InstanceConfig;
// The parent going away must not leave a consumer behind.
process.on('disconnect', () => process.exit(0));

try {
    const server = await serveAmqp(fixtureFactory({
        ...(config.requestStateKey !== undefined && { requestStateKey: config.requestStateKey }),
    }), {
        url: brokerUrl(),
        names: config.names,
        ...(config.maxListenMs !== undefined && { maxListenMs: config.maxListenMs }),
        shutdownGraceMs: 5_000,
        recovery: { initialDelayMs: 50, maxDelayMs: 1_000 },
    });
    server.on('dispatch', (d) => {
        void send({ type: 'dispatch', dispatch: { messageId: d.messageId, method: d.method, tool: d.method === 'tools/call' ? d.name : undefined } });
    });
    server.on('error', () => undefined); // reported to the exchange events; nothing else to do here

    process.on('message', (raw) => {
        const command = raw as Command;
        void (async () => {
            switch (command.op) {
                case 'sync':
                    break;
                case 'stopConsuming':
                    await server.stopConsuming();
                    break;
                case 'changed':
                    server.bus.publish({ kind: command.kind } as ServerEvent);
                    break;
                case 'stop':
                    await server.close();
                    await send({ type: 'reply', id: command.id });
                    process.exit(0);
            }
            await send({ type: 'reply', id: command.id });
        })();
    });
    await send({ type: 'ready', instance: server.instance });
} catch (err) {
    await send({ type: 'failed', error: err instanceof Error ? `${err.name}: ${err.message}` : String(err) });
    process.exit(1);
}
