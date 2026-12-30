/**
 * What a client can and cannot reach through the server, and what happens when the shared exchange
 * disappears, against a real RabbitMQ.
 */

import * as amqp from 'amqplib';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { AMQPClientTransport } from '../amqp-client-transport';
import { AMQPServerTransport } from '../amqp-server-transport';
import { getAmqpErrorKind } from '../errors';
import type { AMQPServerTransportOptions } from '../types';
import { brokerUrl, createAccount, testNamespace } from './support/broker';
import { until } from './support/until';

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
    while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

async function startServer(exchangeName: string, options: Partial<AMQPServerTransportOptions> = {}) {
    const server = new McpServer({ name: 'int', version: '1.0.0' });
    const errors: Error[] = [];
    const warnings: string[] = [];
    const received: string[] = [];
    server.server.onerror = (error) => { errors.push(error); };
    server.server.fallbackNotificationHandler = async ({ method }) => { received.push(method); };
    server.tool('echo', async () => ({ content: [{ type: 'text', text: 'echo' }] }));
    const logger = { debug: () => undefined, info: () => undefined, warn: (m: string) => { warnings.push(m); }, error: () => undefined };
    const transport = new AMQPServerTransport({
        amqpUrl: brokerUrl(), exchangeName, queuePrefix: exchangeName, reconnectDelay: 1_000, bindingCheckInterval: 1_000, logger, ...options,
    });
    await server.connect(transport);
    cleanups.push(() => server.close());
    return { transport, errors, warnings, received };
}

async function startClient(exchangeName: string, amqpUrl = brokerUrl()) {
    const client = new Client({ name: 'int', version: '1.0.0' });
    const errors: Error[] = [];
    client.onerror = (error) => { errors.push(error); };
    cleanups.push(() => client.close());
    await client.connect(new AMQPClientTransport({ amqpUrl, exchangeName, serverQueuePrefix: exchangeName }));
    return { client, errors };
}

async function startChannel() {
    const connection = await amqp.connect(brokerUrl());
    cleanups.push(() => connection.close());
    return connection.createChannel();
}

const echo = [{ type: 'text', text: 'echo' }];
const callEcho = async (client: Client) => (await client.callTool({ name: 'echo' })).content;
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const routing = (exchangeName: string) => `${exchangeName}.mcp.routing`;

/** A client account with exactly the permissions SECURITY.md gives. */
async function clientAccount(exchangeName: string, limitTopics = false) {
    const allowed = `^(amq\\.gen-.*|${exchangeName}\\.mcp\\.routing)$`;
    const account = await createAccount(
        { configure: '^amq\\.gen-.*$', write: allowed, read: allowed },
        limitTopics
            ? {
                exchange: routing(exchangeName),
                write: '^mcp\\.(request|client-notification)\\.',
                read: '^mcp\\.server-notification\\.',
            }
            : undefined,
    );
    cleanups.push(account.remove);
    return account.url;
}

it('a request that names an application queue leaves that queue empty', async () => {
    const exchangeName = testNamespace('reply');
    const { errors } = await startServer(exchangeName);
    const channel = await startChannel();
    const { queue } = await channel.assertQueue(`${exchangeName}.orders`, { exclusive: true });
    channel.publish(routing(exchangeName), 'mcp.request.tools.list', Buffer.from('{"jsonrpc":"2.0","id":1,"method":"tools/list"}'), {
        replyTo: queue, correlationId: 'c',
    });
    await until('the refusal', () => errors.length === 1);
    expect(errors[0]!.message).toMatch(/not an allowed reply queue/);
    expect(getAmqpErrorKind(errors[0])).toBe('message'); // as the SDK passes it on
    await pause(200);
    expect((await channel.checkQueue(queue)).messageCount).toBe(0);
});

it('a client that uses the broker\'s direct reply-to gets its answer', async () => {
    const exchangeName = testNamespace('direct');
    await startServer(exchangeName);
    const channel = await startChannel();
    const answers: string[] = [];
    await channel.consume('amq.rabbitmq.reply-to', (message) => { answers.push(message!.content.toString()); }, { noAck: true });
    channel.publish(routing(exchangeName), 'mcp.request.ping', Buffer.from('{"jsonrpc":"2.0","id":7,"method":"ping"}'), {
        replyTo: 'amq.rabbitmq.reply-to', correlationId: 'c',
    });
    await until('the answer', () => answers.length === 1);
    expect(JSON.parse(answers[0]!)).toEqual({ jsonrpc: '2.0', id: 7, result: {} });
});

it.each<[string, (channel: amqp.Channel, exchange: string) => Promise<unknown>]>([
    ['deleted', async () => undefined],
    ['deleted and declared again', (channel, exchange) => channel.assertExchange(exchange, 'topic', { durable: true })],
    ['declared again with another queue bound to requests', async (channel, exchange) => {
        await channel.assertExchange(exchange, 'topic', { durable: true });
        const { queue } = await channel.assertQueue('', { exclusive: true });
        await channel.bindQueue(queue, exchange, 'mcp.request.#');
    }],
])('an exchange that is %s: the server reports it, binds again, and serves', async (_label, then) => {
    const exchangeName = testNamespace('lost');
    const { transport } = await startServer(exchangeName);
    const channel = await startChannel();
    await channel.deleteExchange(routing(exchangeName));
    await then(channel, routing(exchangeName));

    await until('the server reports that it is not connected', () => !transport.getStatus().connected);
    expect(transport.getStatus().error).toMatch(/no longer bound/);
    await until('the server is bound again', () => transport.getStatus().connected);
    const { client } = await startClient(exchangeName);
    expect(await callEcho(client)).toEqual(echo);
});

it('an exchange declared again with another type: the server reports why, and serves once it is gone', async () => {
    const exchangeName = testNamespace('retyped');
    const { transport, errors } = await startServer(exchangeName, { maxReconnectAttempts: 100 });
    const channel = await startChannel();
    await channel.deleteExchange(routing(exchangeName));
    await channel.assertExchange(routing(exchangeName), 'direct', { durable: true });

    await until('the server reports the mismatch', () => /PRECONDITION.FAILED/.test(transport.getStatus().error ?? ''));
    expect(transport.getStatus().connected).toBe(false);
    expect(new Set(errors.map(getAmqpErrorKind))).toEqual(new Set(['connection']));

    await channel.deleteExchange(routing(exchangeName));
    await until('the server is bound again', () => transport.getStatus().connected);
    const { client } = await startClient(exchangeName);
    expect(await callEcho(client)).toEqual(echo);
});

it('the binding check reaches no client and no handler', async () => {
    const exchangeName = testNamespace('quiet');
    const { transport, errors, received } = await startServer(exchangeName);
    const { client, errors: clientErrors } = await startClient(exchangeName);
    const notified: string[] = [];
    client.fallbackNotificationHandler = async ({ method }) => { notified.push(method); };

    const channel = await startChannel();
    const { queue } = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(queue, routing(exchangeName), 'mcp.server-notification.#');
    const { queue: requests } = await channel.assertQueue('', { exclusive: true });
    await channel.bindQueue(requests, routing(exchangeName), 'mcp.request.binding-check');
    await pause(3_500);

    // Checks were published, and nothing a client binds received one.
    expect((await channel.checkQueue(requests)).messageCount).toBeGreaterThan(0);
    expect((await channel.checkQueue(queue)).messageCount).toBe(0);
    expect([...errors, ...clientErrors, ...received, ...notified]).toEqual([]);
    expect(transport.getStatus().connected).toBe(true);
});

it('two servers on one exchange ignore each other\'s checks', async () => {
    const exchangeName = testNamespace('pair');
    const first = await startServer(exchangeName);
    const second = await startServer(exchangeName);
    await pause(3_500);
    expect([...first.errors, ...second.errors]).toEqual([]);
    expect([first, second].map((s) => s.transport.getStatus().connected)).toEqual([true, true]);
});

it('a client works with an account that may not configure the exchange', async () => {
    const exchangeName = testNamespace('account');
    const url = await clientAccount(exchangeName);
    await expect(startClient(exchangeName, url)).rejects.toThrow(/Start the server/);
    await startServer(exchangeName);
    const { client, errors } = await startClient(exchangeName, url);
    expect(await callEcho(client)).toEqual(echo);
    expect(errors).toEqual([]);
});

it('the topic permissions SECURITY.md gives a client are enough for it, and no more', async () => {
    const exchangeName = testNamespace('topics');
    await startServer(exchangeName);
    const url = await clientAccount(exchangeName, true);
    const { client } = await startClient(exchangeName, url);
    expect(await callEcho(client)).toEqual(echo);

    const refused = async (action: (channel: amqp.Channel, queue: string) => Promise<unknown>) => {
        const connection = await amqp.connect(url);
        cleanups.push(() => connection.close());
        const channel = await connection.createChannel();
        const closed = new Promise<{ code: number }>((resolve) => channel.on('error', resolve));
        const { queue } = await channel.assertQueue('', { exclusive: true });
        await action(channel, queue).catch(() => undefined);
        expect((await closed).code).toBe(403);
    };
    await refused((channel, queue) => channel.bindQueue(queue, routing(exchangeName), 'mcp.request.#'));
    await refused(async (channel) => channel.publish(routing(exchangeName), 'mcp.server-notification.x', Buffer.from('{}')));
    await refused(async (channel, queue) => channel.sendToQueue(queue, Buffer.from('{}')));
    await refused((channel) => channel.deleteExchange(routing(exchangeName)));
});

it('a client that may configure the exchange can still start before the server', async () => {
    const exchangeName = testNamespace('first');
    const transport = new AMQPClientTransport({ amqpUrl: brokerUrl(), exchangeName, serverQueuePrefix: exchangeName });
    cleanups.push(() => transport.close());
    await transport.start();
    const answers: unknown[] = [];
    transport.onmessage = (message) => { answers.push(message); };
    await startServer(exchangeName);
    await transport.send({ jsonrpc: '2.0', id: 1, method: 'ping' });
    await until('the answer', () => answers.length === 1);
});

it('a server account that may not publish the check keeps serving, with one warning', async () => {
    const exchangeName = testNamespace('topic');
    // A topic permission can name only an exchange that exists.
    await (await startChannel()).assertExchange(routing(exchangeName), 'topic', { durable: true });
    // The server permissions SECURITY.md gives.
    const own = `${exchangeName}\\.requests\\..*|${exchangeName}\\.mcp\\.routing`;
    const account = await createAccount(
        { configure: `^(${own})$`, write: `^(${own}|amq\\.default)$`, read: `^(${own})$` },
        { exchange: routing(exchangeName), write: '^mcp\\.server-notification\\.', read: '.*' },
    );
    cleanups.push(account.remove);
    const { transport, errors, warnings } = await startServer(exchangeName, { amqpUrl: account.url });
    await until('the warning', () => warnings.length > 0);
    await pause(1_500);
    expect(warnings).toEqual([expect.stringMatching(/Binding check disabled/)]);
    expect(errors).toEqual([]);
    expect(transport.getStatus().connected).toBe(true);
    const { client } = await startClient(exchangeName);
    expect(await callEcho(client)).toEqual(echo);
});
