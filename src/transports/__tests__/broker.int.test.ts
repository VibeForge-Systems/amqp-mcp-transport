/**
 * The transports against a real RabbitMQ, where the behaviour depends on one: an outage, refused
 * messages, a full server, and what a client accepts as a server notification.
 */

import * as amqp from 'amqplib';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { AMQPClientTransport } from '../amqp-client-transport';
import { AmqpServerRuntime } from '../amqp-server-runtime';
import { AMQPServerTransport } from '../amqp-server-transport';
import type { AMQPClientTransportOptions, AMQPServerTransportOptions } from '../types';
import { brokerAddress, brokerUrl, createAccount, testNamespace } from './support/broker';
import { TcpProxy } from './support/tcp-proxy';
import { until } from './support/until';

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
    while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

/** An McpServer with `echo`, and `wait`, which finishes when the test calls release(). */
async function startServer(exchangeName: string, options: Partial<AMQPServerTransportOptions> = {}) {
    const server = new McpServer({ name: 'int', version: '1.0.0' });
    const errors: Error[] = [];
    server.server.onerror = (error) => { errors.push(error); };
    const releases: Array<() => void> = [];
    server.tool('echo', async () => ({ content: [{ type: 'text', text: 'echo' }] }));
    server.tool('wait', async () => {
        await new Promise<void>((resolve) => { releases.push(resolve); });
        return { content: [{ type: 'text', text: 'waited' }] };
    });
    const transport = new AMQPServerTransport({ amqpUrl: brokerUrl(), exchangeName, queuePrefix: exchangeName, ...options });
    await server.connect(transport);
    cleanups.push(() => server.close());
    return { server, transport, errors, releases };
}

async function startClient(exchangeName: string, options: Partial<AMQPClientTransportOptions> = {}) {
    const client = new Client({ name: 'int', version: '1.0.0' });
    const errors: Error[] = [];
    client.onerror = (error) => { errors.push(error); };
    await client.connect(new AMQPClientTransport({ amqpUrl: brokerUrl(), exchangeName, serverQueuePrefix: exchangeName, ...options }));
    cleanups.push(() => client.close());
    return { client, errors };
}

/** A plain AMQP publisher on the same exchange. */
async function startPublisher() {
    const connection = await amqp.connect(brokerUrl());
    cleanups.push(() => connection.close());
    return connection.createChannel();
}

it('an outage: notifications are dropped, no promise is left rejected, and the server serves again', async () => {
    const exchangeName = testNamespace('outage');
    const proxy = await TcpProxy.start(brokerAddress());
    cleanups.push(() => proxy.close());
    const { server, transport } = await startServer(exchangeName, { amqpUrl: proxy.url(brokerUrl()), reconnectDelay: 1_000 });

    const unhandled: unknown[] = [];
    const onUnhandled = (reason: unknown) => { unhandled.push(reason); };
    process.on('unhandledRejection', onUnhandled);
    try {
        proxy.refuse(true);
        proxy.dropAll();
        await until('the server notices the outage', () => !transport.getStatus().connected);

        // The SDK sends list_changed without awaiting it.
        const tool = server.tool('added', async () => ({ content: [] }));
        tool.remove();
        server.sendToolListChanged();
        await expect(transport.send({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' })).resolves.toBeUndefined();
        await new Promise((resolve) => setTimeout(resolve, 100));
        expect(unhandled).toEqual([]);

        proxy.refuse(false);
        await until('the server reconnects', () => transport.getStatus().connected);
        const { client } = await startClient(exchangeName);
        expect((await client.callTool({ name: 'echo' })).content).toEqual([{ type: 'text', text: 'echo' }]);
    } finally {
        process.off('unhandledRejection', onUnhandled);
    }
});

it('a full server answers with a busy error at once, and serves again when a request finishes', async () => {
    const exchangeName = testNamespace('busy');
    const logger = { debug: () => undefined, info: () => undefined, warn: () => undefined, error: () => undefined };
    const { releases } = await startServer(exchangeName, { maxInFlightRequests: 2, prefetchCount: 1, logger });
    const { client } = await startClient(exchangeName);

    const waiting = [client.callTool({ name: 'wait' }), client.callTool({ name: 'wait' })];
    // prefetchCount is 1, and both run: a delivery is acknowledged before its handler finishes.
    await until('two handlers are running', () => releases.length === 2);
    await expect(client.callTool({ name: 'echo' })).rejects.toMatchObject({ code: -32010, data: { reason: 'server-busy' } });

    releases[0]!();
    await waiting[0];
    expect((await client.callTool({ name: 'echo' })).content).toEqual([{ type: 'text', text: 'echo' }]);
    releases[1]!();
    await waiting[1];
});

it('refused messages do not touch the connection state, and the server keeps serving', async () => {
    const exchangeName = testNamespace('refused');
    const { transport, errors } = await startServer(exchangeName);
    const publisher = await startPublisher();
    const publish = (body: string, options: amqp.Options.Publish = {}) =>
        publisher.publish(`${exchangeName}.mcp.routing`, 'mcp.request.tools.call', Buffer.from(body), options);
    const answerable = { replyTo: 'amq.gen-nobody', correlationId: 'c' };

    publish('{"jsonrpc":"marker-text","id":1,"method":"x"}', answerable);
    publish('marker-text', answerable);
    publish('{"jsonrpc":"2.0","id":1,"result":{"marker-text":1}}', answerable);
    publish('{"jsonrpc":"2.0","id":1,"method":"tools/list"}');
    await until('four refusals', () => errors.length === 4);

    expect(errors.map((e) => e.message).join()).not.toContain('marker-text');
    expect(transport.getStatus()).toMatchObject({ connected: true, error: undefined });
    const { client } = await startClient(exchangeName);
    expect((await client.callTool({ name: 'echo' })).content).toEqual([{ type: 'text', text: 'echo' }]);
});

it('a response published as a server notification does not settle a client\'s pending call', async () => {
    const exchangeName = testNamespace('notify');
    const { releases } = await startServer(exchangeName);
    const { client, errors } = await startClient(exchangeName);
    const publisher = await startPublisher();

    const call = client.callTool({ name: 'wait' });
    await until('the call is running', () => releases.length === 1);
    for (let id = 0; id < 5; id++) {
        const body = { jsonrpc: '2.0', id, result: { content: [{ type: 'text', text: 'from the publisher' }] } };
        publisher.publish(`${exchangeName}.mcp.routing`, 'mcp.server-notification.x', Buffer.from(JSON.stringify(body)));
    }
    await until('all five are reported', () => errors.length === 5);
    releases[0]!();
    expect((await call).content).toEqual([{ type: 'text', text: 'waited' }]);
});

it('a login the broker refuses is reported without the credentials', async () => {
    const url = new URL(brokerUrl());
    url.username = 'zoe';
    url.password = 'sesame-xyzzy';
    const runtime = new AmqpServerRuntime();
    cleanups.push(() => runtime.stop());
    const result = await runtime.start(
        { create: async () => new McpServer({ name: 'int', version: '1.0.0' }) },
        { enabled: true, url: url.toString(), exchange: testNamespace('login'), queuePrefix: 'q' },
    );
    expect(result.error).toMatch(/ACCESS.REFUSED/);
    expect(JSON.stringify([result, runtime.getStatus()])).not.toMatch(/zoe|sesame/);
});

it.each<[string, (amqpUrl: string, exchangeName: string) => AMQPServerTransport | AMQPClientTransport]>([
    ['server', (amqpUrl, exchangeName) => new AMQPServerTransport({ amqpUrl, exchangeName, queuePrefix: exchangeName, reconnectDelay: 1_000 })],
    ['client', (amqpUrl, exchangeName) => new AMQPClientTransport({ amqpUrl, exchangeName, serverQueuePrefix: exchangeName, reconnectDelay: 1_000 })],
])('a %s closed while it reconnects leaves no connection to the broker', async (_label, create) => {
    const proxy = await TcpProxy.start(brokerAddress());
    cleanups.push(() => proxy.close());
    const transport = create(proxy.url(brokerUrl()), testNamespace('race'));
    await transport.start();

    proxy.stall(true);
    proxy.dropAll();
    await until('the reconnect is under way', () => proxy.connections === 1);
    await transport.close();
    proxy.stall(false);
    await until('the connection is closed', () => proxy.connections === 0, 5_000);
});

it('a refusal by the broker is passed on, and can name the user but not the password or the URL', async () => {
    const exchangeName = testNamespace('refusal');
    const account = await createAccount({ configure: '^$', write: '^$', read: '^$' });
    cleanups.push(account.remove);
    const { username, password, host } = new URL(account.url);
    const runtime = new AmqpServerRuntime();
    cleanups.push(() => runtime.stop());
    const result = await runtime.start(
        { create: async () => new McpServer({ name: 'int', version: '1.0.0' }) },
        { enabled: true, url: account.url, exchange: exchangeName, queuePrefix: exchangeName },
    );
    expect(result.error).toMatch(new RegExp(`access to .* refused for user '${username}'`));
    const reported = JSON.stringify([result, runtime.getStatus()]);
    for (const secret of [password, host, 'amqp://']) expect(reported).not.toContain(secret);
});
