/**
 * Transport contract pins, ported from MCP Open Discovery
 * (testing/test_amqp_transport.js, test_amqp_consumer_cancel.js and the
 * broker-free cases of test_amqp_extension_contract.js).
 *
 * Each `describe` names the docs/TRANSPORT_CONTRACT.md clause it carries.
 * The cross-client leak guard (§2) is the one to read first: a change that
 * weakens it reintroduces a confidentiality defect, so keep its assertions
 * about values the transport produced, not constants.
 *
 * No broker: `_connectFn` replaces amqplib.connect wholesale, so the fixed
 * queue/exchange names below never leave the process.
 */

import { AMQPClientTransport } from "../amqp-client-transport";
import { AMQPServerTransport } from "../amqp-server-transport";
import { AmqpServerRuntime, type RuntimeManagedTransport } from "../amqp-server-runtime";
import { getAmqpErrorKind } from "../errors";
import type { AmqpRecoveryStatus, AmqpRuntimeConfig, AmqpTransportStatus, ConnectableServer, JSONRPCMessage, Transport } from "../types";

// ─── Mock broker ────────────────────────────────────────────────────────────

type Handler = (message: unknown) => void;

function createMockChannel() {
    const consumers = new Map<string, Handler>();
    const events = new Map<string, (value?: unknown) => void>();
    let queueSeq = 0;
    return {
        published: [] as Array<{ exchange: string; routingKey: string; content: Buffer; options: Record<string, unknown> }>,
        sentToQueue: [] as Array<{ queue: string; content: Buffer; options: Record<string, unknown> }>,
        assertedExchanges: [] as Array<{ exchange: string; type: string; options: Record<string, unknown> }>,
        checkedExchanges: [] as string[],
        assertedQueues: [] as Array<{ queue: string; options: Record<string, unknown> }>,
        bindings: [] as Array<{ queue: string; exchange: string; pattern: string }>,
        acked: [] as unknown[],
        nacked: [] as Array<{ message: unknown; allUpTo: boolean; requeue: boolean }>,
        on(event: string, listener: (value?: unknown) => void) { events.set(event, listener); },
        emit(event: string, value?: unknown) { events.get(event)?.(value); },
        async prefetch() {},
        async assertExchange(exchange: string, type: string, options: Record<string, unknown>) {
            this.assertedExchanges.push({ exchange, type, options });
        },
        async checkExchange(exchange: string) { this.checkedExchanges.push(exchange); },
        async assertQueue(queue: string, options: Record<string, unknown>) {
            const resolved = queue || `amq.gen-${++queueSeq}`;
            this.assertedQueues.push({ queue: resolved, options });
            return { queue: resolved };
        },
        async bindQueue(queue: string, exchange: string, pattern: string) {
            this.bindings.push({ queue, exchange, pattern });
        },
        async consume(queue: string, handler: Handler) {
            consumers.set(queue, handler);
            return { consumerTag: `consumer-${queue}` };
        },
        publish(exchange: string, routingKey: string, content: Buffer, options: Record<string, unknown> = {}) {
            this.published.push({ exchange, routingKey, content, options });
            return true;
        },
        sendToQueue(queue: string, content: Buffer, options: Record<string, unknown> = {}) {
            this.sentToQueue.push({ queue, content, options });
            return true;
        },
        ack(message: unknown) { this.acked.push(message); },
        nack(message: unknown, allUpTo: boolean, requeue: boolean) { this.nacked.push({ message, allUpTo, requeue }); },
        async close() {},
        deliver(queue: string, body: unknown, properties: Record<string, unknown> = {}) {
            const handler = consumers.get(queue);
            if (!handler) throw new Error(`No consumer registered for ${queue}`);
            const content = Buffer.isBuffer(body) ? body : Buffer.from(JSON.stringify(body));
            handler({ content, properties, fields: { deliveryTag: 1 } });
        },
        cancelConsumer(queue: string) { consumers.get(queue)?.(null); },
    };
}

type MockChannel = ReturnType<typeof createMockChannel>;

function createMockConnection(channel: MockChannel, { emitCloseOnClose = false } = {}) {
    const events = new Map<string, (value?: unknown) => void>();
    return {
        closedCount: 0,
        async createChannel() { return channel; },
        on(event: string, listener: (value?: unknown) => void) { events.set(event, listener); },
        emit(event: string, value?: unknown) { events.get(event)?.(value); },
        async close() {
            this.closedCount += 1;
            if (emitCloseOnClose) this.emit('close');
        },
    };
}

const serverOptions = {
    amqpUrl: 'amqp://guest:guest@localhost:5672',
    exchangeName: 'test.exchange',
    queuePrefix: 'test.queue',
    messageTTL: 60_000,
    queueTTL: 120_000,
};

const clientBase = { amqpUrl: 'amqp://localhost', serverQueuePrefix: 'test.queue', exchangeName: 'test.exchange' };

async function startServer(connectionOptions?: { emitCloseOnClose?: boolean }) {
    const channel = createMockChannel();
    const connection = createMockConnection(channel, connectionOptions);
    const transport = new AMQPServerTransport(serverOptions);
    transport._connectFn = async () => connection as any;
    await transport.start();
    const queueName = `test.queue.requests.${transport.sessionId}`;
    return { transport, channel, connection, queueName };
}

function bodyOf(entry: { content: Buffer }): Record<string, unknown> {
    return JSON.parse(entry.content.toString());
}

const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

// ─── §1 Endpoint, not session ───────────────────────────────────────────────

describe('§1 endpoint is one exclusive queue with exactly two bindings', () => {
    it('binds the request and client-notification namespaces, and nothing else', async () => {
        const { transport, channel, queueName } = await startServer();
        expect(channel.assertedQueues).toHaveLength(1);
        expect(channel.assertedQueues[0]).toMatchObject({
            queue: queueName,
            options: { durable: false, exclusive: true, autoDelete: true },
        });
        expect(channel.bindings.map((b) => b.pattern).sort()).toEqual(['mcp.client-notification.#', 'mcp.request.#']);
        expect(channel.bindings.every((b) => b.exchange === 'test.exchange.mcp.routing')).toBe(true);
        await transport.close();
    });

    it('never binds the old shared namespace or its own server-notification namespace', async () => {
        const { transport, channel } = await startServer();
        const patterns = channel.bindings.map((b) => b.pattern);
        expect(patterns).not.toContain('mcp.notification.#');
        expect(patterns.some((p) => p.startsWith('mcp.server-notification'))).toBe(false);
        await transport.close();
    });
});

// ─── §2 Per-request correlation (cross-client leak guard) ───────────────────

describe('§2 per-request correlation', () => {
    it('two concurrent clients using id 1 each get their own response at their own replyTo', async () => {
        const { transport, channel, queueName } = await startServer();
        const received: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { received.push(message); };

        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/list' }, { correlationId: 'c1', replyTo: 'amq.gen-q1' });
        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/list' }, { correlationId: 'c2', replyTo: 'amq.gen-q2' });

        expect(received).toHaveLength(2);
        const internalId1 = (received[0] as { id: string }).id;
        const internalId2 = (received[1] as { id: string }).id;
        expect(internalId1).not.toBe(1);
        expect(internalId1).not.toBe(internalId2);

        // Respond in reverse order: routing must follow the id, not arrival order.
        await transport.send({ jsonrpc: '2.0', id: internalId2, result: { ok: 2 } } as JSONRPCMessage, { relatedRequestId: internalId2 });
        await transport.send({ jsonrpc: '2.0', id: internalId1, result: { ok: 1 } } as JSONRPCMessage, { relatedRequestId: internalId1 });

        expect(channel.sentToQueue).toHaveLength(2);
        const byQueue = new Map(channel.sentToQueue.map((s) => [s.queue, s]));
        expect(byQueue.get('amq.gen-q1')?.options.correlationId).toBe('c1');
        expect(byQueue.get('amq.gen-q2')?.options.correlationId).toBe('c2');
        expect(bodyOf(byQueue.get('amq.gen-q1')!)).toMatchObject({ id: 1, result: { ok: 1 } });
        expect(bodyOf(byQueue.get('amq.gen-q2')!)).toMatchObject({ id: 1, result: { ok: 2 } });
        await transport.close();
    });

    it('the endpoint-instance id never reaches the wire', async () => {
        const { transport, channel, queueName } = await startServer();
        let seen: JSONRPCMessage | undefined;
        transport.onmessage = (message) => { seen = message; };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 'abc', method: 'tools/list' }, { correlationId: 'c', replyTo: 'amq.gen-r' });
        const internalId = (seen as { id: string }).id;
        await transport.send({ jsonrpc: '2.0', id: internalId, result: {} } as JSONRPCMessage, { relatedRequestId: internalId });
        await transport.send({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' } as JSONRPCMessage);

        const wire = [...channel.sentToQueue, ...channel.published]
            .map((e) => e.content.toString() + JSON.stringify(e.options))
            .join('\n');
        expect(wire).not.toContain(transport.sessionId);
        expect(wire).not.toContain(internalId);
        await transport.close();
    });

    it.each([
        ['neither property', {}],
        ['no correlationId', { replyTo: 'amq.gen-r' }],
        ['no replyTo', { correlationId: 'c' }],
        ['empty properties', { correlationId: '', replyTo: '' }],
    ])('a request with %s is refused before the server sees it', async (_label, properties) => {
        const { transport, channel, queueName } = await startServer();
        const seen = jest.fn();
        const onerror = jest.fn();
        transport.onmessage = seen;
        transport.onerror = onerror;
        // An id in the form of this server's own internal ids, which must never enter the SDK.
        channel.deliver(queueName, { jsonrpc: '2.0', id: `amqp-${transport.sessionId}-1`, method: 'tools/call' }, properties);
        expect(seen).not.toHaveBeenCalled();
        expect(onerror.mock.calls[0]![0].message).toMatch(/without both replyTo and correlationId/);
        expect(channel.nacked).toEqual([expect.objectContaining({ requeue: false })]);
        expect(channel.sentToQueue).toHaveLength(0);
        await transport.close();
    });

    it('a routing entry is consumed by exactly one response', async () => {
        const { transport, channel, queueName } = await startServer();
        let seen: JSONRPCMessage | undefined;
        transport.onmessage = (message) => { seen = message; };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 9, method: 'tools/call' }, { correlationId: 'c9', replyTo: 'amq.gen-r9' });
        const internalId = (seen as { id: string }).id;
        await transport.send({ jsonrpc: '2.0', id: internalId, result: {} } as JSONRPCMessage, { relatedRequestId: internalId });
        await expect(transport.send({ jsonrpc: '2.0', id: internalId, result: {} } as JSONRPCMessage, { relatedRequestId: internalId }))
            .rejects.toThrow(/No routing info/);
        expect(channel.sentToQueue).toHaveLength(1);
        await transport.close();
    });
});

// ─── §2 Cancellation (BINDING §11 rule 5, transport PR #46) ─────────────────
//
// Before 1.5.0 the server rewrote a request's id to an internal one and left the id inside a
// cancellation alone, so the SDK never found the handler to abort. A cancellation now names its
// request by header mcp-request-message-id, holding the request's correlationId.

describe('§2 cancellation is matched by the request\'s correlationId', () => {
    const cancel = (requestId: unknown) => ({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId, reason: 'gave up' } });
    const keyed = (correlationId: string, extra: Record<string, unknown> = {}) => ({ headers: { 'mcp-request-message-id': correlationId }, ...extra });

    it('two clients both cancelling id 0: each cancellation reaches only its own request', async () => {
        const { transport, channel, queueName } = await startServer();
        const received: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { received.push(message); };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 0, method: 'tools/call' }, { correlationId: 'corr-A', replyTo: 'amq.gen-qA' });
        channel.deliver(queueName, { jsonrpc: '2.0', id: 0, method: 'tools/call' }, { correlationId: 'corr-B', replyTo: 'amq.gen-qB' });
        const [internalA, internalB] = received.map((m) => (m as { id: string }).id);

        channel.deliver(queueName, cancel(0), keyed('corr-B'));
        channel.deliver(queueName, cancel(0), keyed('corr-A'));

        expect(received.slice(2).map((m) => (m as unknown as { params: { requestId: unknown } }).params.requestId)).toEqual([internalB, internalA]);
        expect((received[2] as unknown as { params: { reason: string } }).params.reason).toBe('gave up');
        await transport.close();
    });

    it('a cancellation without the header, or naming no request in flight, is dropped, never passed on', async () => {
        const { transport, channel, queueName } = await startServer();
        const received: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { received.push(message); };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 0, method: 'tools/call' }, { correlationId: 'corr-A', replyTo: 'amq.gen-qA' });
        const internalA = (received[0] as { id: string }).id;

        channel.deliver(queueName, cancel(0));
        channel.deliver(queueName, cancel(internalA)); // a client that guessed the internal id
        channel.deliver(queueName, cancel(0), keyed('corr-unknown'));
        channel.deliver(queueName, cancel(0), keyed('corr-a')); // exact match only

        expect(received).toHaveLength(1);
        expect(channel.acked).toHaveLength(5);
        expect(channel.nacked).toHaveLength(0);

        // Once answered, the request is gone, and so is anything a late cancellation could match.
        await transport.send({ jsonrpc: '2.0', id: internalA, result: {} } as JSONRPCMessage, { relatedRequestId: internalA });
        channel.deliver(queueName, cancel(0), keyed('corr-A'));
        expect(received).toHaveLength(1);
        await transport.close();
    });

    it('when both carry user_id, a cancellation from another principal is dropped', async () => {
        const { transport, channel, queueName } = await startServer();
        const received: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { received.push(message); };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 0, method: 'tools/call' }, { correlationId: 'corr-A', replyTo: 'amq.gen-qA', userId: 'alice' });

        channel.deliver(queueName, cancel(0), keyed('corr-A', { userId: 'mallory' }));
        expect(received).toHaveLength(1);
        channel.deliver(queueName, cancel(0), keyed('corr-A', { userId: 'alice' }));
        expect(received).toHaveLength(2);
        await transport.close();
    });

    it('a cancellation without user_id does not cancel a request that carried one', async () => {
        const { transport, channel, queueName } = await startServer();
        const received: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { received.push(message); };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 0, method: 'tools/call' }, { correlationId: 'corr-A', replyTo: 'amq.gen-A', userId: 'alice' });
        channel.deliver(queueName, cancel(0), keyed('corr-A'));
        expect(received).toHaveLength(1);
        await transport.close();
    });

    it('a request by another principal with the same correlationId does not hide the one to cancel', async () => {
        const { transport, channel, queueName } = await startServer();
        const received: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { received.push(message); };
        for (const userId of ['mallory', 'alice']) {
            channel.deliver(queueName, { jsonrpc: '2.0', id: 0, method: 'tools/call' }, { correlationId: 'corr-A', replyTo: 'amq.gen-A', userId });
        }
        channel.deliver(queueName, cancel(0), keyed('corr-A', { userId: 'alice' }));
        const { requestId } = (received[2] as unknown as { params: { requestId: string } }).params;
        expect(requestId).toBe((received[1] as { id: string }).id);
        await transport.close();
    });

    it('through the real SDK server: the cancelled handler\'s signal aborts, the other client\'s call completes', async () => {
        const { McpServer } = await import('@modelcontextprotocol/sdk/server/mcp.js');
        const { transport, channel, queueName } = await startServer();
        const server = new McpServer({ name: 'cancel-contract', version: '1.0.0' });
        const signals = new Map<string, AbortSignal>();
        let release!: () => void;
        const released = new Promise<void>((resolve) => { release = resolve; });
        server.tool('slow', async (extra) => {
            signals.set(`call-${signals.size}`, extra.signal);
            await released;
            return { content: [{ type: 'text', text: 'done' }] };
        });
        await server.connect(transport as any);

        const call = { jsonrpc: '2.0', id: 0, method: 'tools/call', params: { name: 'slow', arguments: {} } };
        channel.deliver(queueName, call, { correlationId: 'corr-A', replyTo: 'amq.gen-qA' });
        channel.deliver(queueName, call, { correlationId: 'corr-B', replyTo: 'amq.gen-qB' });
        await wait(20);
        expect(signals.size).toBe(2);

        channel.deliver(queueName, cancel(0), keyed('corr-A'));
        await wait(20);
        expect(signals.get('call-0')!.aborted).toBe(true);
        expect(signals.get('call-1')!.aborted).toBe(false);

        release();
        await wait(20);
        // The SDK sends nothing for the aborted request; B is answered at its own reply queue.
        expect(channel.sentToQueue.map((s) => s.queue)).toEqual(['amq.gen-qB']);
        expect(bodyOf(channel.sentToQueue[0]!)).toMatchObject({ id: 0, result: { content: [{ text: 'done' }] } });
        await server.close();
    });
});

describe('§2 the server answers only on a reply queue', () => {
    async function startWith(allowedReplyQueues?: string[]) {
        const channel = createMockChannel();
        const transport = new AMQPServerTransport({ ...serverOptions, allowedReplyQueues });
        transport._connectFn = async () => createMockConnection(channel) as any;
        await transport.start();
        const seen: string[] = [];
        const errors: Error[] = [];
        transport.onmessage = (message) => { seen.push((message as { id: string }).id); };
        transport.onerror = (error) => { errors.push(error); };
        const request = (replyTo: string) => channel.deliver(
            `test.queue.requests.${transport.sessionId}`,
            { jsonrpc: '2.0', id: 1, method: 'tools/list' },
            { correlationId: 'c', replyTo },
        );
        return { transport, channel, seen, errors, request };
    }

    it.each(['amq.gen-JzTY20BRgKO-HjmUJj0wLg', 'amq.rabbitmq.reply-to.g1h2AA5yZXBseUAyNzc'])('accepts %s', async (replyTo) => {
        const { transport, channel, seen, request } = await startWith();
        request(replyTo);
        await transport.send({ jsonrpc: '2.0', id: seen[0]!, result: {} } as JSONRPCMessage);
        expect(channel.sentToQueue[0]!.queue).toBe(replyTo);
        await transport.close();
    });

    it.each(['orders', 'amq.gen', 'amq.topic', 'x.amq.gen-1', 'test.queue.replies.1'])('refuses %s, and publishes nothing', async (replyTo) => {
        const { transport, channel, seen, errors, request } = await startWith();
        request(replyTo);
        expect(seen).toEqual([]);
        expect(errors[0]!.message).toMatch(/not an allowed reply queue/);
        expect(channel.nacked).toHaveLength(1);
        expect([...channel.sentToQueue, ...channel.published]).toHaveLength(0);
        await transport.close();
    });

    it('allowedReplyQueues adds exact names and prefixes', async () => {
        const { transport, seen, request } = await startWith(['replies', 'app.replies.*']);
        for (const name of ['replies', 'app.replies.7', 'amq.gen-1', 'replies.7', 'app.replies']) request(name);
        expect(seen).toHaveLength(3);
        await transport.close();
    });

    it('no option allows a queue a server consumes from', async () => {
        const { transport, seen, request } = await startWith(['*', 'test.queue.requests.*']);
        request(`test.queue.requests.${transport.sessionId}`);
        request('test.queue.requests.another-instance');
        expect(seen).toEqual([]);
        request('anything-else');
        expect(seen).toHaveLength(1);
        await transport.close();
    });

    it.each([[['']], [['a*b']], ['name'], [[5]]])('rejects allowedReplyQueues: %j', (value) => {
        expect(() => new AMQPServerTransport({ ...serverOptions, allowedReplyQueues: value as any })).toThrow(/reply queues/);
    });
});

// ─── §2, §6 What the server refuses, and what it holds in memory ────────────

const routesOf = (transport: AMQPServerTransport) =>
    (transport as unknown as { routingInfoStore: Map<unknown, unknown> }).routingInfoStore;

describe('§6 a refused message leaves nothing behind', () => {
    const secret = 'text-of-the-refused-message';
    it.each<[string, unknown]>([
        ['an object id', { jsonrpc: '2.0', id: { a: secret }, method: 'tools/list' }],
        ['an array id', { jsonrpc: '2.0', id: [secret], method: 'tools/list' }],
        ['a null id', { jsonrpc: '2.0', id: null, method: 'tools/list' }],
        ['a boolean id', { jsonrpc: '2.0', id: true, method: 'tools/list' }],
        ['a number id that is not finite', Buffer.from('{"jsonrpc":"2.0","id":1e999,"method":"tools/list"}')],
        ['a string id over 256 characters', { jsonrpc: '2.0', id: secret + 'x'.repeat(256), method: 'tools/list' }],
        ['a result', { jsonrpc: '2.0', id: 1, result: { secret } }],
        ['an error', { jsonrpc: '2.0', id: 1, error: { code: 1, message: secret } }],
        ['a result without an id', { jsonrpc: '2.0', result: { secret } }],
        ['a method and a result', { jsonrpc: '2.0', id: 1, method: 'tools/list', result: { secret } }],
        ['a member JSON-RPC does not have', { jsonrpc: '2.0', id: 1, method: 'tools/list', extra: secret }],
        ['params that are not an object', { jsonrpc: '2.0', id: 1, method: 'tools/list', params: secret }],
        ['a bad jsonrpc value', { jsonrpc: secret, id: 1, method: 'tools/list' }],
        ['no JSON', Buffer.from(secret)],
    ])('%s', async (_label, body) => {
        const { transport, channel, queueName } = await startServer();
        const seen = jest.fn();
        const errors: Error[] = [];
        transport.onmessage = seen;
        transport.onerror = (error) => { errors.push(error); };
        channel.deliver(queueName, body, { correlationId: 'c', replyTo: 'amq.gen-r' });

        expect(seen).not.toHaveBeenCalled();
        expect(channel.nacked).toEqual([expect.objectContaining({ requeue: false })]);
        expect(routesOf(transport).size).toBe(0);
        // Reported once, without quoting the message, and not as the connection's state.
        expect(errors).toHaveLength(1);
        expect(errors[0]!.message).not.toContain('text-of');
        expect(transport.getStatus()).toMatchObject({ connected: true, error: undefined });
        await transport.close();
    });

    it('accepts an id of 256 characters, and restores it on the response', async () => {
        const { transport, channel, queueName } = await startServer();
        let internalId = '';
        transport.onmessage = (message) => { internalId = (message as { id: string }).id; };
        const id = 'i'.repeat(256);
        channel.deliver(queueName, { jsonrpc: '2.0', id, method: 'tools/list' }, { correlationId: 'c', replyTo: 'amq.gen-r' });
        await transport.send({ jsonrpc: '2.0', id: internalId, result: {} } as JSONRPCMessage);
        expect(bodyOf(channel.sentToQueue[0]!).id).toBe(id);
        await transport.close();
    });

    it('1,000 response-shaped messages and 1,000 requests that are then cancelled leave no route', async () => {
        const { transport, channel, queueName } = await startServer();
        const seen: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { seen.push(message); };
        transport.onerror = () => undefined;
        for (let i = 0; i < 1_000; i++) {
            const correlationId = `c${i}`;
            channel.deliver(queueName, { jsonrpc: '2.0', id: i, result: {} }, { correlationId, replyTo: 'amq.gen-r' });
            channel.deliver(queueName, { jsonrpc: '2.0', id: i, method: 'tools/call' }, { correlationId, replyTo: 'amq.gen-r' });
            channel.deliver(
                queueName,
                { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: i } },
                { headers: { 'mcp-request-message-id': correlationId } },
            );
        }
        expect(seen).toHaveLength(2_000); // every request, and its cancellation
        expect(channel.sentToQueue).toHaveLength(0);
        expect(routesOf(transport).size).toBe(0);
        await transport.close();
    });

    it('a cancellation the SDK would ignore is refused, and the request is still answerable', async () => {
        const { transport, channel, queueName } = await startServer();
        const seen: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { seen.push(message); };
        transport.onerror = () => undefined;
        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/call' }, { correlationId: 'c', replyTo: 'amq.gen-r' });
        channel.deliver(
            queueName,
            { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1, reason: 5 } },
            { headers: { 'mcp-request-message-id': 'c' } },
        );
        expect(seen).toHaveLength(1);
        await transport.send({ jsonrpc: '2.0', id: (seen[0] as { id: string }).id, result: {} } as JSONRPCMessage);
        expect(channel.sentToQueue).toHaveLength(1);
        await transport.close();
    });

    it('a handler that throws synchronously leaves no route', async () => {
        const { transport, channel, queueName } = await startServer();
        transport.onmessage = () => { throw new Error('boom'); };
        transport.onerror = () => undefined;
        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/call' }, { correlationId: 'c', replyTo: 'amq.gen-r' });
        expect(routesOf(transport).size).toBe(0);
        await transport.close();
    });
});

describe('§6 requests in progress are limited', () => {
    async function startLimited(limits: { maxInFlightRequests?: number; maxRoutes?: number }) {
        const channel = createMockChannel();
        const warnings: Array<{ message: string; context: unknown }> = [];
        const transport = new AMQPServerTransport({
            ...serverOptions,
            ...limits,
            logger: { ...silentLogger(), warn: (message: string, context?: unknown) => { warnings.push({ message, context }); } },
        });
        transport._connectFn = async () => createMockConnection(channel) as any;
        await transport.start();
        const seen: string[] = [];
        transport.onmessage = (message) => { seen.push((message as { id: string }).id); };
        const request = (i: number) => channel.deliver(
            `test.queue.requests.${transport.sessionId}`,
            { jsonrpc: '2.0', id: i, method: 'tools/call' },
            { correlationId: `c${i}`, replyTo: `amq.gen-${i}` },
        );
        return { transport, channel, seen, request, warnings };
    }

    const busy = { code: -32010, message: expect.stringMatching(/busy/i), data: { reason: 'server-busy' } };

    it('50 requests whose handler never finishes: the limit reaches the server, the rest get a busy error', async () => {
        const { transport, channel, seen, request, warnings } = await startLimited({ maxInFlightRequests: 8 });
        for (let i = 0; i < 50; i++) request(i);

        expect(seen).toHaveLength(8);
        expect(routesOf(transport).size).toBe(8);
        expect(channel.sentToQueue).toHaveLength(42);
        expect(channel.sentToQueue[0]).toMatchObject({ queue: 'amq.gen-8', options: { correlationId: 'c8' } });
        expect(bodyOf(channel.sentToQueue[0]!)).toEqual({ jsonrpc: '2.0', id: 8, error: busy });
        expect(channel.acked).toHaveLength(50);
        expect(channel.nacked).toHaveLength(0);
        // One line, not 42.
        expect(warnings).toEqual([{ message: expect.stringMatching(/limit is reached/), context: { limit: 8, refused: 1 } }]);

        // An answer makes room for one more.
        await transport.send({ jsonrpc: '2.0', id: seen[0]!, result: {} } as JSONRPCMessage);
        request(50);
        request(51);
        expect(seen).toHaveLength(9);
        expect(bodyOf(channel.sentToQueue.at(-1)!)).toEqual({ jsonrpc: '2.0', id: 51, error: busy });
        await transport.close();
    });

    it('defaults to 100 requests in progress', async () => {
        const { transport, seen, request } = await startLimited({});
        for (let i = 0; i < 101; i++) request(i);
        expect(seen).toHaveLength(100);
        await transport.close();
    });

    it('holds at most 10,000 routes by default, however high the in-flight limit', async () => {
        const { transport, channel, seen, request } = await startLimited({ maxInFlightRequests: 1_000_000 });
        for (let i = 0; i < 10_001; i++) request(i);
        expect(seen).toHaveLength(10_000);
        expect(routesOf(transport).size).toBe(10_000);
        expect(bodyOf(channel.sentToQueue[0]!)).toEqual({ jsonrpc: '2.0', id: 10_000, error: busy });
        await transport.close();
    });

    it('maxRoutes lowers the cap', async () => {
        const { transport, seen, request } = await startLimited({ maxRoutes: 3 });
        for (let i = 0; i < 5; i++) request(i);
        expect(seen).toHaveLength(3);
        await transport.close();
    });

    it.each([
        ['maxInFlightRequests', 0], ['maxInFlightRequests', 1.5], ['maxInFlightRequests', NaN],
        ['maxRoutes', 0], ['connectTimeout', -1], ['connectTimeout', NaN], ['connectTimeout', 2 ** 31],
    ])('rejects %s: %p', (option, value) => {
        expect(() => new AMQPServerTransport({ ...serverOptions, [option]: value })).toThrow(/must be an integer/);
    });
});

describe('§6 the server checks that its queue is still bound', () => {
    beforeEach(() => { jest.useFakeTimers(); });
    afterEach(() => { jest.useRealTimers(); });

    async function startChecked(options: { bindingCheckInterval?: number } = {}) {
        const main = createMockChannel();
        const checks = createMockChannel();
        const connection = createMockConnection(main);
        const channels = [main, checks];
        connection.createChannel = async () => channels.shift() ?? createMockChannel();
        const warnings: string[] = [];
        const transport = new AMQPServerTransport({
            ...serverOptions, ...options, logger: { ...silentLogger(), warn: (message: string) => { warnings.push(message); } },
        });
        transport._connectFn = async () => connection as any;
        const errors: Error[] = [];
        const seen: JSONRPCMessage[] = [];
        transport.onerror = (error) => { errors.push(error); };
        transport.onmessage = (message) => { seen.push(message); };
        await transport.start();
        const queue = `test.queue.requests.${transport.sessionId}`;
        // What the broker does with a check while the binding is there.
        const loopBack = (index = -1) => {
            const check = checks.published.at(index)!;
            main.deliver(queue, check.content, check.options);
        };
        return { transport, main, checks, connection, warnings, errors, seen, queue, loopBack };
    }

    it('publishes one small mandatory message per interval, which reaches only the server transport', async () => {
        const { transport, main, checks, errors, seen, loopBack } = await startChecked();
        for (let i = 1; i <= 5; i++) {
            await jest.advanceTimersByTimeAsync(30_000);
            expect(checks.published).toHaveLength(i);
            loopBack();
        }
        expect(checks.published[0]).toMatchObject({
            exchange: 'test.exchange.mcp.routing',
            routingKey: 'mcp.request.binding-check',
            options: { mandatory: true, persistent: false },
        });
        // A notification that means nothing, to any other server that might receive it.
        expect(bodyOf(checks.published[0]!)).toEqual({ jsonrpc: '2.0', method: 'notifications/binding-check' });
        expect(JSON.stringify(checks.published)).not.toContain(transport.sessionId);
        expect(checks.assertedQueues).toHaveLength(0);
        expect([...seen, ...errors, ...main.published, ...main.nacked]).toEqual([]);
        expect(main.acked).toHaveLength(5);
        expect(transport.getStatus().connected).toBe(true);
        await transport.close();
    });

    it('a returned check is a connection failure, and the server binds again', async () => {
        const { transport, checks, errors } = await startChecked();
        await jest.advanceTimersByTimeAsync(30_000);
        checks.emit('return', { properties: checks.published[0]!.options });
        expect(transport.getStatus()).toMatchObject({ connected: false, error: expect.stringMatching(/no longer bound/) });
        expect(errors.map(getAmqpErrorKind)).toEqual(['connection']);
        await jest.advanceTimersByTimeAsync(5_000);
        expect(transport.getStatus()).toMatchObject({ connected: true, error: undefined });
        await transport.close();
    });

    it('a missing exchange is a connection failure', async () => {
        const { transport, checks } = await startChecked();
        await jest.advanceTimersByTimeAsync(30_000);
        checks.emit('error', Object.assign(new Error('Channel closed by server: 404 (NOT-FOUND)'), { code: 404 }));
        expect(transport.getStatus().connected).toBe(false);
        await transport.close();
    });

    it('a check that neither returns nor arrives counts only the second time in a row', async () => {
        const { transport } = await startChecked();
        await jest.advanceTimersByTimeAsync(60_000);
        expect(transport.getStatus().connected).toBe(true);
        await jest.advanceTimersByTimeAsync(30_000);
        expect(transport.getStatus().connected).toBe(false);
        await transport.close();
    });

    it('other deliveries show the binding works while a check waits behind them, and a late check is still recognised', async () => {
        const { transport, main, queue, seen, loopBack } = await startChecked();
        for (let i = 0; i < 6; i++) {
            await jest.advanceTimersByTimeAsync(30_000);
            main.deliver(queue, { jsonrpc: '2.0', method: 'notifications/initialized' });
        }
        expect(transport.getStatus().connected).toBe(true);
        loopBack(0);
        loopBack(4);
        expect(seen).toHaveLength(6);
        await transport.close();
    });

    it('does not judge while the broker has blocked the connection', async () => {
        const { transport, checks, connection } = await startChecked();
        await jest.advanceTimersByTimeAsync(30_000);
        connection.emit('blocked', 'low on memory');
        await jest.advanceTimersByTimeAsync(300_000);
        expect(checks.published).toHaveLength(1);
        expect(transport.getStatus().connected).toBe(true);
        connection.emit('unblocked');
        await jest.advanceTimersByTimeAsync(60_000);
        expect(transport.getStatus().connected).toBe(false);
        await transport.close();
    });

    it('an account that may not publish the check keeps its connection, with one warning', async () => {
        const { transport, checks, warnings, errors } = await startChecked();
        await jest.advanceTimersByTimeAsync(30_000);
        checks.emit('error', Object.assign(new Error('Channel closed by server: 403 (ACCESS-REFUSED)'), { code: 403 }));
        await jest.advanceTimersByTimeAsync(300_000);
        expect(transport.getStatus().connected).toBe(true);
        expect(errors).toEqual([]);
        expect(warnings).toEqual([expect.stringMatching(/Binding check disabled/)]);
        await transport.close();
    });

    it('bindingCheckInterval sets the interval, and 0 turns the check off', async () => {
        const fast = await startChecked({ bindingCheckInterval: 1_000 });
        await jest.advanceTimersByTimeAsync(1_000);
        expect(fast.checks.published).toHaveLength(1);
        await fast.transport.close();
        const off = await startChecked({ bindingCheckInterval: 0 });
        await jest.advanceTimersByTimeAsync(600_000);
        expect(off.checks.published).toHaveLength(0);
        await off.transport.close();
        for (const bindingCheckInterval of [999, NaN, 1000.5, -1]) {
            expect(() => new AMQPServerTransport({ ...serverOptions, bindingCheckInterval })).toThrow(/Binding check interval/);
        }
    });

    it('stops with the transport', async () => {
        const { transport, checks } = await startChecked();
        await transport.close();
        await jest.advanceTimersByTimeAsync(300_000);
        expect(checks.published).toHaveLength(0);
    });
});

// ─── §3 No protocol session ─────────────────────────────────────────────────

describe('§3 no protocol session', () => {
    it('a request with no prior initialize is delivered to the server', async () => {
        const { transport, channel, queueName } = await startServer();
        const seen: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { seen.push(message); };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/list' }, { correlationId: 'c', replyTo: 'amq.gen-r' });
        expect(seen).toHaveLength(1);
        expect(seen[0]).toMatchObject({ method: 'tools/list' });
        await transport.close();
    });
});

// ─── §4 Notifications are broadcast ─────────────────────────────────────────

describe('§4 notifications are broadcast, never addressed', () => {
    it('server notifications publish under mcp.server-notification.* on the routing exchange', async () => {
        const { transport, channel } = await startServer();
        await transport.send({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' } as JSONRPCMessage);
        expect(channel.published).toHaveLength(1);
        expect(channel.published[0]).toMatchObject({
            exchange: 'test.exchange.mcp.routing',
            routingKey: 'mcp.server-notification.notifications.tools.list_changed',
            options: { contentType: 'application/json' },
        });
        await transport.close();
    });

    it('a progress notification is not addressed to the requester and leaves its routing entry intact', async () => {
        const { transport, channel, queueName } = await startServer();
        let seen: JSONRPCMessage | undefined;
        transport.onmessage = (message) => { seen = message; };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 3, method: 'tools/call' }, { correlationId: 'c3', replyTo: 'amq.gen-r3' });
        const internalId = (seen as { id: string }).id;

        await transport.send(
            { jsonrpc: '2.0', method: 'notifications/progress', params: { progressToken: 't', progress: 1 } } as JSONRPCMessage,
            { relatedRequestId: internalId },
        );
        expect(channel.sentToQueue).toHaveLength(0);
        expect(channel.published[0]!.routingKey).toBe('mcp.server-notification.notifications.progress');

        await transport.send({ jsonrpc: '2.0', id: internalId, result: {} } as JSONRPCMessage, { relatedRequestId: internalId });
        expect(channel.sentToQueue[0]).toMatchObject({ queue: 'amq.gen-r3', options: { correlationId: 'c3' } });
        await transport.close();
    });
});

describe('§4 while not connected', () => {
    const listChanged = { jsonrpc: '2.0', method: 'notifications/tools/list_changed' } as const;

    it('a notification is dropped, and a response rejects and frees its slot', async () => {
        const { transport, channel, connection, queueName } = await startServer();
        let internalId = '';
        transport.onmessage = (message) => { internalId = (message as { id: string }).id; };
        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/call' }, { correlationId: 'c', replyTo: 'amq.gen-r' });
        connection.emit('close');

        await expect(transport.send(listChanged)).resolves.toBeUndefined();
        await expect(transport.send({ jsonrpc: '2.0', id: internalId, result: {} } as JSONRPCMessage)).rejects.toThrow('Transport not connected');
        expect(routesOf(transport).size).toBe(0);
        expect([...channel.published, ...channel.sentToQueue]).toHaveLength(0);
        await transport.close();
        await expect(transport.send(listChanged)).resolves.toBeUndefined();
    });

    it('a notification is dropped when the channel turns out to be closed', async () => {
        const { transport, channel } = await startServer();
        channel.publish = () => { throw new Error('Channel closed'); };
        await expect(transport.send(listChanged)).resolves.toBeUndefined();
        await transport.close();
    });

    it('the runtime drops a notification between transports, and throws when it is not running', async () => {
        const runtime = new AmqpServerRuntime();
        await expect(runtime.send(listChanged)).rejects.toThrow('not initialized');
        runtime._transportFactory = () => ({
            start: async () => { throw new Error('broker unavailable'); },
            close: async () => undefined,
            getStatus: () => ({ enabled: true, connected: false }),
        });
        await runtime.start({ create: async () => createMockServer() as any }, runtimeConfig);
        await expect(runtime.send(listChanged)).resolves.toBeUndefined();
        await runtime.stop();
        await expect(runtime.send(listChanged)).rejects.toThrow('not initialized');
    });
});

// ─── §5 No server-initiated requests ────────────────────────────────────────

describe('§5 no server-initiated requests', () => {
    it('the server transport rejects outbound requests instead of looping them into its own queue', async () => {
        const { transport, channel } = await startServer();
        await expect(transport.send({ jsonrpc: '2.0', id: 1, method: 'sampling/createMessage' } as JSONRPCMessage))
            .rejects.toThrow(/Server-initiated requests are not supported/);
        expect(channel.published).toHaveLength(0);
        await transport.close();
    });

    it('the runtime accepts only notifications', () => {
        // Compile-time pin: AmqpServerRuntime.send takes a JSONRPCNotification.
        const runtime = new AmqpServerRuntime();
        const send: (m: { jsonrpc: '2.0'; method: string }) => Promise<void> = (m) => runtime.send(m);
        expect(typeof send).toBe('function');
    });
});

// ─── §6 Delivery bounds ─────────────────────────────────────────────────────

describe('§6 delivery bounds', () => {
    it('declares message and queue TTLs and no dead-letter exchange', async () => {
        const { transport, channel } = await startServer();
        const args = channel.assertedQueues[0]!.options.arguments as Record<string, unknown>;
        expect(args).toEqual({ 'x-message-ttl': 60_000, 'x-expires': 120_000 });
        expect(args).not.toHaveProperty('x-dead-letter-exchange');
        await transport.close();
    });

    it.each([
        ['oversize', Buffer.alloc(2 * 1024 * 1024, 'x')],
        ['not JSON', Buffer.from('{nope')],
        ['not JSON-RPC', Buffer.from(JSON.stringify({ id: 1, method: 'x' }))],
    ])('drops an undeliverable %s message without requeue', async (_label, content) => {
        const { transport, channel, queueName } = await startServer();
        const seen: JSONRPCMessage[] = [];
        transport.onmessage = (message) => { seen.push(message); };
        transport.onerror = () => undefined;
        channel.deliver(queueName, content, { correlationId: 'c', replyTo: 'amq.gen-r' });
        expect(seen).toHaveLength(0);
        expect(channel.nacked).toHaveLength(1);
        expect(channel.nacked[0]!.requeue).toBe(false);
        await transport.close();
    });
});

// ─── Connection lifecycle (OD test_amqp_transport.js) ───────────────────────

describe('connection lifecycle', () => {
    it('close() resolves and fires onclose once even when broker close rejects', async () => {
        const channel = createMockChannel();
        channel.close = async () => { throw new Error('channel already dead'); };
        const connection = createMockConnection(channel);
        connection.close = async () => { throw new Error('connection already dead'); };
        const transport = new AMQPServerTransport({ ...serverOptions, logger: silentLogger() });
        transport._connectFn = async () => connection as any;
        await transport.start();
        const onclose = jest.fn();
        transport.onclose = onclose;
        await transport.close();
        expect(onclose).toHaveBeenCalledTimes(1);
    });

    it('explicit close emits onclose once even when the connection fires close', async () => {
        const { transport } = await startServer({ emitCloseOnClose: true });
        const onclose = jest.fn();
        transport.onclose = onclose;
        await transport.close();
        expect(onclose).toHaveBeenCalledTimes(1);
    });

    describe('reconnect', () => {
        beforeEach(() => { jest.useFakeTimers(); });
        afterEach(() => { jest.useRealTimers(); });

        it('closes the old connection exactly once and opens a new one', async () => {
            const connections: Array<ReturnType<typeof createMockConnection>> = [];
            const transport = new AMQPServerTransport({ ...serverOptions, reconnectDelay: 1000, maxReconnectAttempts: 10 });
            transport._connectFn = async () => {
                const conn = createMockConnection(createMockChannel());
                connections.push(conn);
                return conn as any;
            };
            await transport.start();
            expect(connections).toHaveLength(1);

            connections[0]!.emit('close');
            await jest.advanceTimersByTimeAsync(1000);

            expect(connections).toHaveLength(2);
            expect(connections[0]!.closedCount).toBe(1);
            expect(transport.getStatus().connected).toBe(true);
            await transport.close();
        });

        it('holds no routes once it has given up reconnecting', async () => {
            const channel = createMockChannel();
            const connection = createMockConnection(channel);
            const transport = new AMQPServerTransport({ ...serverOptions, reconnectDelay: 1000, maxReconnectAttempts: 1 });
            transport._connectFn = async () => connection as any;
            transport.onmessage = () => undefined;
            const onclose = jest.fn();
            transport.onclose = onclose;
            await transport.start();
            channel.deliver(
                `test.queue.requests.${transport.sessionId}`,
                { jsonrpc: '2.0', id: 1, method: 'tools/call' },
                { correlationId: 'c', replyTo: 'amq.gen-r' },
            );
            expect(routesOf(transport).size).toBe(1);

            transport._connectFn = async () => { throw new Error('broker unavailable'); };
            connection.emit('close');
            await jest.advanceTimersByTimeAsync(1000);
            expect(onclose).toHaveBeenCalledTimes(1);
            expect(routesOf(transport).size).toBe(0);
        });

        describe.each([
            ['server', () => new AMQPServerTransport({ ...serverOptions, reconnectDelay: 1000, maxReconnectAttempts: 1 })],
            ['client', () => new AMQPClientTransport({ ...clientBase, reconnectDelay: 1000, maxReconnectAttempts: 1 })],
        ])('the %s leaves no connection open', (_label, create) => {
            it('when it is closed during start()', async () => {
                const transport = create();
                const late = createMockConnection(createMockChannel());
                transport._connectFn = async () => { await transport.close(); return late as any; };
                await expect(transport.start()).rejects.toThrow('closed while connecting');
                expect(late.closedCount).toBe(1);
            });

            it('when it is closed during a reconnect', async () => {
                const transport = create();
                const first = createMockConnection(createMockChannel());
                const late = createMockConnection(createMockChannel());
                transport._connectFn = async () => first as any;
                await transport.start();
                transport._connectFn = async () => { await transport.close(); return late as any; };
                first.emit('close');
                await jest.advanceTimersByTimeAsync(1000);
                expect(late.closedCount).toBe(1);
            });

            it('when its last attempt connects and cannot set up its queue', async () => {
                const transport = create();
                const first = createMockConnection(createMockChannel());
                const channel = createMockChannel();
                channel.assertQueue = async () => { throw new Error('refused'); };
                const last = createMockConnection(channel);
                transport._connectFn = async () => first as any;
                await transport.start();
                const onclose = jest.fn();
                transport.onclose = onclose;
                transport._connectFn = async () => last as any;
                first.emit('close');
                await jest.advanceTimersByTimeAsync(1000);
                expect(onclose).toHaveBeenCalledTimes(1);
                expect(last.closedCount).toBe(1);
            });
        });

        it('an error and a close together schedule only one reconnect', async () => {
            let connects = 0;
            const transport = new AMQPServerTransport({ ...serverOptions, reconnectDelay: 1000 });
            const connection = createMockConnection(createMockChannel());
            transport._connectFn = async () => { connects += 1; return connection as any; };
            transport.onerror = () => undefined;
            await transport.start();

            connection.emit('error', new Error('boom'));
            connection.emit('close');
            await jest.advanceTimersByTimeAsync(1000);

            expect(connects).toBe(2);
            await transport.close();
        });
    });
});

// ─── Broker consumer cancel (OD test_amqp_consumer_cancel.js) ───────────────

describe('the kind of a reported error', () => {
    it('tells refused messages from connection failures, on the object the caller receives', async () => {
        const { transport, channel, connection, queueName } = await startServer();
        const errors: Error[] = [];
        transport.onerror = (error) => { errors.push(error); };
        channel.deliver(queueName, Buffer.from('{nope'));
        channel.deliver(queueName, Buffer.alloc(2 * 1024 * 1024));
        const refused = Object.assign(new Error('Channel closed by server: 403 (ACCESS-REFUSED)'), { code: 403 });
        channel.emit('error', refused);
        connection.emit('error', new Error('Heartbeat timeout'));
        channel.cancelConsumer(queueName);

        expect(errors.map(getAmqpErrorKind)).toEqual(['message', 'message', 'connection', 'connection', 'connection']);
        expect(errors[2]).toBe(refused); // the driver's own error, with its code and full text
        expect(Object.keys(refused)).toEqual(['code']);
        expect([new Error('x'), null, undefined, 'x'].map(getAmqpErrorKind)).toEqual(Array(4).fill(undefined));
        await transport.close();
    });

    it('a failed start() is a connection error, and status counts reconnect attempts', async () => {
        const transport = new AMQPServerTransport({ ...serverOptions, logger: silentLogger() });
        transport._connectFn = async () => { throw new Error('refused'); };
        expect(getAmqpErrorKind(await transport.start().catch((e: unknown) => e))).toBe('connection');
        await transport.close();

        const { transport: running, connection } = await startServer();
        expect(running.getStatus().reconnectAttempts).toBe(0);
        connection.emit('close');
        expect(running.getStatus().reconnectAttempts).toBe(1);
        await running.close();
    });
});

describe('broker consumer cancel', () => {
    it('marks the transport not connected and reports why', async () => {
        const { transport, channel, queueName } = await startServer();
        const errors: Error[] = [];
        transport.onerror = (error) => { errors.push(error); };
        expect(transport.getStatus().connected).toBe(true);

        channel.cancelConsumer(queueName);

        expect(transport.getStatus().connected).toBe(false);
        expect(errors).toHaveLength(1);
        expect(errors[0]!.message).toMatch(/cancelled the consumer/i);
        expect(errors[0]!.message).toMatch(/queue was deleted|operator policy/i);
        expect(errors[0]!.message).toMatch(/connection is still open/i);
        await transport.close();
    });

    it('an ordinary delivery does not disconnect the transport', async () => {
        const { transport, channel, queueName } = await startServer();
        transport.onmessage = () => undefined;
        channel.deliver(queueName, { jsonrpc: '2.0', id: 1, method: 'tools/list' }, { replyTo: 'amq.gen-r', correlationId: 'c' });
        expect(transport.getStatus().connected).toBe(true);
        await transport.close();
    });

    it('a cancel during intentional shutdown is ignored', async () => {
        const { transport, channel, queueName } = await startServer();
        const errors: Error[] = [];
        transport.onerror = (error) => { errors.push(error); };
        await transport.close();
        channel.cancelConsumer(queueName);
        expect(errors).toEqual([]);
    });
});

// ─── Client wire contract ───────────────────────────────────────────────────

describe('client wire contract', () => {
    const clientOptions = clientBase;

    async function startClient() {
        const channel = createMockChannel();
        const client = new AMQPClientTransport(clientOptions);
        client._connectFn = async () => createMockConnection(channel) as any;
        await client.start();
        return { client, channel };
    }

    it('consumes only server notifications', async () => {
        const { client, channel } = await startClient();
        expect(channel.bindings.map((b) => b.pattern)).toEqual(['mcp.server-notification.#']);
        await client.close();
    });

    it.each<[string, Record<string, unknown>]>([
        ['a response', { id: 0, result: { from: 'publisher' } }],
        ['an error response', { id: 0, error: { code: 1, message: 'from publisher' } }],
        ['a request', { id: 0, method: 'sampling/createMessage', params: {} }],
        ['a request with a null id', { id: null, method: 'sampling/createMessage' }],
        ['a result without an id', { result: {} }],
        ['a notification with a result', { method: 'notifications/message', result: {} }],
    ])('§4 drops and reports %s from the server-notification namespace', async (_label, body) => {
        const { client, channel } = await startClient();
        const onmessage = jest.fn();
        const onerror = jest.fn();
        client.onmessage = onmessage;
        client.onerror = onerror;
        const notifications = channel.bindings[0]!.queue;

        channel.deliver(notifications, { jsonrpc: '2.0', ...body });
        expect(onmessage).not.toHaveBeenCalled();
        expect(onerror).toHaveBeenCalledTimes(1);
        expect(onerror.mock.calls[0]![0].message).toMatch(/not a notification/);
        expect(channel.acked).toHaveLength(1);

        const genuine = { jsonrpc: '2.0', method: 'notifications/tools/list_changed' };
        channel.deliver(notifications, genuine);
        expect(onmessage).toHaveBeenCalledWith(genuine);
        await client.close();
    });

    it('publishes requests under mcp.request.* and notifications under mcp.client-notification.*', async () => {
        const { client, channel } = await startClient();
        await client.send({ jsonrpc: '2.0', id: 1, method: 'tools/list' } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1 } } as JSONRPCMessage);
        expect(channel.published.map((p) => p.routingKey)).toEqual([
            'mcp.request.tools.list',
            'mcp.client-notification.notifications.cancelled',
        ]);
        expect(channel.published[0]!.options).toMatchObject({ replyTo: expect.stringMatching(/^amq\.gen-/), correlationId: expect.any(String) });
        expect(channel.published[1]!.options).not.toHaveProperty('replyTo');
        await client.close();
    });

    it('a cancellation names the request it cancels by that request\'s correlationId', async () => {
        const { client, channel } = await startClient();
        await client.send({ jsonrpc: '2.0', id: 0, method: 'tools/call', params: { name: 'slow' } } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 0 } } as JSONRPCMessage);
        // A request this client is not tracking: no header, so the server drops it.
        await client.send({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 7 } } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', method: 'notifications/initialized' } as JSONRPCMessage);

        const [request, cancelled, untracked, other] = channel.published;
        expect(cancelled!.options.headers).toEqual({ 'mcp-request-message-id': request!.options.correlationId });
        expect(untracked!.options).not.toHaveProperty('headers');
        expect(other!.options).not.toHaveProperty('headers');
        await client.close();
    });

    it('a cancellation sent after responseTimeout still names its request; one after the response does not', async () => {
        jest.useFakeTimers();
        try {
            const channel = createMockChannel();
            const client = new AMQPClientTransport({ ...clientOptions, responseTimeout: 1_000 });
            client._connectFn = async () => createMockConnection(channel) as any;
            client.onerror = () => undefined;
            await client.start();
            await client.send({ jsonrpc: '2.0', id: 3, method: 'tools/call', params: { name: 'slow' } } as JSONRPCMessage);
            await client.send({ jsonrpc: '2.0', id: 4, method: 'tools/call', params: { name: 'fast' } } as JSONRPCMessage);
            const [slow, fast] = channel.published;

            // The SDK's timeout (60 s by default) outlasts the transport's.
            await jest.advanceTimersByTimeAsync(5_000);
            await client.send({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 3 } } as JSONRPCMessage);
            expect(channel.published[2]!.options.headers).toEqual({ 'mcp-request-message-id': slow!.options.correlationId });

            // Request 4 is answered; a cancellation after that names nothing.
            const replyQueue = channel.published[0]!.options.replyTo as string;
            channel.deliver(replyQueue, { jsonrpc: '2.0', id: 4, result: {} }, { correlationId: fast!.options.correlationId });
            await client.send({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 4 } } as JSONRPCMessage);
            expect(channel.published[3]!.options).not.toHaveProperty('headers');
            await client.close();
        } finally {
            jest.useRealTimers();
        }
    });

    it('§3 exposes no sessionId, so the SDK runs initialize; a per-instance UUID still namespaces correlationIds', async () => {
        const { client, channel } = await startClient();
        const other = await startClient();
        // The SDK's Client.connect() reads a set transport.sessionId as a reconnect and skips initialize.
        expect((client as Transport).sessionId).toBeUndefined();
        expect('sessionId' in client).toBe(false);

        await client.send({ jsonrpc: '2.0', id: 1, method: 'tools/list' } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', id: 2, method: 'tools/list' } as JSONRPCMessage);
        await other.client.send({ jsonrpc: '2.0', id: 1, method: 'tools/list' } as JSONRPCMessage);
        const prefix = (published: { options: Record<string, unknown> }) =>
            /^([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})-\d+-[0-9a-z]+$/
                .exec(published.options.correlationId as string)?.[1];
        const [first, second] = channel.published.map(prefix);
        const [others] = other.channel.published.map(prefix);
        expect(first).toBeDefined();
        expect(second).toBe(first);
        expect(others).toBeDefined();
        expect(others).not.toBe(first);
        expect(channel.published[0]!.options.correlationId).not.toBe(channel.published[1]!.options.correlationId);
        await client.close();
        await other.client.close();
    });

    describe('§2 delivers from the reply queue only the answer to a request in progress', () => {
        async function pending(options: { responseTimeout?: number } = {}) {
            const channel = createMockChannel();
            const client = new AMQPClientTransport({ ...clientOptions, ...options });
            client._connectFn = async () => createMockConnection(channel) as any;
            await client.start();
            const seen: JSONRPCMessage[] = [];
            const errors: Error[] = [];
            client.onmessage = (message) => { seen.push(message); };
            client.onerror = (error) => { errors.push(error); };
            await client.send({ jsonrpc: '2.0', id: 0, method: 'tools/list' } as JSONRPCMessage);
            const { replyTo, correlationId } = channel.published[0]!.options as { replyTo: string; correlationId: string };
            const reply = (body: Record<string, unknown>, properties: Record<string, unknown> = { correlationId }) =>
                channel.deliver(replyTo, { jsonrpc: '2.0', ...body }, properties);
            return { client, channel, seen, errors, reply };
        }

        it.each<[string, Record<string, unknown>, Record<string, unknown> | undefined]>([
            ['an unknown correlationId', { id: 0, result: {} }, { correlationId: 'other' }],
            ['no correlationId', { id: 0, result: {} }, {}],
            ['another id', { id: 1, result: {} }, undefined],
            ['the id as a string', { id: '0', result: {} }, undefined],
            ['no id', { result: {} }, undefined],
            ['a request', { id: 0, method: 'sampling/createMessage' }, undefined],
            ['a notification', { method: 'notifications/message' }, undefined],
        ])('drops %s, and the real answer still arrives', async (_label, body, properties) => {
            const { client, channel, seen, errors, reply } = await pending();
            reply(body, properties);
            expect(seen).toEqual([]);
            expect(errors).toHaveLength(1);
            expect(getAmqpErrorKind(errors[0])).toBe('message');
            expect(channel.acked).toHaveLength(1);
            reply({ id: 0, result: { ok: true } });
            expect(seen).toEqual([{ jsonrpc: '2.0', id: 0, result: { ok: true } }]);
            await client.close();
        });

        it('delivers one answer, and an error counts as one', async () => {
            const { client, seen, errors, reply } = await pending();
            reply({ id: 0, error: { code: -32603, message: 'no' } });
            reply({ id: 0, result: {} });
            expect(seen).toHaveLength(1);
            expect(errors).toHaveLength(1);
            await client.close();
        });

        it('delivers an answer that arrives after responseTimeout', async () => {
            const { client, seen, errors, reply } = await pending({ responseTimeout: 10 });
            await wait(30);
            expect(errors.map((e) => [e.message, getAmqpErrorKind(e)])).toEqual([['Request timeout after 10ms for tools/list', 'message']]);
            reply({ id: 0, result: {} });
            expect(seen).toHaveLength(1);
            await client.close();
        });
    });

    describe('the exchange is looked up, not declared', () => {
        const refusal = (code: number) => Object.assign(new Error(`Operation failed: ${code}`), { code });

        async function start(lookup: number | undefined, declare?: number) {
            const channels = [createMockChannel(), createMockChannel()];
            if (lookup) channels[0]!.checkExchange = async () => { throw refusal(lookup); };
            if (declare) channels[1]!.assertExchange = async () => { throw refusal(declare); };
            const connection = createMockConnection(channels[0]!);
            let next = 0;
            connection.createChannel = async () => channels[next++]!;
            const client = new AMQPClientTransport(clientOptions);
            client._connectFn = async () => connection as any;
            const error = await client.start().then(() => undefined, (e: Error) => e);
            await client.close();
            return { channels, error };
        }

        it('an existing exchange is only looked up', async () => {
            const { channels, error } = await start(undefined);
            expect(error).toBeUndefined();
            expect(channels[0]!.checkedExchanges).toEqual(['test.exchange.mcp.routing']);
            expect(channels.flatMap((c) => c.assertedExchanges)).toEqual([]);
        });

        it('a missing one is declared, as before', async () => {
            const { channels, error } = await start(404);
            expect(error).toBeUndefined();
            expect(channels[1]!.assertedExchanges).toEqual([
                { exchange: 'test.exchange.mcp.routing', type: 'topic', options: { durable: true } },
            ]);
            expect(channels[1]!.bindings).toHaveLength(1);
        });

        it('a missing one that the account may not declare says to start the server', async () => {
            const { error } = await start(404, 403);
            expect(error).toMatchObject({ message: expect.stringMatching(/Start the server/), code: 404 });
        });

        it('any other refusal is reported as it is', async () => {
            expect((await start(403)).error?.message).toBe('Operation failed: 403');
            expect((await start(404, 406)).error?.message).toBe('Operation failed: 406');
        });
    });

    it('rejects JSON-RPC responses: servers never initiate requests', async () => {
        const { client, channel } = await startClient();
        await expect(client.send({ jsonrpc: '2.0', id: 1, result: {} } as JSONRPCMessage)).rejects.toThrow(/not supported/);
        expect(channel.published).toHaveLength(0);
        await client.close();
    });

    it('treats a broker consumer cancel as a connection failure', async () => {
        const { client, channel } = await startClient();
        const errors: Error[] = [];
        client.onerror = (error) => { errors.push(error); };
        channel.cancelConsumer(channel.assertedQueues[0]!.queue);
        expect(errors[0]?.message).toMatch(/cancelled the consumer/i);
        await client.close();
    });

    it('§6 publishes requests mandatory, and notifications without it', async () => {
        const { client, channel } = await startClient();
        await client.send({ jsonrpc: '2.0', id: 1, method: 'tools/list' } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', method: 'notifications/initialized' } as JSONRPCMessage);
        expect(channel.published[0]!.options).toMatchObject({ mandatory: true });
        expect(channel.published[1]!.options).not.toHaveProperty('mandatory');
        await client.close();
    });

    it('§6 a request the broker returns unrouted fails at once with a no-route error', async () => {
        const channel = createMockChannel();
        const client = new AMQPClientTransport({ ...clientOptions, responseTimeout: 20 });
        client._connectFn = async () => createMockConnection(channel) as any;
        await client.start();
        const messages: JSONRPCMessage[] = [];
        const errors: Error[] = [];
        client.onmessage = (message) => { messages.push(message); };
        client.onerror = (error) => { errors.push(error); };

        await client.send({ jsonrpc: '2.0', id: 7, method: 'tools/call', params: { name: 'scan' } } as JSONRPCMessage);
        const request = channel.published[0]!;
        // What amqplib emits for basic.return: the message as published, plus the reply fields.
        channel.emit('return', {
            content: request.content,
            properties: request.options,
            fields: { replyCode: 312, replyText: 'NO_ROUTE', exchange: request.exchange, routingKey: request.routingKey },
        });

        expect(messages).toEqual([{
            jsonrpc: '2.0',
            id: 7,
            error: {
                code: -32000,
                message: expect.stringContaining("No MCP server is bound to exchange 'test.exchange.mcp.routing'"),
                data: {
                    reason: 'no-route',
                    exchange: 'test.exchange.mcp.routing',
                    routingKey: 'mcp.request.tools.call',
                    replyCode: 312,
                    replyText: 'NO_ROUTE',
                },
            },
        }]);
        // The request is settled, so its transport timer must not report a timeout as well.
        await wait(40);
        expect(errors).toEqual([]);
        await client.close();
    });

    it('§6 ignores a return that matches no pending request', async () => {
        const { client, channel } = await startClient();
        const messages: JSONRPCMessage[] = [];
        client.onmessage = (message) => { messages.push(message); };
        await client.send({ jsonrpc: '2.0', id: 1, method: 'tools/list' } as JSONRPCMessage);
        channel.emit('return', { properties: { correlationId: 'not-a-pending-request' }, fields: { replyCode: 312 } });
        channel.emit('return', { fields: { replyCode: 312 } });
        expect(messages).toEqual([]);
        await client.close();
    });
});

// ─── Topology: routingKeyStrategy must stay in its namespace ────────────────

describe('Topology: a routingKeyStrategy outside its namespace', () => {
    function recordingLogger() {
        const warnings: string[] = [];
        const logger = {
            debug: () => undefined,
            info: () => undefined,
            error: () => undefined,
            warn: (message: string) => { warnings.push(message); },
        };
        return { warnings, logger };
    }

    const method = (message: JSONRPCMessage) => ('method' in message ? message.method : '');

    it('the client still publishes, and warns once per namespace', async () => {
        const { warnings, logger } = recordingLogger();
        const channel = createMockChannel();
        const client = new AMQPClientTransport({
            amqpUrl: 'amqp://localhost',
            serverQueuePrefix: 'test.queue',
            exchangeName: 'test.exchange',
            logger,
            routingKeyStrategy: (message, routingType) => `custom.${routingType}.${method(message)}`,
        });
        client._connectFn = async () => createMockConnection(channel) as any;
        await client.start();

        await client.send({ jsonrpc: '2.0', id: 1, method: 'tools/list' } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', id: 2, method: 'tools/list' } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', method: 'notifications/initialized' } as JSONRPCMessage);

        expect(channel.published.map((p) => p.routingKey)).toEqual([
            'custom.request.tools/list',
            'custom.request.tools/list',
            'custom.client-notification.notifications/initialized',
        ]);
        expect(warnings).toHaveLength(2);
        expect(warnings[0]).toContain("'custom.request.tools/list'");
        expect(warnings[0]).toContain('mcp.request.#');
        expect(warnings[1]).toContain('mcp.client-notification.#');
        await client.close();
    });

    it('the server warns for a server notification outside mcp.server-notification.#', async () => {
        const { warnings, logger } = recordingLogger();
        const channel = createMockChannel();
        const transport = new AMQPServerTransport({
            ...serverOptions,
            logger,
            routingKeyStrategy: (message, routingType) => `custom.${routingType}.${method(message)}`,
        });
        transport._connectFn = async () => createMockConnection(channel) as any;
        await transport.start();

        await transport.send({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' } as JSONRPCMessage);
        await transport.send({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' } as JSONRPCMessage);

        expect(channel.published).toHaveLength(2);
        expect(warnings).toHaveLength(1);
        expect(warnings[0]).toContain('mcp.server-notification.#');
        await transport.close();
    });

    it('a key inside its namespace logs nothing, however deep the suffix', async () => {
        const { warnings, logger } = recordingLogger();
        const channel = createMockChannel();
        const client = new AMQPClientTransport({
            amqpUrl: 'amqp://localhost',
            serverQueuePrefix: 'test.queue',
            exchangeName: 'test.exchange',
            logger,
            // Category routing, e.g. mcp.request.nmap.tools.call.
            routingKeyStrategy: (message, routingType) => `mcp.${routingType}.nmap.${method(message).replace(/\//g, '.')}`,
        });
        client._connectFn = async () => createMockConnection(channel) as any;
        await client.start();

        await client.send({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'scan' } } as JSONRPCMessage);
        await client.send({ jsonrpc: '2.0', method: 'notifications/initialized' } as JSONRPCMessage);

        expect(channel.published.map((p) => p.routingKey)).toEqual([
            'mcp.request.nmap.tools.call',
            'mcp.client-notification.nmap.notifications.initialized',
        ]);
        expect(warnings).toEqual([]);
        await client.close();
    });
});

// ─── Runtime recovery (OD test_amqp_transport.js adapter cases) ─────────────

function silentLogger() {
    return { debug: () => undefined, info: () => undefined, warn: () => undefined, error: () => undefined };
}

function createMockServer() {
    return {
        connections: [] as unknown[],
        async connect(transport: { start?: () => Promise<void> }) {
            this.connections.push(transport);
            await transport.start?.();
        },
    };
}

const runtimeConfig: AmqpRuntimeConfig = {
    enabled: true,
    mode: 'amqp',
    url: 'amqp://guest:guest@localhost:5672',
    exchange: 'test.exchange',
    queuePrefix: 'test.queue',
    reconnectDelay: 5_000,
    maxReconnectAttempts: 10,
    recoveryRetryInterval: 10,
    recoveryMaxRetries: 2,
    recoveryBackoffMultiplier: 1,
    recoveryMaxRetryInterval: 10,
    autoRecoveryEnabled: true,
};

function fakeStatus(connected: boolean): AmqpTransportStatus {
    return { enabled: true, connected, exchange: 'test.exchange', queuePrefix: 'test.queue', error: connected ? undefined : 'down' };
}

describe('runtime recovery', () => {
    it('recovers in the background after an initial start failure, with a distinct server per attach', async () => {
        const runtime = new AmqpServerRuntime<ReturnType<typeof createMockServer> & ConnectableServer>();
        let creations = 0;
        runtime._transportFactory = () => {
            const instance = ++creations;
            let connected = false;
            const transport: RuntimeManagedTransport = {
                async start() {
                    if (instance === 1) throw new Error('broker unavailable');
                    connected = true;
                },
                async close() { connected = false; },
                getStatus: () => fakeStatus(connected),
            };
            return transport;
        };

        const servers: Array<ReturnType<typeof createMockServer>> = [];
        const result = await runtime.start(
            { create: async () => { const s = createMockServer(); servers.push(s); return s as any; } },
            runtimeConfig,
        );

        expect(result.started).toBe(false);
        expect(result.details).toMatch(/background recovery scheduled/i);

        await wait(40);

        const status = runtime.getStatus();
        expect(status.connected).toBe(true);
        expect(status.recovery?.state).toBe('idle');
        expect(servers).toHaveLength(2);
        expect(servers.every((s) => s.connections.length === 1)).toBe(true);
        expect(new Set(servers).size).toBe(2);
        await runtime.stop();
    });

    it('re-attaches with a new server after the transport closes for good', async () => {
        const runtime = new AmqpServerRuntime();
        const transports: RuntimeManagedTransport[] = [];
        runtime._transportFactory = () => {
            let connected = false;
            const transport: RuntimeManagedTransport = {
                async start() { connected = true; },
                async close() {
                    connected = false;
                    transport.ontransportclosed?.(new Error('closed'));
                },
                getStatus: () => fakeStatus(connected),
            };
            transports.push(transport);
            return transport;
        };

        const servers: Array<ReturnType<typeof createMockServer>> = [];
        const result = await runtime.start(
            { create: async () => { const s = createMockServer(); servers.push(s); return s as any; } },
            runtimeConfig,
        );
        expect(result.started).toBe(true);

        await transports[0]!.close();
        await wait(40);

        expect(runtime.getStatus().connected).toBe(true);
        expect(servers).toHaveLength(2);
        expect(servers.every((s) => s.connections.length === 1)).toBe(true);
        expect(new Set(servers).size).toBe(2);
        await runtime.stop();
    });

    // A transport whose start() always rejects and whose close() reports the close, as
    // AMQPServerTransport's does. Before the fix the failed attach's own close scheduled
    // the retry, so the status read 'idle' between attempts and the first two delays
    // were both recoveryRetryInterval.
    describe('while the broker stays down', () => {
        beforeEach(() => { jest.useFakeTimers(); });
        afterEach(() => { jest.useRealTimers(); });

        function alwaysDown(runtime: AmqpServerRuntime): { attempts: () => number } {
            let attempts = 0;
            runtime._transportFactory = () => {
                const transport: RuntimeManagedTransport = {
                    async start() {
                        attempts += 1;
                        throw new Error(`broker unavailable (${attempts})`);
                    },
                    async close() { transport.ontransportclosed?.(new Error('closed')); },
                    getStatus: () => fakeStatus(false),
                };
                return transport;
            };
            return { attempts: () => attempts };
        }

        // The delay of the retry now pending, read from the status.
        function pendingDelay(runtime: AmqpServerRuntime): number {
            const next = runtime.getStatus().recovery?.nextRetryAt;
            expect(next).toBeDefined();
            return Date.parse(next!) - Date.now();
        }

        it('reads waiting between attempts, and each delay grows by the multiplier up to the cap', async () => {
            const runtime = new AmqpServerRuntime({ logger: silentLogger() });
            const broker = alwaysDown(runtime);
            const result = await runtime.start({ create: async () => createMockServer() as any }, {
                ...runtimeConfig,
                recoveryRetryInterval: 100,
                recoveryBackoffMultiplier: 2,
                recoveryMaxRetryInterval: 1000,
                recoveryMaxRetries: -1,
            });
            expect(result.started).toBe(false);

            const delays: number[] = [];
            const states: Array<string | undefined> = [];
            for (let i = 0; i < 6; i += 1) {
                states.push(runtime.getStatus().recovery?.state);
                const delay = pendingDelay(runtime);
                delays.push(delay);
                await jest.advanceTimersByTimeAsync(delay);
            }

            expect(states).toEqual(['waiting', 'waiting', 'waiting', 'waiting', 'waiting', 'waiting']);
            expect(delays).toEqual([100, 200, 400, 800, 1000, 1000]);
            expect(broker.attempts()).toBe(7); // the start, then one per retry
            const recovery = runtime.getStatus().recovery!;
            expect(recovery.retryCount).toBe(6);
            expect(recovery.lastError).toBe('broker unavailable (7)');
            await runtime.stop();
        });

        it('records the start failure as the last error, and stops after maxRetries', async () => {
            const runtime = new AmqpServerRuntime({ logger: silentLogger() });
            alwaysDown(runtime);
            await runtime.start({ create: async () => createMockServer() as any }, {
                ...runtimeConfig,
                recoveryRetryInterval: 100,
                recoveryBackoffMultiplier: 2,
                recoveryMaxRetryInterval: 1000,
                recoveryMaxRetries: 2,
            });
            expect(runtime.getStatus().recovery).toMatchObject({ state: 'waiting', lastError: 'broker unavailable (1)' });

            await jest.advanceTimersByTimeAsync(100);
            expect(runtime.getStatus().recovery).toMatchObject({ state: 'waiting', retryCount: 1 });
            expect(pendingDelay(runtime)).toBe(200);

            await jest.advanceTimersByTimeAsync(200);
            expect(runtime.getStatus().recovery).toMatchObject({ state: 'stopped', retryCount: 2, nextRetryAt: undefined });
            await jest.advanceTimersByTimeAsync(10_000);
            expect(runtime.getStatus().recovery?.retryCount).toBe(2);
            await runtime.stop();
        });
    });

    describe('onRecoveryChange', () => {
        beforeEach(() => { jest.useFakeTimers(); });
        afterEach(() => { jest.useRealTimers(); });

        async function run(onRecoveryChange: (status: AmqpRecoveryStatus) => void, failures: number, recoveryMaxRetries: number) {
            const runtime = new AmqpServerRuntime({ logger: silentLogger(), onRecoveryChange });
            let attempts = 0;
            runtime._transportFactory = () => ({
                start: async () => { if (++attempts <= failures) throw new Error(`broker unavailable (${attempts})`); },
                close: async () => undefined,
                getStatus: () => ({ enabled: true, connected: true }),
            });
            await runtime.start({ create: async () => createMockServer() as any }, { ...runtimeConfig, recoveryMaxRetries });
            await jest.advanceTimersByTimeAsync(10_000);
            return runtime;
        }

        it('reports the start, each attempt and the end of recovery, once each', async () => {
            const changes: AmqpRecoveryStatus[] = [];
            const runtime = await run((status) => { changes.push(status); }, 2, 5);
            expect(changes.map((c) => [c.state, c.retryCount, c.lastError])).toEqual([
                ['waiting', 0, 'broker unavailable (1)'],
                ['attempting', 1, 'broker unavailable (1)'],
                ['waiting', 1, 'broker unavailable (2)'],
                ['attempting', 2, 'broker unavailable (2)'],
                ['idle', 0, undefined],
            ]);
            await runtime.stop();
            expect(changes.at(-1)!.state).toBe('stopped');
        });

        it('reports exhaustion', async () => {
            const states: string[] = [];
            await run((status) => { states.push(status.state); }, 99, 2);
            expect(states).toEqual(['waiting', 'attempting', 'waiting', 'attempting', 'stopped']);
        });

        it('a callback that throws does not stop recovery', async () => {
            const runtime = await run(() => { throw new Error('mine'); }, 1, 5);
            expect(runtime.getStatus()).toMatchObject({ connected: true, recovery: { state: 'idle' } });
            await runtime.stop();
        });
    });

    it('passes every transport option on', async () => {
        const runtime = new AmqpServerRuntime();
        let options: unknown;
        runtime._transportFactory = (given) => { options = given; throw new Error('enough'); };
        const passed = {
            maxInFlightRequests: 7, maxRoutes: 8, connectTimeout: 9, socketOptions: { ca: 'pem' },
            allowedReplyQueues: ['a'], bindingCheckInterval: 1_000,
        };
        await runtime.start({ create: jest.fn() }, { ...runtimeConfig, autoRecoveryEnabled: false, ...passed });
        expect(options).toMatchObject(passed);
    });

    it('reports disabled without connecting when the config is disabled', async () => {
        const runtime = new AmqpServerRuntime();
        const create = jest.fn();
        const result = await runtime.start({ create }, { ...runtimeConfig, enabled: false });
        expect(result).toMatchObject({ started: false, details: 'AMQP transport disabled' });
        expect(create).not.toHaveBeenCalled();
    });
});
