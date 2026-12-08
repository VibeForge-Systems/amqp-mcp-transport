/**
 * serveAmqp on a real RabbitMQ 4.x, one instance in process: the broker behaviours behind the
 * task's criteria that the conformance pins do not already carry.
 * - aborts: a matched cancellation, the deadline, a 312 return, and a DrainTimeoutError from the
 *   profile's ConfirmPublisher on a connection that really stopped draining;
 * - dead-lettering per §7.4, read back from `{ns}.mcp.dead`;
 * - listen: acknowledgement first, the delivery acked at acknowledgement time, the lifetime bound
 *   and its teardown, and a client cancellation.
 *
 * "Acked" is checked on the broker: after the exchange ends, the instance closes, and a delivery
 * it had not acked would be back in the request queue (or, with a second instance, redelivered).
 */

import amqp from 'amqplib';
import { McpServer, type McpServerFactory, type ServerContext } from '@modelcontextprotocol/server';
import { z } from 'zod';
import {
    buildClientNotification,
    buildClientRequest,
    ORIGINAL_USER_ID_HEADER,
    REJECT_REASON_HEADER,
    type BindingNames,
    type JsonRpcRequest,
    type OutboundEnvelope,
} from '../../binding/index.js';
import { fixtureFactory } from '../../__tests__/conformance/fixture-tools.js';
import { isResponse, modernParams, settle, toolCall, WireClient } from '../../__tests__/conformance/harness.js';
import { brokerAddress, brokerUrl, brokerUser, testNamespace } from '../../__tests__/support/broker.js';
import { TcpProxy } from '../../__tests__/support/tcp-proxy.js';
import { ExchangeAbortedError, type ExchangeEvent } from '../bridge.js';
import { syntheticMessage, type EngineMessage, type EngineRequest, type ServingEngine } from '../engine.js';
import { serveAmqp, startBridge, type AmqpServer, type ServeAmqpOptions } from '../serve-amqp.js';

const SVC = 'svc';

async function until(check: () => boolean | Promise<boolean>, timeoutMs = 10_000): Promise<void> {
    const end = Date.now() + timeoutMs;
    while (!(await check())) {
        if (Date.now() > end) throw new Error('condition not met in time');
        await settle(20);
    }
}

/** A drip-feed tool for the return test: a progress notification every 50 ms until aborted. */
function dripFactory(aborted: string[]): McpServerFactory {
    const args = z.object({});
    return () => {
        const s = new McpServer({ name: 'drip', version: '0' }, { capabilities: { tools: {} } });
        s.registerTool('drip', { inputSchema: args, annotations: { readOnlyHint: true } }, async (_a, ctx: ServerContext) => {
            const token = ctx.mcpReq._meta?.progressToken ?? 'drip';
            for (let n = 1; n <= 200; n++) {
                if (ctx.mcpReq.signal.aborted) {
                    aborted.push('drip');
                    throw ctx.mcpReq.signal.reason;
                }
                await ctx.mcpReq.notify({ method: 'notifications/progress', params: { progressToken: token, progress: n } });
                await settle(50);
            }
            return { content: [{ type: 'text', text: 'dripped' }] };
        });
        return s;
    };
}

describe('serveAmqp on RabbitMQ 4.x', () => {
    let names: BindingNames;
    const servers: AmqpServer[] = [];
    const clients: WireClient[] = [];
    const proxies: TcpProxy[] = [];

    async function server(factory: McpServerFactory, options: Partial<ServeAmqpOptions> = {}): Promise<{ s: AmqpServer; events: ExchangeEvent[] }> {
        const s = await serveAmqp(factory, { url: brokerUrl(), names, shutdownGraceMs: 2_000, ...options });
        const events: ExchangeEvent[] = [];
        s.on('exchange', (e) => events.push(e));
        s.on('error', () => undefined);
        servers.push(s);
        return { s, events };
    }

    async function client(): Promise<WireClient> {
        const c = await WireClient.open(names);
        clients.push(c);
        return c;
    }

    async function requestQueueDepth(): Promise<number> {
        const conn = await amqp.connect(brokerUrl());
        try {
            const ch = await conn.createChannel();
            return (await ch.checkQueue(`${names.ns}.${SVC}.requests`)).messageCount;
        } finally {
            await conn.close();
        }
    }

    async function deadLetters(): Promise<amqp.GetMessage[]> {
        const conn = await amqp.connect(brokerUrl());
        const out: amqp.GetMessage[] = [];
        try {
            const ch = await conn.createChannel();
            for (let m = await ch.get(`${names.ns}.mcp.dead`, { noAck: true }); m !== false; m = await ch.get(`${names.ns}.mcp.dead`, { noAck: true })) out.push(m);
        } finally {
            await conn.close();
        }
        return out;
    }

    beforeEach(() => {
        names = { ns: testNamespace('srv'), svc: SVC };
    });

    afterEach(async () => {
        for (const p of proxies.splice(0)) await p.close();
        for (const s of servers.splice(0)) await s.close().catch(() => undefined);
        for (const c of clients.splice(0)) await c.close();
        const conn = await amqp.connect(brokerUrl());
        const ch = await conn.createChannel();
        ch.on('error', () => undefined);
        for (const q of [`${names.ns}.${SVC}.requests`, `${names.ns}.mcp.dead`]) await ch.deleteQueue(q).catch(() => undefined);
        for (const x of ['mcp', 'mcp.events', 'mcp.dlx']) await ch.deleteExchange(`${names.ns}.${x}`).catch(() => undefined);
        await conn.close();
    });

    describe('aborts reach the exchange through its AbortController', () => {
        it('a matched cancellation: the tool stops, nothing is answered, and the delivery is acked', async () => {
            const aborted: string[] = [];
            const { s, events } = await server(fixtureFactory({ onAborted: (t) => aborted.push(t) }));
            const c = await client();
            const replyTo = await c.replyQueue();
            const messageId = await c.request(replyTo, toolCall(1, 'slow', { ms: 20_000 }));
            await settle(500);
            await c.notify({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1 } }, messageId);
            await until(() => events.length === 1);
            expect(events[0]).toMatchObject({ messageId, outcome: 'cancelled', abortReason: 'cancelled' });
            expect(aborted).toEqual(['slow']);
            await settle(300);
            expect(c.received(replyTo)).toEqual([]);
            await s.close();
            expect(await requestQueueDepth()).toBe(0); // acked: closing did not return it
        });

        it('the deadline: the tool stops at expiration, nothing is answered, and the delivery is acked', async () => {
            const aborted: string[] = [];
            const { s, events } = await server(fixtureFactory({ onAborted: (t) => aborted.push(t) }));
            const c = await client();
            const replyTo = await c.replyQueue();
            const started = Date.now();
            const messageId = await c.request(replyTo, toolCall(1, 'slow', { ms: 20_000 }), 1_000);
            await until(() => events.length === 1);
            expect(Date.now() - started).toBeGreaterThanOrEqual(900);
            expect(events[0]).toMatchObject({ messageId, outcome: 'expired', abortReason: 'expired' });
            expect(aborted).toEqual(['slow']);
            expect(c.received(replyTo)).toEqual([]);
            await s.close();
            expect(await requestQueueDepth()).toBe(0);
        });

        it('a 312 return: the reply address vanishes mid-call, the next reply is returned, the tool stops, and the delivery is acked', async () => {
            const aborted: string[] = [];
            const { s, events } = await server(dripFactory(aborted));
            const c = await client();
            const replyTo = await c.replyQueue();
            const messageId = await c.request(replyTo, toolCall(1, 'drip', {}, { progressToken: 'd' }));
            await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/progress');
            await c.ch.deleteQueue(replyTo);
            await until(() => events.length === 1);
            expect(events[0]).toMatchObject({ messageId, outcome: 'returned', abortReason: 'returned' });
            await until(() => aborted.length === 1);
            await s.close();
            expect(await requestQueueDepth()).toBe(0);
        });

        // Criterion 7 on the broker: the 0-9.1 profile's ConfirmPublisher, on a connection whose
        // socket really stopped draining (a stalled TCP proxy between the instance and RabbitMQ).
        it('a DrainTimeoutError from the profile\'s ConfirmPublisher aborts the exchange whose reply waited for drain', async () => {
            const proxy = await TcpProxy.start(brokerAddress());
            proxies.push(proxy);
            const signals: AbortSignal[] = [];
            const big = 'x'.repeat(1024 * 1024);
            const engine: ServingEngine = {
                async *serve(req: EngineRequest): AsyncGenerator<EngineMessage> {
                    signals.push(req.signal);
                    // One large notification per exchange, then hold the exchange open.
                    yield syntheticMessage({ jsonrpc: '2.0', method: 'notifications/progress', params: { progressToken: 'p', progress: 1, message: big } }, req.message.id);
                    await new Promise<void>((resolve) => req.signal.addEventListener('abort', () => resolve(), { once: true }));
                },
                toolAnnotations: async () => undefined,
                close: async () => undefined,
            };
            const s = await startBridge(fixtureFactory(), {
                url: brokerUrl(),
                names,
                prefetch: 64,
                drainTimeoutMs: 300,
                shutdownGraceMs: 200,
                // amqplib's per-channel buffer counts frames (1024 before publish() returns false);
                // small frames let a few 1 MiB replies fill it once the socket stops draining.
                connect: (url, socketOptions) => {
                    const proxied = new URL(proxy.url(url));
                    proxied.searchParams.set('frameMax', '8192');
                    return amqp.connect(proxied.toString(), socketOptions);
                },
            }, () => engine);
            servers.push(s);
            const events: ExchangeEvent[] = [];
            s.on('exchange', (e) => events.push(e));
            s.on('error', () => undefined);

            proxy.stall(true); // nothing the instance writes reaches the broker any more
            const c = await client();
            const replyTo = await c.replyQueue();
            for (let id = 1; id <= 48; id++) await c.request(replyTo, toolCall(id, 'echo'));
            await until(() => events.some((e) => e.abortReason === 'drain-timeout'), 20_000);

            const timedOut = signals.filter((sig) => sig.aborted && (sig.reason as ExchangeAbortedError).reason === 'drain-timeout');
            expect(timedOut.length).toBeGreaterThan(0);
            expect(timedOut[0]!.reason).toBeInstanceOf(ExchangeAbortedError);
            proxy.dropAll();
        }, 40_000);
    });

    it('dead-lettering per §7.4: each rejection is copied to {ns}.mcp.dead with x-mcp-reject-reason, answered when addressable, and acked', async () => {
        const { s, events } = await server(fixtureFactory(), { maxMessageSize: 4096 });
        const c = await client();
        const replyTo = await c.replyQueue();
        const principal = brokerUser();
        const valid = (id: number, message: JsonRpcRequest = toolCall(id, 'touch') as JsonRpcRequest): OutboundEnvelope =>
            buildClientRequest(message, { names, principal, replyTo, deadlineMs: 30_000 });

        const cases: Array<{ reason: string; envelope: OutboundEnvelope; code?: number }> = [];
        const mismatch = valid(1);
        mismatch.headers['mcp-name'] = 'echo';
        cases.push({ reason: 'mirror-mismatch', envelope: mismatch, code: -32020 });
        const notJson = valid(2);
        notJson.body = new TextEncoder().encode('{"jsonrpc": "2.0", "id": 2,');
        cases.push({ reason: 'parse-error', envelope: notJson, code: -32700 });
        const tooLarge = valid(3, toolCall(3, 'echo', { pad: 'x'.repeat(8192) }) as JsonRpcRequest);
        cases.push({ reason: 'message-too-large', envelope: tooLarge, code: -32600 });
        const batch = valid(4);
        batch.body = new TextEncoder().encode(`[${new TextDecoder().decode(batch.body)}]`);
        cases.push({ reason: 'invalid-request', envelope: batch, code: -32600 });
        const unaddressable = valid(5);
        delete unaddressable.properties.replyTo;
        cases.push({ reason: 'unaddressable', envelope: unaddressable });
        const anonymous = valid(6);
        delete anonymous.properties.userId; // RabbitMQ accepts a publish without user_id
        cases.push({ reason: 'principal-required', envelope: anonymous, code: -32600 });
        // A notification with reply_to, on the control queue.
        const badNotification = buildClientNotification({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1 } }, { names, principal, targetMessageId: 'm' });
        badNotification.properties.replyTo = replyTo;
        cases.push({ reason: 'invalid-notification', envelope: badNotification });

        for (const { envelope } of cases) await c.publish(envelope);
        await until(() => events.filter((e) => e.outcome === 'dead-lettered').length === cases.length);

        const dead = await deadLetters();
        for (const { reason, envelope, code } of cases) {
            const copy = dead.find((m) => m.properties.messageId === envelope.properties.messageId);
            expect({ reason, found: copy !== undefined }).toEqual({ reason, found: true });
            const headers = copy!.properties.headers ?? {};
            const original = envelope.properties.userId; // absent for principal-required
            expect({ reason, header: headers[REJECT_REASON_HEADER], original: headers[ORIGINAL_USER_ID_HEADER] }).toEqual({ reason, header: reason, original });
            expect(copy!.fields.routingKey).toBe(`dead.${SVC}.${reason}`);
            expect(copy!.properties.userId).toBe(s.principal);
            expect(copy!.properties.expiration).toBeUndefined();
            expect(Buffer.compare(copy!.content, Buffer.from(envelope.body))).toBe(0); // the body, octet for octet
            const answer = c.received(replyTo).find((r) => r.correlationId === envelope.properties.messageId);
            if (code === undefined) expect({ reason, answered: answer !== undefined }).toEqual({ reason, answered: false });
            else expect({ reason, code: (answer?.body['error'] as { code?: number } | undefined)?.code }).toEqual({ reason, code });
        }
        await s.close();
        expect(await requestQueueDepth()).toBe(0); // every rejected request was acked
    });

    describe('listen (§6.3)', () => {
        const listen = (id = 'listen-1'): JsonRpcRequest => ({ jsonrpc: '2.0', id, method: 'subscriptions/listen', params: modernParams({ notifications: { toolsListChanged: true } }) });

        it('the acknowledgement comes first, and the delivery is acked then, not at stream end: an instance crash does not redeliver the stream', async () => {
            const proxy = await TcpProxy.start(brokerAddress());
            proxies.push(proxy);
            const { s } = await server(fixtureFactory(), { connect: (url, socketOptions) => amqp.connect(proxy.url(url), socketOptions) });
            const c = await client();
            const replyTo = await c.replyQueue();
            const listenId = await c.request(replyTo, listen());
            const ack = await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/subscriptions/acknowledged');
            expect(c.received(replyTo)[0]).toBe(ack);
            expect(ack.correlationId).toBe(listenId);
            await settle(200); // the ack of the delivery follows the confirm

            // The instance's connection dies without a goodbye; an unacked listen would be redelivered.
            proxy.refuse(true);
            proxy.dropAll();
            servers.splice(servers.indexOf(s), 1);
            void s.close().catch(() => undefined);
            await server(fixtureFactory());
            await settle(1_500);
            expect(c.received(replyTo).filter((r) => r.body['method'] === 'notifications/subscriptions/acknowledged')).toHaveLength(1);
            expect(await requestQueueDepth()).toBe(0);
        });

        it('the lifetime bound ends the stream: notifications/cancelled, then the complete result, then nothing more', async () => {
            const { s } = await server(fixtureFactory(), { maxListenMs: 1_000 });
            const c = await client();
            const replyTo = await c.replyQueue();
            const listenId = await c.request(replyTo, listen());
            await c.waitFor(replyTo, isResponse, 10_000);
            s.bus.publish({ kind: 'tools_list_changed' }); // after the end: not relayed
            await settle(500);
            const stream = c.received(replyTo);
            expect(stream.map((r) => r.body['method'] ?? 'response')).toEqual(['notifications/subscriptions/acknowledged', 'notifications/cancelled', 'response']);
            expect(stream.every((r) => r.correlationId === listenId)).toBe(true);
            expect(stream[1]!.body).toMatchObject({ params: { requestId: 'listen-1' } });
            expect(stream[2]!.body).toMatchObject({ id: 'listen-1', result: { resultType: 'complete' } });
        });

        it('change events reach the stream; a client cancellation stops it with no result', async () => {
            const { s, events } = await server(fixtureFactory());
            const c = await client();
            const replyTo = await c.replyQueue();
            const listenId = await c.request(replyTo, listen());
            await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/subscriptions/acknowledged');
            s.bus.publish({ kind: 'tools_list_changed' });
            await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/tools/list_changed');
            await c.notify({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 'listen-1' } }, listenId);
            await until(() => events.length === 1);
            expect(events[0]).toMatchObject({ outcome: 'cancelled' });
            s.bus.publish({ kind: 'tools_list_changed' });
            await settle(500);
            expect(c.received(replyTo).map((r) => r.body['method'] ?? 'response')).toEqual(['notifications/subscriptions/acknowledged', 'notifications/tools/list_changed']);
        });
    });
});
