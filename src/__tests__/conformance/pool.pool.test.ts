/**
 * Conformance pins that need two server instances on one broker (plan §8, BINDING §13.3): P5, P6,
 * P9, P10, and P1's pool case. The merge bar runs this file as its own check, `two-instance`
 * (jest.pool.config.js).
 *
 * Each instance is a separate process (harness.ts `startInstance`), so P9 can kill one mid-call
 * and the broker sees a real connection loss.
 */

import amqp from 'amqplib';
import type { BindingNames } from '../../binding/index.js';
import { brokerUrl, testNamespace } from '../support/broker.js';
import {
    FIXTURE_TOOLS,
    isResponse,
    modernParams,
    pin,
    settle,
    startInstance,
    toolCall,
    WireClient,
    type InstanceHandle,
    type InstanceOptions,
} from './harness.js';

const SVC = 'svc';
const POOL_KEY = 'a1'.repeat(32); // a shared 32-byte requestState key, hex
const LISTEN_TYPES = { toolsListChanged: true };

describe('conformance pins, two instances on one RabbitMQ 4.x', () => {
    let names: BindingNames;
    const clients: WireClient[] = [];
    const instances: InstanceHandle[] = [];

    async function client(): Promise<WireClient> {
        const c = await WireClient.open(names);
        clients.push(c);
        return c;
    }

    async function instance(options: Partial<InstanceOptions> = {}): Promise<InstanceHandle> {
        const i = await startInstance({ names, requestStateKey: POOL_KEY, ...options });
        instances.push(i);
        return i;
    }

    beforeEach(() => {
        names = { ns: testNamespace('pool'), svc: SVC };
    });

    afterEach(async () => {
        for (const i of instances.splice(0)) await i.stop().catch(() => undefined);
        for (const c of clients.splice(0)) await c.close();
        const conn = await amqp.connect(brokerUrl());
        const ch = await conn.createChannel();
        ch.on('error', () => undefined);
        for (const q of [`${names.ns}.${SVC}.requests`, `${names.ns}.mcp.dead`]) await ch.deleteQueue(q).catch(() => undefined);
        for (const x of ['mcp', 'mcp.events', 'mcp.dlx', 'mcp.routing']) await ch.deleteExchange(`${names.ns}.${x}`).catch(() => undefined);
        await conn.close();
    });

    pin('P1', 'two instances: two clients send tools/call with id 1 at once; each gets exactly one response, its own', ['serveAmqp'], async () => {
        await instance();
        await instance();
        const [a, b] = [await client(), await client()];
        const [qa, qb] = [await a.replyQueue(), await b.replyQueue()];
        const rounds = 10;
        for (let n = 0; n < rounds; n++) {
            await Promise.all([
                a.request(qa, toolCall(1, FIXTURE_TOOLS.echo, { who: `a-${n}` })),
                b.request(qb, toolCall(1, FIXTURE_TOOLS.echo, { who: `b-${n}` })),
            ]);
        }
        const end = Date.now() + 15_000;
        while ((a.received(qa).filter(isResponse).length < rounds || b.received(qb).filter(isResponse).length < rounds) && Date.now() < end) {
            await settle(50);
        }
        await settle(300);
        expect(a.received(qa).filter(isResponse)).toHaveLength(rounds);
        expect(b.received(qb).filter(isResponse)).toHaveLength(rounds);
        expect(a.received(qa).some((r) => r.raw.toString().includes('"b-'))).toBe(false);
        expect(b.received(qb).some((r) => r.raw.toString().includes('"a-'))).toBe(false);
    }, 30_000);

    pin('P5', 'two instances on one {svc}: every request is answered exactly once, and both instances serve', ['serveAmqp'], async () => {
        const [s1, s2] = [await instance(), await instance()];
        const c = await client();
        const replyTo = await c.replyQueue();
        const sent: string[] = [];
        for (let id = 1; id <= 40; id++) sent.push(await c.request(replyTo, toolCall(id, FIXTURE_TOOLS.touch, { n: id })));
        const end = Date.now() + 15_000;
        while (c.received(replyTo).filter(isResponse).length < sent.length && Date.now() < end) await settle(50);
        await settle(500);

        const answered = c.received(replyTo).filter(isResponse).map((r) => r.correlationId);
        expect(answered.sort()).toEqual([...sent].sort()); // each exactly once: no gaps, no repeats
        const d1 = (await s1.dispatched()).map((d) => d.messageId);
        const d2 = (await s2.dispatched()).map((d) => d.messageId);
        expect(d1.filter((m) => d2.includes(m))).toEqual([]); // no request executed on both
        expect([...d1, ...d2].sort()).toEqual([...sent].sort());
        expect(d1.length).toBeGreaterThan(0);
        expect(d2.length).toBeGreaterThan(0);
    }, 30_000);

    pin('P6', 'listen: the acknowledgement comes first, and a change event published on S2 reaches the stream held by S1', ['serveAmqp', 'eventBus'], async () => {
        await instance(); // S1 is the only consumer when the listen arrives, so it holds the stream
        const c = await client();
        const replyTo = await c.replyQueue();
        const listenId = await c.request(replyTo, { jsonrpc: '2.0', id: 'listen-1', method: 'subscriptions/listen', params: modernParams({ notifications: LISTEN_TYPES }) });
        const ack = await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/subscriptions/acknowledged');
        expect(c.received(replyTo)[0]).toBe(ack); // first message of the stream
        expect(ack.correlationId).toBe(listenId);

        const s2 = await instance();
        await s2.changed('tools_list_changed');
        const changed = await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/tools/list_changed');
        expect(changed.correlationId).toBe(listenId);
        expect(JSON.stringify(changed.body)).toContain('io.modelcontextprotocol/subscriptionId');
    }, 30_000);

    pin('P6', 'listen: a returned reply ends the stream; nothing more is sent to that address', ['serveAmqp', 'eventBus'], async () => {
        await instance();
        const c = await client();
        const replyTo = await c.replyQueue();
        await c.request(replyTo, { jsonrpc: '2.0', id: 'listen-1', method: 'subscriptions/listen', params: modernParams({ notifications: LISTEN_TYPES }) });
        await c.waitFor(replyTo, (r) => r.body['method'] === 'notifications/subscriptions/acknowledged');
        const s2 = await instance();

        // The client goes away. The next event S1 relays is returned (312), which ends the stream.
        await c.ch.deleteQueue(replyTo);
        await s2.changed('tools_list_changed');
        await settle(500);
        // The same address comes back; an ended stream must not use it again.
        const again = await c.replyQueue(replyTo);
        await s2.changed('tools_list_changed');
        await settle(1_000);
        expect(c.received(again)).toEqual([]);
    }, 30_000);

    pin('P6', 'listen: maxListenMs ends the stream with notifications/cancelled, then the complete result, then nothing', ['serveAmqp'], async () => {
        await instance({ maxListenMs: 1_500 });
        const c = await client();
        const replyTo = await c.replyQueue();
        const listenId = await c.request(replyTo, { jsonrpc: '2.0', id: 'listen-1', method: 'subscriptions/listen', params: modernParams({ notifications: LISTEN_TYPES }) });
        const done = await c.waitFor(replyTo, isResponse, 10_000);
        await settle(500);
        const stream = c.received(replyTo);
        expect(stream.every((r) => r.correlationId === listenId)).toBe(true);
        const last = stream.length - 1;
        expect(stream[last]).toBe(done); // nothing after the terminal result
        expect(done.body).toMatchObject({ id: 'listen-1', result: { resultType: 'complete' } });
        expect(stream[last - 1]!.body).toMatchObject({ method: 'notifications/cancelled', params: { requestId: 'listen-1' } });
    }, 30_000);

    pin('P9', 'a non-idempotent tools/call redelivered after its instance dies is refused, and its side effect is not run again', ['serveAmqp'], async () => {
        const s1 = await instance();
        const c = await client();
        const replyTo = await c.replyQueue();
        const messageId = await c.request(replyTo, toolCall(1, FIXTURE_TOOLS.slow, { ms: 5_000 }));
        const end = Date.now() + 10_000;
        while (!(await s1.dispatched()).some((d) => d.messageId === messageId) && Date.now() < end) await settle(50);
        const s2 = await instance();
        await s1.kill(); // mid-call: the delivery was never acked, so the broker redelivers it to S2

        const reply = await c.waitFor(replyTo, isResponse, 15_000);
        expect(reply.correlationId).toBe(messageId);
        expect(reply.body).toMatchObject({
            id: 1,
            error: { code: -32603, data: { reason: 'redelivered-non-idempotent' } },
        });
        expect((await s2.dispatched()).some((d) => d.messageId === messageId)).toBe(false);
    }, 40_000);

    pin('P9', 'a readOnlyHint tools/call redelivered after its instance dies is executed again and answered', ['serveAmqp'], async () => {
        const s1 = await instance();
        const c = await client();
        const replyTo = await c.replyQueue();
        const messageId = await c.request(replyTo, toolCall(1, FIXTURE_TOOLS.slowReadOnly, { ms: 5_000 }));
        const end = Date.now() + 10_000;
        while (!(await s1.dispatched()).some((d) => d.messageId === messageId) && Date.now() < end) await settle(50);
        const s2 = await instance();
        await s1.kill();

        const reply = await c.waitFor(replyTo, isResponse, 20_000);
        expect(reply.correlationId).toBe(messageId);
        expect(reply.body).toHaveProperty('result');
        expect((await s2.dispatched()).some((d) => d.messageId === messageId)).toBe(true);
    }, 40_000);

    async function mrtrAcrossInstances(secondKey: string): Promise<Record<string, unknown>> {
        const s1 = await instance();
        const c = await client();
        const replyTo = await c.replyQueue();
        await c.request(replyTo, toolCall(1, FIXTURE_TOOLS.ask, { question: 'colour?' }));
        const first = await c.waitFor(replyTo, isResponse);
        const result = first.body['result'] as Record<string, unknown>;
        expect(result['resultType']).toBe('input_required');
        const requestState = result['requestState'];
        expect(typeof requestState).toBe('string');

        // S1 leaves; only S2 can take the retry, a new request with a new id and message_id (§6.2).
        await s1.stop();
        await instance({ requestStateKey: secondKey });
        const inputRequests = result['inputRequests'] as Record<string, unknown>;
        const inputResponses = Object.fromEntries(Object.keys(inputRequests).map((k) => [k, { action: 'accept', content: { answer: 'blue' } }]));
        await c.request(replyTo, {
            jsonrpc: '2.0',
            id: 2,
            method: 'tools/call',
            params: modernParams({ name: FIXTURE_TOOLS.ask, arguments: { question: 'colour?' }, requestState, inputResponses }),
        });
        return (await c.waitFor(replyTo, (r) => isResponse(r) && r.body['id'] === 2, 15_000)).body;
    }

    pin('P10', 'an MRTR retry served by a different instance of the pool verifies the requestState the first one minted', ['serveAmqp', 'mrtrPool'], async () => {
        const retry = await mrtrAcrossInstances(POOL_KEY);
        expect(retry).toHaveProperty('result');
        expect(JSON.stringify(retry)).toContain('blue');
    }, 30_000);

    pin('P10', 'with a key per instance, the same retry fails verification: a pool needs one shared key', ['serveAmqp', 'mrtrPool'], async () => {
        const retry = await mrtrAcrossInstances('b2'.repeat(32));
        expect(retry).toMatchObject({ error: { code: -32602 } });
    }, 30_000);
});
