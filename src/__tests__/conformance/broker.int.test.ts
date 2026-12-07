/**
 * Conformance pins on a real RabbitMQ 4.x with one server instance (plan §8, BINDING §13.3):
 * P1, P4 and P11 at the broker level, and P12.
 *
 * The server is the fixture of harness.ts. The client is WireClient: raw amqplib and
 * binding-core's builders, so these pins test the server against the binding itself.
 */

import amqp from 'amqplib';
import { Client as V1Client } from '@modelcontextprotocol/sdk/client/index.js';
import { AMQPClientTransport as V1ClientTransport } from '../../legacy/transports/index.js';
import {
    buildClientRequest,
    buildServerMessage,
    classifyInbound,
    REJECT_REASON_HEADER,
    type BindingNames,
} from '../../binding/index.js';
import { AmqpServerProfile, type InboundDelivery } from '../../profile/amqp091/server-profile.js';
import { brokerUrl, testNamespace } from '../support/broker.js';
import {
    FIXTURE_TOOLS,
    isResponse,
    pin,
    settle,
    startInstance,
    toolCall,
    WireClient,
    type InstanceHandle,
} from './harness.js';

const SVC = 'svc';

describe('conformance pins, one instance on RabbitMQ 4.x', () => {
    let names: BindingNames;
    const clients: WireClient[] = [];
    const instances: InstanceHandle[] = [];

    async function client(): Promise<WireClient> {
        const c = await WireClient.open(names);
        clients.push(c);
        return c;
    }

    async function instance(options: Partial<Parameters<typeof startInstance>[0]> = {}): Promise<InstanceHandle> {
        const i = await startInstance({ names, ...options });
        instances.push(i);
        return i;
    }

    beforeEach(() => {
        names = { ns: testNamespace('conf'), svc: SVC };
    });

    afterEach(async () => {
        for (const i of instances.splice(0)) await i.stop();
        for (const c of clients.splice(0)) await c.close();
        const conn = await amqp.connect(brokerUrl());
        const ch = await conn.createChannel();
        ch.on('error', () => undefined);
        for (const q of [`${names.ns}.${SVC}.requests`, `${names.ns}.mcp.dead`]) await ch.deleteQueue(q).catch(() => undefined);
        for (const x of ['mcp', 'mcp.events', 'mcp.dlx', 'mcp.routing']) await ch.deleteExchange(`${names.ns}.${x}`).catch(() => undefined);
        await conn.close();
    });

    // The harness is only as good as its client: prove WireClient and the 0-9.1 profile agree on
    // the envelope before any pin relies on it.
    it('harness: WireClient puts a request on the wire that binding-core dispatches, and receives the correlated reply', async () => {
        const deliveries: InboundDelivery[] = [];
        const profile = new AmqpServerProfile({ url: brokerUrl(), names });
        await profile.start({ request: (d) => deliveries.push(d) });
        try {
            const c = await client();
            const replyTo = await c.replyQueue();
            const messageId = await c.request(replyTo, toolCall(1, FIXTURE_TOOLS.echo, { who: 'harness' }));
            const end = Date.now() + 10_000;
            while (deliveries.length === 0 && Date.now() < end) await settle(20);
            const decision = classifyInbound(deliveries[0]!.envelope, { svc: SVC, consumedAt: Date.now() });
            expect(decision).toMatchObject({ kind: 'request', messageId, replyTo, method: 'tools/call', name: 'echo' });
            await profile.publish(buildServerMessage('{"jsonrpc":"2.0","id":1,"result":{"content":[]}}', {
                principal: profile.principal, requestMessageId: messageId, replyTo,
            }));
            deliveries[0]!.ack();
            const reply = await c.waitFor(replyTo, isResponse);
            expect(reply.correlationId).toBe(messageId);
            expect(reply.body).toEqual({ jsonrpc: '2.0', id: 1, result: { content: [] } });
        } finally {
            await profile.close();
        }
    });

    pin('P1', 'one instance: two clients send tools/call with id 1 at once; each gets exactly one response, its own, at its own reply address', ['serveAmqp'], async () => {
        await instance();
        const [a, b] = [await client(), await client()];
        const [qa, qb] = [await a.replyQueue(), await b.replyQueue()];
        const [ma, mb] = await Promise.all([
            a.request(qa, toolCall(1, FIXTURE_TOOLS.echo, { who: 'client-a' })),
            b.request(qb, toolCall(1, FIXTURE_TOOLS.echo, { who: 'client-b' })),
        ]);
        const [ra, rb] = await Promise.all([a.waitFor(qa, isResponse), b.waitFor(qb, isResponse)]);
        expect(ra.correlationId).toBe(ma);
        expect(rb.correlationId).toBe(mb);
        expect(ra.raw.toString()).toContain('client-a');
        expect(ra.raw.toString()).not.toContain('client-b');
        expect(rb.raw.toString()).toContain('client-b');
        expect(rb.raw.toString()).not.toContain('client-a');
        await settle(500);
        expect(a.received(qa).filter(isResponse)).toHaveLength(1);
        expect(b.received(qb).filter(isResponse)).toHaveLength(1);
    });

    pin('P4', 'progress and log messages for a request reach only its reply address, and no log message is sent without logLevel', ['serveAmqp'], async () => {
        await instance();
        const [a, b] = [await client(), await client()];
        const [qa, qb] = [await a.replyQueue(), await b.replyQueue()];
        const ma = await a.request(qa, toolCall(1, FIXTURE_TOOLS.progress, {}, {
            progressToken: 'tok-a',
            'io.modelcontextprotocol/logLevel': 'debug',
        }));
        const mb = await b.request(qb, toolCall(1, FIXTURE_TOOLS.progress, {}, { progressToken: 'tok-b' }));
        await Promise.all([a.waitFor(qa, isResponse), b.waitFor(qb, isResponse)]);
        await settle(300);

        const methods = (list: ReturnType<WireClient['received']>) => list.map((r) => r.body['method']).filter(Boolean);
        expect(methods(a.received(qa))).toEqual(expect.arrayContaining(['notifications/progress', 'notifications/message']));
        expect(methods(b.received(qb))).toContain('notifications/progress');
        expect(methods(b.received(qb))).not.toContain('notifications/message'); // b set no logLevel
        // Every message on a reply queue is about that queue's request, and nothing crossed over.
        expect(a.received(qa).every((r) => r.correlationId === ma)).toBe(true);
        expect(b.received(qb).every((r) => r.correlationId === mb)).toBe(true);
        expect(b.received(qb).some((r) => r.raw.toString().includes('tok-a'))).toBe(false);
    });

    pin('P11', 'a request past its deadline is not dispatched, and is dead-lettered', ['serveAmqp'], async () => {
        const server = await instance();
        const c = await client();
        const replyTo = await c.replyQueue();
        const envelope = buildClientRequest(toolCall(1, FIXTURE_TOOLS.touch), { names, principal: c.principal, replyTo, deadlineMs: 100 });
        await c.publish(envelope);
        await settle(1_000);
        expect(c.received(replyTo)).toEqual([]);
        expect((await server.dispatched()).map((d) => d.messageId)).not.toContain(envelope.properties.messageId);
        // The broker may expire it first (x-death) or the instance may (x-mcp-reject-reason); either way it is evidence, not lost.
        const ch = await c.conn.createChannel();
        const dead = await ch.get(`${names.ns}.mcp.dead`, { noAck: true });
        expect(dead).not.toBe(false);
        const headers = (dead as amqp.GetMessage).properties.headers ?? {};
        expect(headers[REJECT_REASON_HEADER] === 'deadline-exceeded' || Array.isArray(headers['x-death'])).toBe(true);
    });

    pin('P11', 'an unaddressable request (no reply_to) is dead-lettered with reason unaddressable and not dispatched', ['serveAmqp'], async () => {
        const server = await instance();
        const c = await client();
        const envelope = buildClientRequest(toolCall(1, FIXTURE_TOOLS.touch), { names, principal: c.principal, replyTo: 'unused', deadlineMs: 30_000 });
        delete envelope.properties.replyTo;
        await c.publish(envelope);
        const ch = await c.conn.createChannel();
        let dead: amqp.GetMessage | false = false;
        const end = Date.now() + 10_000;
        while (dead === false && Date.now() < end) {
            dead = await ch.get(`${names.ns}.mcp.dead`, { noAck: true });
            if (dead === false) await settle(50);
        }
        expect(dead).not.toBe(false);
        expect((dead as amqp.GetMessage).properties.headers?.[REJECT_REASON_HEADER]).toBe('unaddressable');
        expect((dead as amqp.GetMessage).properties.messageId).toBe(envelope.properties.messageId);
        expect((await server.dispatched()).map((d) => d.messageId)).not.toContain(envelope.properties.messageId);
    });

    pin('P12', 'legacy era: a 1.x client (correlationId on requests, initialize first) runs initialize, tools/list and tools/call unchanged', ['serveAmqp', 'legacyEra'], async () => {
        await instance({ legacy: 'serve' });
        const transport = new V1ClientTransport({
            amqpUrl: brokerUrl(),
            exchangeName: names.ns,
            serverQueuePrefix: `${names.ns}.${SVC}`,
        });
        const v1 = new V1Client({ name: 'p12-legacy-client', version: '1.2.0' });
        await v1.connect(transport); // initialize, then notifications/initialized
        try {
            const tools = await v1.listTools();
            expect(tools.tools.map((t) => t.name)).toEqual(expect.arrayContaining(Object.values(FIXTURE_TOOLS)));
            const result = await v1.callTool({ name: FIXTURE_TOOLS.echo, arguments: { who: 'legacy' } });
            expect(JSON.stringify(result)).toContain('legacy');
            await v1.ping();
        } finally {
            await v1.close();
        }
    });
});
