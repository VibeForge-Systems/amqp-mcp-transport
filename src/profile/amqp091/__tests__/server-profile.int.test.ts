/**
 * The AMQP 0-9.1 server profile against a real RabbitMQ 4.x: topology (BINDING §4.1, S1),
 * consumption and acks (§7.2), mandatory confirmed publishing and returns (§7.3), backpressure
 * (§7.3 item 4) and recovery.
 *
 * Every test works in its own namespace and removes its durable objects afterwards.
 */

import { EventEmitter } from 'node:events';
import amqp, { type ChannelModel, type ConfirmChannel } from 'amqplib';
import {
    buildClientNotification,
    buildClientRequest,
    buildDeadLetter,
    buildServerMessage,
    REJECT_REASON_HEADER,
    serverTopology,
    type BindingNames,
    type JsonRpcRequest,
    type OutboundEnvelope,
} from '../../../binding/index.js';
import { brokerAddress, brokerUrl, brokerUser, management, testNamespace } from '../../../__tests__/support/broker.js';
import { TcpProxy } from '../../../__tests__/support/tcp-proxy.js';
import { asBuffer, toPublishOptions } from '../envelope.js';
import { ConnectionLostError, DrainTimeoutError, NO_ROUTE, TopologyMismatchError } from '../errors.js';
import { AmqpServerProfile, type AmqpServerProfileOptions, type InboundDelivery } from '../server-profile.js';

const SVC = 'svc';

// ─── helpers ────────────────────────────────────────────────────────────────

function eventually<T>(emitter: EventEmitter, event: string, timeoutMs = 15_000): Promise<T[]> {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`no '${event}' within ${timeoutMs} ms`)), timeoutMs);
        emitter.once(event, (...args: T[]) => {
            clearTimeout(timer);
            resolve(args);
        });
    });
}

async function until(check: () => boolean | Promise<boolean>, timeoutMs = 10_000): Promise<void> {
    const end = Date.now() + timeoutMs;
    while (Date.now() < end) {
        if (await check()) return;
        await new Promise((r) => setTimeout(r, 25));
    }
    throw new Error('condition not met in time');
}

/** Collects deliveries per role and lets a test wait for the n-th one. */
class Inbox extends EventEmitter {
    readonly requests: InboundDelivery[] = [];
    readonly control: InboundDelivery[] = [];
    readonly events: InboundDelivery[] = [];
    readonly handlers = {
        request: (d: InboundDelivery) => this.push(this.requests, d),
        control: (d: InboundDelivery) => this.push(this.control, d),
        event: (d: InboundDelivery) => this.push(this.events, d),
    };
    private push(list: InboundDelivery[], d: InboundDelivery): void {
        list.push(d);
        this.emit('delivery');
    }
    async count(list: 'requests' | 'control' | 'events', n: number, timeoutMs = 10_000): Promise<void> {
        await until(() => this[list].length >= n, timeoutMs);
    }
}

/** A raw test client: publishes envelopes the way a conforming client would, and owns a reply queue. */
class RawClient {
    private constructor(readonly conn: ChannelModel, readonly ch: ConfirmChannel) {}
    static async open(): Promise<RawClient> {
        const conn = await amqp.connect(brokerUrl());
        const ch = await conn.createConfirmChannel();
        ch.on('error', () => undefined);
        return new RawClient(conn, ch);
    }
    async publish(envelope: OutboundEnvelope): Promise<void> {
        this.ch.publish(envelope.exchange, envelope.routingKey, asBuffer(envelope.body), toPublishOptions(envelope));
        await this.ch.waitForConfirms();
    }
    async close(): Promise<void> {
        await this.conn.close().catch(() => undefined);
    }
}

function request(names: BindingNames, id: number, replyTo: string, method = 'tools/list'): OutboundEnvelope {
    const message: JsonRpcRequest = {
        jsonrpc: '2.0',
        id,
        method,
        params: { _meta: { 'io.modelcontextprotocol/protocolVersion': '2026-07-28' } },
    };
    return buildClientRequest(message, { names, principal: brokerUser(), replyTo, deadlineMs: 60_000 });
}

/** Remove a namespace's durable objects; exclusive ones die with their connections. */
async function cleanup(ns: string): Promise<void> {
    const conn = await amqp.connect(brokerUrl());
    try {
        const ch = await conn.createChannel();
        ch.on('error', () => undefined);
        for (const q of [`${ns}.${SVC}.requests`, `${ns}.mcp.dead`]) await ch.deleteQueue(q).catch(() => undefined);
        for (const x of [`${ns}.mcp`, `${ns}.mcp.events`, `${ns}.mcp.dlx`, `${ns}.mcp.routing`]) {
            await ch.deleteExchange(x).catch(() => undefined);
        }
    } finally {
        await conn.close().catch(() => undefined);
    }
}

const enc = encodeURIComponent;

interface MgmtQueue {
    name: string;
    type: string;
    durable: boolean;
    exclusive: boolean;
    auto_delete: boolean;
    arguments: Record<string, unknown>;
    consumers?: number;
    messages?: number;
}

interface MgmtExchange {
    name: string;
    type: string;
    durable: boolean;
}

interface MgmtBinding {
    source: string;
    routing_key: string;
}

// ─── suite ──────────────────────────────────────────────────────────────────

describe('AmqpServerProfile on RabbitMQ 4.x', () => {
    const profiles: AmqpServerProfile[] = [];
    const clients: RawClient[] = [];
    const proxies: TcpProxy[] = [];
    let ns: string;
    let names: BindingNames;

    function profile(options: Partial<AmqpServerProfileOptions> = {}): AmqpServerProfile {
        const p = new AmqpServerProfile({
            url: brokerUrl(),
            names,
            prefetch: 4,
            maxQueuedRequests: 100,
            recovery: { initialDelayMs: 50, maxDelayMs: 500 },
            ...options,
        });
        profiles.push(p);
        return p;
    }

    async function client(): Promise<RawClient> {
        const c = await RawClient.open();
        clients.push(c);
        return c;
    }

    async function proxy(): Promise<TcpProxy> {
        const p = await TcpProxy.start(brokerAddress());
        proxies.push(p);
        return p;
    }

    beforeEach(() => {
        ns = testNamespace('prof');
        names = { ns, svc: SVC };
    });

    afterEach(async () => {
        // Proxies first: a profile behind a stalled proxy would otherwise wait out its close timeout.
        for (const p of proxies.splice(0)) await p.close();
        for (const p of profiles.splice(0)) await p.close();
        for (const c of clients.splice(0)) await c.close();
        await cleanup(ns);
    });

    it('S1: declares every BINDING §4.1 object with exactly its listed arguments', async () => {
        const p = profile({ legacy: 'serve' });
        await p.start(new Inbox().handlers);
        const expected = serverTopology({
            ...names,
            instance: p.instance,
            maxQueuedRequests: 100,
            deadLetterMaxLength: 10_000,
            deadLetterTtlMs: 7 * 24 * 60 * 60 * 1000,
            legacy: 'serve',
        });

        for (const x of expected.exchanges) {
            const got = await management<MgmtExchange>(`/exchanges/%2F/${enc(x.name)}`);
            expect(got).toMatchObject({ name: x.name, type: 'topic', durable: true });
        }
        for (const q of expected.queues) {
            const got = await management<MgmtQueue>(`/queues/%2F/${enc(q.name)}`);
            expect(got).toBeDefined();
            expect({ durable: got!.durable, exclusive: got!.exclusive, auto_delete: got!.auto_delete })
                .toEqual({ durable: q.durable, exclusive: q.exclusive, auto_delete: q.autoDelete });
            // §4.1 lists the control and event queues as classic; binding-core declares them without
            // arguments, and RabbitMQ 4.x records the type it chose.
            const declaredType = q.arguments['x-queue-type'] ?? 'classic';
            expect(got!.type).toBe(declaredType);
            expect(got!.arguments).toEqual({ 'x-queue-type': declaredType, ...q.arguments });
        }
        // The table's literal values, so a change to binding-core cannot silently move both sides.
        const requests = await management<MgmtQueue>(`/queues/%2F/${enc(`${ns}.${SVC}.requests`)}`);
        expect(requests!.type).toBe('quorum');
        expect(requests!.arguments).toEqual({
            'x-queue-type': 'quorum',
            'x-delivery-limit': 3,
            'x-dead-letter-exchange': `${ns}.mcp.dlx`,
            'x-max-length': 100,
            'x-overflow': 'reject-publish',
        });
        expect(requests!.arguments).not.toHaveProperty('x-message-ttl');

        for (const b of expected.bindings) {
            const got = await management<MgmtBinding[]>(`/queues/%2F/${enc(b.queue)}/bindings`);
            expect(got!.map((x) => `${x.source} ${x.routing_key}`)).toContain(`${b.exchange} ${b.pattern}`);
        }
    });

    it('S1: binds no legacy exchange or keys when the legacy era is rejected', async () => {
        const p = profile({ legacy: 'reject' });
        await p.start(new Inbox().handlers);
        expect(await management(`/exchanges/%2F/${enc(`${ns}.mcp.routing`)}`)).toBeUndefined();
        const got = await management<MgmtBinding[]>(`/queues/%2F/${enc(`${ns}.${SVC}.requests`)}/bindings`);
        expect(got!.map((x) => x.routing_key).filter((k) => k.startsWith('mcp.'))).toEqual([]);
    });

    it.each([
        ['a classic queue', { durable: true }],
        ['a quorum queue with RabbitMQ\'s default delivery limit of 20', {
            durable: true,
            arguments: { 'x-queue-type': 'quorum', 'x-delivery-limit': 20 },
        }],
    ])('S1: fails start on PRECONDITION_FAILED when the request queue already exists as %s', async (_label, options) => {
        const c = await client();
        const admin = await c.conn.createChannel();
        await admin.assertQueue(`${ns}.${SVC}.requests`, options);
        await admin.close();

        let connects = 0;
        const p = profile({ connect: (url, socketOptions) => { connects++; return amqp.connect(url, socketOptions); } });
        const err = await p.start(new Inbox().handlers).then(() => undefined, (e: unknown) => e);
        expect(err).toBeInstanceOf(TopologyMismatchError);
        expect((err as TopologyMismatchError).object).toBe(`${ns}.${SVC}.requests`);
        expect((err as TopologyMismatchError).message).toMatch(/PRECONDITION_FAILED/);
        await new Promise((r) => setTimeout(r, 300));
        expect(connects).toBe(1); // no retry: the instance does not run with a different queue shape
        expect(p.state).toBe('failed');
        const check = await c.conn.createChannel();
        expect((await check.checkQueue(`${ns}.${SVC}.requests`)).consumerCount).toBe(0);
    });

    it('consumes requests with manual acks; the prefetch is the concurrency bound (§7.2 item 1)', async () => {
        const inbox = new Inbox();
        const p = profile({ prefetch: 2 });
        await p.start(inbox.handlers);
        const c = await client();
        for (const id of [1, 2, 3]) await c.publish(request(names, id, 'amq.gen-unused'));

        await inbox.count('requests', 2);
        await new Promise((r) => setTimeout(r, 200));
        expect(inbox.requests).toHaveLength(2); // the third waits for a free slot

        const first = inbox.requests[0]!;
        expect(first.role).toBe('requests');
        expect(first.envelope.exchange).toBe(`${ns}.mcp`);
        expect(first.envelope.routingKey).toBe(`req.${SVC}.tools.list`);
        expect(first.envelope.properties.userId).toBe(brokerUser());
        expect(first.envelope.properties.replyTo).toBe('amq.gen-unused');
        expect(first.envelope.headers['mcp-method']).toBe('tools/list');
        expect(first.envelope.redelivered).toBe(false);
        expect(JSON.parse(Buffer.from(first.envelope.body).toString('utf8'))).toMatchObject({ id: 1, method: 'tools/list' });

        expect(first.ack()).toBe(true);
        await inbox.count('requests', 3);
        for (const d of inbox.requests.slice(1)) d.ack();
        await until(async () => (await management<MgmtQueue>(`/queues/%2F/${enc(`${ns}.${SVC}.requests`)}`))?.messages === 0);
    });

    it('control notifications fan out to every instance\'s control queue, acked on receipt (§4.1 rule 5)', async () => {
        const a = new Inbox();
        const b = new Inbox();
        await profile().start(a.handlers);
        await profile().start(b.handlers);
        const c = await client();
        await c.publish(buildClientNotification(
            { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1 } },
            { names, principal: brokerUser(), targetMessageId: 'm-1' },
        ));
        await a.count('control', 1);
        await b.count('control', 1);
        expect(a.control[0]!.envelope.headers['mcp-request-message-id']).toBe('m-1');
        expect(a.control[0]!.ack()).toBe(false); // no-ack consumer: nothing to settle
    });

    it('publishes mandatory on a confirm channel; a reply to a vanished queue surfaces as a typed 312 return (§7.3)', async () => {
        const p = profile();
        await p.start(new Inbox().handlers);
        const c = await client();
        const replyChannel = await c.conn.createChannel();
        const { queue } = await replyChannel.assertQueue('', { exclusive: true, autoDelete: true });
        const got: string[] = [];
        await replyChannel.consume(queue, (msg) => {
            if (msg) got.push(`${msg.properties.correlationId} ${msg.properties.userId}`);
        }, { noAck: true });

        const message = (requestMessageId: string) => buildServerMessage('{"jsonrpc":"2.0","id":1,"result":{}}', {
            principal: p.principal,
            requestMessageId,
            replyTo: queue,
        });
        const returns: unknown[] = [];
        p.on('returned', (r) => returns.push(r));

        await expect(p.publish(message('m-delivered'))).resolves.toBeUndefined();
        await until(() => got.length === 1);
        expect(got[0]).toBe(`m-delivered ${brokerUser()}`);
        expect(returns).toEqual([]);

        await replyChannel.deleteQueue(queue);
        const returned = eventually<unknown>(p, 'returned');
        await expect(p.publish(message('m-returned'))).resolves.toBeUndefined(); // still confirmed
        const [r] = await returned;
        expect(r).toEqual({
            replyCode: NO_ROUTE,
            replyText: 'NO_ROUTE',
            exchange: '',
            routingKey: queue,
            correlationId: 'm-returned',
            messageId: expect.any(String),
        });
    });

    it('recovers from a dropped connection: re-declares exclusive queues, re-creates consumers, redelivers unacked requests', async () => {
        const px = await proxy();
        const inbox = new Inbox();
        const p = profile({ connect: (url, socketOptions) => amqp.connect(px.url(url), socketOptions) });
        await p.start(inbox.handlers);
        const firstControlQueue = `${ns}.${SVC}.ctl.${p.instance}`;
        const c = await client();
        await c.publish(request(names, 1, 'amq.gen-unused'));
        await inbox.count('requests', 1);
        const unacked = inbox.requests[0]!;
        expect(unacked.generation).toBe(1);

        const lost = eventually<Error | number>(p, 'lost');
        const recovered = eventually<number>(p, 'recovered');
        px.dropAll();
        const [, lostGeneration] = await lost;
        expect(lostGeneration).toBe(1);
        await expect(p.publish(buildServerMessage('{}', { principal: p.principal, requestMessageId: 'x', replyTo: 'q' })))
            .rejects.toBeInstanceOf(ConnectionLostError);
        const [generation] = await recovered;
        expect(generation).toBe(2);
        expect(p.state).toBe('ready');

        // The unacked request comes back, marked redelivered; the old delivery can no longer be acked.
        await inbox.count('requests', 2);
        const again = inbox.requests[1]!;
        expect(again.envelope.redelivered).toBe(true);
        expect(again.envelope.properties.messageId).toBe(unacked.envelope.properties.messageId);
        expect(again.generation).toBe(2);
        expect(unacked.ack()).toBe(false);
        expect(again.ack()).toBe(true);

        // The exclusive queues died with the old connection and were declared again, same names (a
        // passive declare of another connection's exclusive queue is refused, so the management API
        // shows they exist, and the deliveries below show they are consumed).
        expect(await management<MgmtQueue>(`/queues/%2F/${enc(firstControlQueue)}`)).toMatchObject({ exclusive: true });
        expect(await management<MgmtQueue>(`/queues/%2F/${enc(`${ns}.${SVC}.evt.${p.instance}`)}`)).toMatchObject({ exclusive: true });
        const check = await c.conn.createChannel();
        expect((await check.checkQueue(`${ns}.${SVC}.requests`)).consumerCount).toBe(1);
        await c.publish(buildClientNotification(
            { jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId: 1 } },
            { names, principal: brokerUser(), targetMessageId: 'm-1' },
        ));
        await inbox.count('control', 1);
        c.ch.publish(`${ns}.mcp.events`, `evt.${SVC}.tools_list_changed`, Buffer.from('{"kind":"tools_list_changed"}'));
        await c.ch.waitForConfirms();
        await inbox.count('events', 1);

        // And new requests reach the re-created consumer.
        await c.publish(request(names, 2, 'amq.gen-unused'));
        await inbox.count('requests', 3);
    });

    it('a restarted instance takes the requests that queued while no instance was running', async () => {
        const first = profile();
        await first.start(new Inbox().handlers);
        const firstControl = `${ns}.${SVC}.ctl.${first.instance}`;
        await first.close();
        expect(await management(`/queues/%2F/${enc(firstControl)}`)).toBeUndefined();

        const c = await client();
        for (const id of [1, 2, 3]) await c.publish(request(names, id, 'amq.gen-unused'));
        const inbox = new Inbox();
        const second = profile();
        expect(second.instance).not.toBe(first.instance);
        await second.start(inbox.handlers);
        await inbox.count('requests', 3);
        const ids = inbox.requests.map((d) => JSON.parse(Buffer.from(d.envelope.body).toString('utf8')).id);
        expect(ids).toEqual([1, 2, 3]);
    });

    it('a lost channel triggers recovery, which re-declares the topology', async () => {
        const p = profile();
        await p.start(new Inbox().handlers);
        const c = await client();
        const admin = await c.conn.createChannel();
        await admin.deleteExchange(`${ns}.mcp.dlx`);
        await admin.close();

        const original = request(names, 9, 'amq.gen-unused');
        const deadLetter = buildDeadLetter({
            exchange: original.exchange,
            routingKey: original.routingKey,
            body: original.body,
            properties: original.properties,
            headers: original.headers,
            redelivered: false,
        }, { names, reason: 'parse-error', principal: p.principal });

        const recovered = eventually<number>(p, 'recovered');
        // Publishing to the missing exchange closes the publish channel with NOT_FOUND.
        await expect(p.publish(deadLetter)).rejects.toBeInstanceOf(ConnectionLostError);
        await recovered;

        await expect(p.publish(deadLetter)).resolves.toBeUndefined();
        const dead = await c.conn.createChannel();
        let got: amqp.GetMessage | false = false;
        await until(async () => (got = await dead.get(`${ns}.mcp.dead`, { noAck: true })) !== false);
        expect((got as unknown as amqp.GetMessage).properties.headers?.[REJECT_REASON_HEADER]).toBe('parse-error');
    });

    it('S1 during recovery: a conflicting topology found on reconnect ends recovery with fatal', async () => {
        const px = await proxy();
        const p = profile({ connect: (url, socketOptions) => amqp.connect(px.url(url), socketOptions) });
        await p.start(new Inbox().handlers);
        const lost = eventually(p, 'lost');
        px.refuse(true);
        px.dropAll();
        await lost;

        // While the instance is away, an operator re-creates its request queue with another shape.
        const c = await client();
        const admin = await c.conn.createChannel();
        await admin.deleteQueue(`${ns}.${SVC}.requests`);
        await admin.assertQueue(`${ns}.${SVC}.requests`, { durable: true });
        await admin.close();

        const fatal = eventually<Error>(p, 'fatal');
        px.refuse(false);
        const [err] = await fatal;
        expect(err).toBeInstanceOf(TopologyMismatchError);
        expect(p.state).toBe('failed');
    });

    it('backpressure: when the connection stops draining, publishes wait for drain and time out (§7.3 item 4)', async () => {
        const px = await proxy();
        const p = profile({
            drainTimeoutMs: 300,
            connect: (url, socketOptions) => amqp.connect(px.url(url), socketOptions),
        });
        await p.start(new Inbox().handlers);
        px.stall(true);

        // Write until amqplib reports a full buffer; those messages are queued in the socket.
        const big = new Uint8Array(1024 * 1024);
        const message = (n: number) => buildServerMessage(big, { principal: p.principal, requestMessageId: `m-${n}`, replyTo: 'q' });
        const written: Promise<void>[] = [];
        for (let n = 0; n < 256 && !p.waitingForDrain; n++) written.push(p.publish(message(n)));
        expect(p.waitingForDrain).toBe(true);
        for (const w of written) w.catch(() => undefined);

        const started = Date.now();
        const waiting = p.publish(message(999));
        await expect(waiting).rejects.toBeInstanceOf(DrainTimeoutError);
        expect(Date.now() - started).toBeGreaterThanOrEqual(250);
    });
});
