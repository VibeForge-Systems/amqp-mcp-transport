/**
 * ManagedConnection: one attempt at start, recovery with backoff after a loss, and a hard stop on
 * a fatal error (BINDING §4.1 rule 1), against fake amqplib connections.
 */

import { EventEmitter } from 'node:events';
import type { ChannelModel } from 'amqplib';
import { ManagedConnection, type Session, type SetupContext } from '../connection.js';
import { TopologyMismatchError } from '../errors.js';

class FakeModel extends EventEmitter {
    closed = false;
    async close(): Promise<void> {
        if (this.closed) return;
        this.closed = true;
        this.emit('close');
    }
    /** The broker or the network drops the connection. */
    drop(): void {
        this.closed = true;
        this.emit('error', new Error('read ECONNRESET'));
        this.emit('close', new Error('read ECONNRESET'));
    }
}

class FakeSession implements Session {
    disposedWith: Error | undefined;
    constructor(readonly ctx: SetupContext) {}
    dispose(reason: Error): void {
        this.disposedWith = reason;
    }
}

function harness(plan: Array<'ok' | 'refuse' | 'mismatch'>) {
    const models: FakeModel[] = [];
    const sessions: FakeSession[] = [];
    let call = 0;
    const conn = new ManagedConnection<FakeSession>({
        url: 'amqp://u:p@broker.example:5672',
        recovery: { initialDelayMs: 1, maxDelayMs: 4, jitter: 0 },
        connect: async () => {
            const step = plan[Math.min(call++, plan.length - 1)];
            if (step === 'refuse') throw new Error('connect ECONNREFUSED');
            const model = new FakeModel();
            models.push(model);
            return model as unknown as ChannelModel;
        },
        setup: async (ctx) => {
            if (plan[Math.min(call - 1, plan.length - 1)] === 'mismatch') {
                throw new TopologyMismatchError('ns.svc.requests', 'PRECONDITION_FAILED');
            }
            const session = new FakeSession(ctx);
            sessions.push(session);
            return session;
        },
        isFatal: (err) => err instanceof TopologyMismatchError,
    });
    return { conn, models, sessions, calls: () => call };
}

function next<T extends unknown[]>(emitter: EventEmitter, event: string): Promise<T> {
    return new Promise((resolve) => emitter.once(event, (...args: unknown[]) => resolve(args as T)));
}

describe('ManagedConnection', () => {
    it('start makes exactly one attempt: a refused connection rejects and nothing retries', async () => {
        const { conn, calls } = harness(['refuse', 'ok']);
        await expect(conn.start()).rejects.toThrow(/ECONNREFUSED/);
        await new Promise((r) => setTimeout(r, 20));
        expect(calls()).toBe(1);
        expect(conn.state).toBe('failed');
    });

    it('start fails on a topology mismatch, closes the half-made connection and does not retry', async () => {
        const { conn, models, calls } = harness(['mismatch', 'ok']);
        await expect(conn.start()).rejects.toBeInstanceOf(TopologyMismatchError);
        await new Promise((r) => setTimeout(r, 20));
        expect(calls()).toBe(1);
        expect(models[0]!.closed).toBe(true);
        expect(conn.state).toBe('failed');
    });

    it('recovers after a loss: lost, then retries with backoff, then recovered as a new generation', async () => {
        const { conn, models, sessions } = harness(['ok', 'refuse', 'refuse', 'ok']);
        await conn.start();
        expect(conn.generation).toBe(1);
        const lost = next<[Error, number]>(conn, 'lost');
        const retries: number[] = [];
        conn.on('retry', (info) => retries.push(info.attempt));
        const recovered = next<[FakeSession, number]>(conn, 'recovered');

        models[0]!.drop();
        const [err, lostGeneration] = await lost;
        expect(err.message).toMatch(/ECONNRESET/);
        expect(lostGeneration).toBe(1);
        expect(sessions[0]!.disposedWith).toBe(err);
        expect(conn.state).toBe('recovering');
        expect(conn.session).toBeUndefined();

        const [session, generation] = await recovered;
        expect(generation).toBe(2);
        expect(session).toBe(sessions[1]);
        expect(retries).toEqual([1, 2]);
        expect(conn.state).toBe('ready');
        expect(conn.session).toBe(sessions[1]);
        await conn.close();
    });

    it('a session that reports itself broken (a channel closed) triggers the same recovery', async () => {
        const { conn, sessions } = harness(['ok', 'ok']);
        await conn.start();
        const recovered = next<[FakeSession, number]>(conn, 'recovered');
        sessions[0]!.ctx.lost(new Error('The publish channel closed'));
        const [, generation] = await recovered;
        expect(generation).toBe(2);
        await conn.close();
    });

    it('a topology mismatch during recovery is fatal: recovery stops and the connection stays down', async () => {
        const { conn, models, calls } = harness(['ok', 'mismatch', 'ok']);
        await conn.start();
        const fatal = next<[Error]>(conn, 'fatal');
        models[0]!.drop();
        const [err] = await fatal;
        expect(err).toBeInstanceOf(TopologyMismatchError);
        await new Promise((r) => setTimeout(r, 20));
        expect(calls()).toBe(2);
        expect(conn.state).toBe('failed');
    });

    it('close() during recovery stops it, and a closed connection never reconnects', async () => {
        const { conn, models, calls } = harness(['ok', 'refuse']);
        await conn.start();
        const lost = next(conn, 'lost');
        models[0]!.drop();
        await lost;
        await conn.close();
        const before = calls();
        await new Promise((r) => setTimeout(r, 30));
        expect(calls()).toBe(before);
        expect(conn.state).toBe('closed');
    });

    it('closing on purpose is not a loss', async () => {
        const { conn } = harness(['ok']);
        await conn.start();
        const events: string[] = [];
        conn.on('lost', () => events.push('lost'));
        await conn.close();
        await new Promise((r) => setTimeout(r, 10));
        expect(events).toEqual([]);
        expect(conn.state).toBe('closed');
    });
});
