/**
 * ConfirmPublisher: BINDING §7.3 items 1, 2 and 4, against a fake confirm channel whose return
 * value and confirms the test controls.
 */

import { EventEmitter } from 'node:events';
import type { Options } from 'amqplib';
import { buildServerMessage, type OutboundEnvelope } from '../../../binding/index.js';
import { ConfirmPublisher, type ConfirmChannelLike } from '../publisher.js';
import { ConnectionLostError, DrainTimeoutError, PublishNackedError } from '../errors.js';

interface Written {
    exchange: string;
    routingKey: string;
    content: Buffer;
    options: Options.Publish;
    callback: (err: unknown) => void;
}

class FakeConfirmChannel extends EventEmitter implements ConfirmChannelLike {
    readonly written: Written[] = [];
    /** What the next publish() returns; true means "keep writing". */
    writable = true;
    closed = false;

    publish(exchange: string, routingKey: string, content: Buffer, options: Options.Publish, callback: (err: unknown) => void): boolean {
        if (this.closed) throw new Error('Channel closed');
        this.written.push({ exchange, routingKey, content, options, callback });
        return this.writable;
    }

    drain(): void {
        this.writable = true;
        this.emit('drain');
    }

    ack(i: number): void {
        this.written[i]!.callback(null);
    }
}

function reply(n: number, requestMessageId = `req-${n}`): OutboundEnvelope {
    return buildServerMessage(`{"jsonrpc":"2.0","id":${n},"result":{}}`, {
        principal: 'svc-user',
        requestMessageId,
        replyTo: 'amq.gen-client',
    });
}

function settled<T>(p: Promise<T>): Promise<'resolved' | Error> {
    return p.then(() => 'resolved' as const, (err: Error) => err);
}

describe('ConfirmPublisher', () => {
    afterEach(() => {
        jest.useRealTimers();
    });

    it('publishes every message mandatory, with the envelope\'s properties, sharing the body\'s memory', async () => {
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 1000);
        const envelope = reply(1, 'm-77');
        const done = publisher.publish(envelope);
        expect(ch.written).toHaveLength(1);
        const w = ch.written[0]!;
        expect(w.options.mandatory).toBe(true);
        expect(w.exchange).toBe('');
        expect(w.routingKey).toBe('amq.gen-client');
        expect(w.options.correlationId).toBe('m-77');
        expect(w.options.userId).toBe('svc-user');
        expect(w.options.contentType).toBe('application/json');
        expect(w.content.buffer).toBe(envelope.body.buffer); // no copy (I1)
        ch.ack(0);
        await expect(done).resolves.toBeUndefined();
    });

    it('settles on the broker\'s confirm: ack resolves, nack rejects with PublishNackedError', async () => {
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 1000);
        const a = publisher.publish(reply(1));
        const b = publisher.publish(reply(2));
        ch.written[1]!.callback(new Error('message nacked'));
        ch.ack(0);
        await expect(a).resolves.toBeUndefined();
        await expect(b).rejects.toBeInstanceOf(PublishNackedError);
    });

    it('a confirm lost with the channel rejects with ConnectionLostError', async () => {
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 1000);
        const a = publisher.publish(reply(1));
        ch.written[0]!.callback(new Error('channel closed'));
        await expect(a).rejects.toBeInstanceOf(ConnectionLostError);
    });

    it('a publish on a closed channel rejects with ConnectionLostError instead of throwing', async () => {
        const ch = new FakeConfirmChannel();
        ch.closed = true;
        const publisher = new ConfirmPublisher(ch, 1000);
        await expect(publisher.publish(reply(1))).rejects.toBeInstanceOf(ConnectionLostError);
    });

    it('after publish() returns false, writes nothing more until drain, then writes in call order (I8)', async () => {
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 10_000);
        ch.writable = false;
        const first = publisher.publish(reply(1));
        expect(ch.written).toHaveLength(1); // the message that hit the limit is written; amqplib buffers it
        const second = publisher.publish(reply(2));
        const third = publisher.publish(reply(3));
        expect(ch.written).toHaveLength(1);
        expect(publisher.waitingForDrain).toBe(true);
        expect(publisher.queued).toBe(2);

        ch.drain();
        expect(ch.written.map((w) => w.options.correlationId)).toEqual(['req-1', 'req-2', 'req-3']);
        expect(publisher.waitingForDrain).toBe(false);
        ch.ack(0); ch.ack(1); ch.ack(2);
        await expect(Promise.all([first, second, third])).resolves.toEqual([undefined, undefined, undefined]);
    });

    it('a message that waits longer than drainTimeoutMs is never written and rejects with DrainTimeoutError', async () => {
        jest.useFakeTimers();
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 500);
        ch.writable = false;
        void publisher.publish(reply(1));
        const stuck = settled(publisher.publish(reply(2)));

        jest.advanceTimersByTime(499);
        expect(publisher.queued).toBe(1);
        jest.advanceTimersByTime(1);
        const outcome = await stuck;
        expect(outcome).toBeInstanceOf(DrainTimeoutError);
        expect((outcome as DrainTimeoutError).timeoutMs).toBe(500);

        // A later message keeps its own deadline, and the timed-out one stays unwritten after drain.
        const later = publisher.publish(reply(3));
        ch.drain();
        expect(ch.written.map((w) => w.options.correlationId)).toEqual(['req-1', 'req-3']);
        ch.ack(1);
        await expect(later).resolves.toBeUndefined();
    });

    it('each waiting message has its own deadline, measured from when it started waiting', async () => {
        jest.useFakeTimers();
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 500);
        ch.writable = false;
        void publisher.publish(reply(1));
        const early = settled(publisher.publish(reply(2)));
        jest.advanceTimersByTime(300);
        const late = settled(publisher.publish(reply(3)));
        jest.advanceTimersByTime(200);
        expect(await early).toBeInstanceOf(DrainTimeoutError);
        ch.drain();
        expect(ch.written.map((w) => w.options.correlationId)).toEqual(['req-1', 'req-3']);
        ch.ack(1);
        expect(await late).toBe('resolved');
    });

    it('fail() rejects every unwritten message and every later publish with the given reason', async () => {
        const ch = new FakeConfirmChannel();
        const publisher = new ConfirmPublisher(ch, 10_000);
        ch.writable = false;
        void publisher.publish(reply(1));
        const waiting = publisher.publish(reply(2));
        const reason = new ConnectionLostError('gone');
        publisher.fail(reason);
        await expect(waiting).rejects.toBe(reason);
        await expect(publisher.publish(reply(3))).rejects.toBe(reason);
        ch.drain();
        expect(ch.written).toHaveLength(1);
    });

    it('rejects a non-positive drain timeout', () => {
        expect(() => new ConfirmPublisher(new FakeConfirmChannel(), 0)).toThrow(/drainTimeoutMs/);
    });
});
