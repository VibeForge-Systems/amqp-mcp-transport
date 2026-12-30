/**
 * The broker URL and its password stay out of every error, status field and log line, and opening
 * a connection gives up after connectTimeout. The sockets here are real, through amqplib; no
 * broker is needed.
 */

import net from 'node:net';
import { inspect } from 'node:util';
import { AMQPClientTransport } from '../amqp-client-transport';
import { AmqpServerRuntime } from '../amqp-server-runtime';
import { AMQPServerTransport } from '../amqp-server-transport';
import { redactAmqpUrl, validateAmqpConfig } from '../amqp-utils';

const names = { exchangeName: 'ex', queuePrefix: 'q', serverQueuePrefix: 'q' };

// Userinfo in every form an operator might write it. None of the parts may appear anywhere.
const urls: Array<[string, string]> = [
    ['an unencoded / in the password', 'amqp://zoe:sesame/xyzzy@127.0.0.1:1'],
    ['digits, then an unencoded / in the password', 'amqp://zoe:9/xyzzy@127.0.0.1:1'],
    ['an unencoded # in the password', 'amqp://zoe:sesame#xyzzy@127.0.0.1:1'],
    ['an unencoded ? in the password', 'amqp://zoe:sesame?xyzzy@127.0.0.1:1'],
    ['a space in the password', 'amqp://zoe:sesame/ xyzzy@127.0.0.1:1'],
    ['no scheme', 'zoe:sesame-xyzzy@127.0.0.1:1'],
    ['another scheme', 'http://zoe:sesame-xyzzy@127.0.0.1:1'],
    ['a valid URL', 'amqp://zoe:sesame-xyzzy@127.0.0.1:1'],
];
const leak = /zoe|sesame|xyzzy/;

describe('the broker URL stays out of errors, status and logs', () => {
    let lines: string[];
    const log = (message: string, context?: unknown) => { lines.push(inspect([message, context], { depth: 10 })); };
    const logger = { debug: log, info: log, warn: log, error: log };
    beforeEach(() => { lines = []; });

    it.each(urls)('runtime, with %s', async (_label, url) => {
        const runtime = new AmqpServerRuntime({ logger });
        const result = await runtime.start(
            { create: async () => ({ connect: async (transport) => { await transport.start(); } }) },
            { enabled: true, url, exchange: 'ex', queuePrefix: 'q', connectTimeout: 2_000 },
        );
        expect(result.started).toBe(false);
        expect(result.error).toBeTruthy();
        expect(runtime.getStatus().recovery?.lastError).toBe(result.error);
        expect(JSON.stringify([result, runtime.getStatus()]) + lines.join('\n')).not.toMatch(leak);
        await runtime.stop();
    });

    it.each(urls)('client, with %s', async (_label, amqpUrl) => {
        const client = new AMQPClientTransport({ ...names, amqpUrl, logger, connectTimeout: 2_000 });
        const errors: unknown[] = [];
        client.onerror = (error) => { errors.push(error); };
        await client.start().then(() => { throw new Error('connected'); }, (error) => { errors.push(error); });
        expect(errors).toHaveLength(2);
        // inspect prints the stack, `cause` and own properties, as a logger would.
        expect(inspect(errors, { depth: 10 }) + lines.join('\n')).not.toMatch(leak);
    });

    it('an error from the driver that quotes the URL is rewritten, and keeps its code', async () => {
        const amqpUrl = 'amqp://zoe:sesame-xyzzy@broker:5672/vh';
        const server = new AMQPServerTransport({ ...names, amqpUrl, logger });
        server._connectFn = async (url) => { throw Object.assign(new Error(`cannot open ${url}`), { code: 'EFAKE', input: url }); };
        const error = await server.start().catch((e: unknown) => e);
        expect(error).toMatchObject({ message: 'cannot open amqp://***@broker:5672/vh', code: 'EFAKE' });
        expect(inspect(error)).not.toMatch(leak);
        expect(server.getStatus().error).not.toMatch(leak);
    });
});

describe('redactAmqpUrl', () => {
    it.each([
        ['amqp://user:secret@host:5672/vh', 'amqp://***@host:5672/vh'],
        ['amqps://user:p%2Fq%40r@host', 'amqps://***@host'],
        ['amqp://user@host', 'amqp://***@host'],
        ['amqp://u:p/x@h', 'amqp://***@h'],
        ['amqp://u:p@x#y?z@h', 'amqp://***@h'],
        ['AMQP://u:p@h', 'AMQP://***@h'],
        ['amqp://localhost:5672', 'amqp://localhost:5672'],
        ['connect ECONNREFUSED 192.0.2.1:5672', 'connect ECONNREFUSED 192.0.2.1:5672'],
        ['mail a@b about amqp://u:p@h1, then\tamqps://u:p@h2', 'mail a@b about amqp://***@h1, then\tamqps://***@h2'],
        ['', ''],
    ])('%p', (text, expected) => { expect(redactAmqpUrl(text)).toBe(expected); });

    it('redacts the configured URL even when it contains white space', () => {
        expect(redactAmqpUrl('bad: amqp://u:p q@h!', 'amqp://u:p q@h')).toBe('bad: amqp://***@h!');
    });

    it('takes linear time', () => {
        const started = Date.now();
        redactAmqpUrl('amqp://'.repeat(100_000));
        expect(Date.now() - started).toBeLessThan(1_000);
    });
});

it('validateAmqpConfig never quotes the URL', () => {
    for (const [, amqpUrl] of urls) {
        expect(validateAmqpConfig({ ...names, amqpUrl }).join()).not.toMatch(/zoe|sesame|xyzzy|:9/);
    }
});

describe('connectTimeout', () => {
    // A peer that accepts the TCP connection and never speaks AMQP.
    let silent: net.Server;
    const sockets = new Set<net.Socket>();
    beforeAll(async () => {
        silent = net.createServer((socket) => { sockets.add(socket.on('error', () => undefined)); });
        await new Promise<void>((resolve) => silent.listen(0, '127.0.0.1', resolve));
    });
    afterAll(async () => {
        for (const socket of sockets) socket.destroy();
        await new Promise((resolve) => silent.close(resolve));
    });

    it.each([
        ['client', AMQPClientTransport],
        ['server', AMQPServerTransport],
    ])('the %s gives up on a peer that never answers', async (_label, Transport) => {
        const { port } = silent.address() as net.AddressInfo;
        const transport = new Transport({ ...names, amqpUrl: `amqp://127.0.0.1:${port}`, connectTimeout: 200 });
        const started = Date.now();
        await expect(transport.start()).rejects.toThrow(/ETIMEDOUT/);
        expect(Date.now() - started).toBeLessThan(3_000);
        await transport.close();
    });

    it.each([
        ['client', AMQPClientTransport],
        ['server', AMQPServerTransport],
    ])('the %s passes socketOptions on, and connectTimeout wins over their timeout', async (_label, Transport) => {
        const socketOptions = { ca: 'ca-pem', cert: 'cert-pem', key: 'key-pem', servername: 'broker', timeout: 5 };
        for (const [connectTimeout, timeout] of [[undefined, 5], [7, 7]] as const) {
            const transport = new Transport({ ...names, amqpUrl: 'amqps://h', socketOptions, connectTimeout });
            const connect = jest.fn(async () => { throw new Error('no'); });
            transport._connectFn = connect;
            await expect(transport.start()).rejects.toThrow('no');
            expect(connect).toHaveBeenCalledWith('amqps://h', { ...socketOptions, timeout });
        }
    });

    it('defaults to 30 seconds, and the client rejects an unusable value', async () => {
        const client = new AMQPClientTransport({ ...names, amqpUrl: 'amqp://h' });
        const connect = jest.fn(async () => { throw new Error('no'); });
        client._connectFn = connect;
        await expect(client.start()).rejects.toThrow('no');
        expect(connect).toHaveBeenCalledWith('amqp://h', { timeout: 30_000 });
        expect(() => new AMQPClientTransport({ ...names, amqpUrl: 'amqp://h', connectTimeout: NaN })).toThrow(/Connect timeout/);
    });
});
