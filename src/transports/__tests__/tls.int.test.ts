/**
 * TLS to the broker with a private CA and a client certificate. A TLS terminator in this process
 * stands in front of the test broker; openssl makes every certificate at run time.
 */

import { execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import tls from 'node:tls';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { AMQPClientTransport } from '../amqp-client-transport';
import { AmqpServerRuntime } from '../amqp-server-runtime';
import type { AmqpSocketOptions } from '../types';
import { brokerAddress, brokerUrl, testNamespace } from './support/broker';

let dir: string;
let proxy: tls.Server;
let url: string;
const sockets = new Set<net.Socket>();
const cleanups: Array<() => Promise<unknown>> = [];

const file = (name: string) => path.join(dir, name);
const read = (name: string) => readFileSync(file(name));
const openssl = (...args: string[]) => execFileSync('openssl', args, { cwd: dir, stdio: 'pipe' });

function issue(name: string, subject: string, extensions: string): void {
    openssl('req', '-newkey', 'rsa:2048', '-nodes', '-keyout', `${name}.key`, '-out', `${name}.csr`, '-subj', subject);
    writeFileSync(file(`${name}.ext`), extensions);
    openssl('x509', '-req', '-in', `${name}.csr`, '-CA', 'ca.crt', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '1',
        '-extfile', `${name}.ext`, '-out', `${name}.crt`);
}

beforeAll(async () => {
    dir = mkdtempSync(path.join(os.tmpdir(), 'amqp-tls-'));
    openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', 'ca.key', '-out', 'ca.crt', '-days', '1', '-subj', '/CN=test ca');
    issue('broker', '/CN=broker.test', 'subjectAltName=DNS:broker.test\n');
    issue('client', '/CN=client', 'extendedKeyUsage=clientAuth\n');

    proxy = tls.createServer({ ca: read('ca.crt'), cert: read('broker.crt'), key: read('broker.key'), requestCert: true, rejectUnauthorized: true });
    proxy.on('tlsClientError', () => undefined);
    proxy.on('secureConnection', (client) => {
        const upstream = net.connect(brokerAddress());
        for (const [one, other] of [[client, upstream], [upstream, client]]) {
            sockets.add(one!);
            one!.on('error', () => other!.destroy()).on('close', () => { sockets.delete(one!); other!.destroy(); });
            one!.pipe(other!);
        }
    });
    await new Promise<void>((resolve) => proxy.listen(0, '127.0.0.1', resolve));
    const u = new URL(brokerUrl());
    u.protocol = 'amqps:';
    u.hostname = '127.0.0.1';
    u.port = String((proxy.address() as net.AddressInfo).port);
    url = u.toString();
});

afterEach(async () => {
    while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

afterAll(async () => {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => proxy.close(resolve));
    rmSync(dir, { recursive: true, force: true });
});

const complete = (): AmqpSocketOptions => ({ ca: read('ca.crt'), cert: read('client.crt'), key: read('client.key'), servername: 'broker.test' });

async function startRuntime(exchange: string, socketOptions?: AmqpSocketOptions) {
    const runtime = new AmqpServerRuntime();
    cleanups.push(() => runtime.stop());
    const create = async () => {
        const server = new McpServer({ name: 'tls', version: '1.0.0' });
        server.tool('echo', async () => ({ content: [{ type: 'text', text: 'over tls' }] }));
        return server;
    };
    return runtime.start({ create }, { enabled: true, url, exchange, queuePrefix: exchange, autoRecoveryEnabled: false, socketOptions });
}

it('server and client connect with a private CA and a client certificate, and a call works', async () => {
    const exchangeName = testNamespace('tls');
    expect((await startRuntime(exchangeName, complete())).error).toBeUndefined();
    const client = new Client({ name: 'tls', version: '1.0.0' });
    cleanups.push(() => client.close());
    await client.connect(new AMQPClientTransport({ amqpUrl: url, exchangeName, serverQueuePrefix: exchangeName, socketOptions: complete() }));
    expect((await client.callTool({ name: 'echo' })).content).toEqual([{ type: 'text', text: 'over tls' }]);
});

it.each<[string, () => AmqpSocketOptions | undefined, RegExp]>([
    ['no socketOptions', () => undefined, /certificate/i],
    ['a CA that did not sign the broker', () => ({ ...complete(), ca: read('client.crt') }), /certificate/i],
    ['another server name', () => ({ ...complete(), servername: 'other.test' }), /altnames/i],
    ['no client certificate', () => ({ ca: read('ca.crt'), servername: 'broker.test' }), /certificate required/],
])('the connection fails with %s', async (_label, socketOptions, message) => {
    const result = await startRuntime(testNamespace('tls'), socketOptions());
    expect(result.error).toMatch(message);
});
