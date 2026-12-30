/**
 * This version against the published 1.5.0, in both directions, on a real broker: the handshake,
 * a call, a cancellation that aborts the handler, and a server notification.
 */

import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { ToolListChangedNotificationSchema } from '@modelcontextprotocol/sdk/types.js';
import { AMQPClientTransport } from '../amqp-client-transport';
import { AMQPServerTransport } from '../amqp-server-transport';
import { brokerUrl, testNamespace } from './support/broker';
import { until } from './support/until';

function startPeer(role: 'server' | 'client', exchangeName: string) {
    const steps: Array<{ step: string; detail?: unknown }> = [];
    let stderr = '';
    const child: ChildProcess = spawn(process.execPath, [path.join(__dirname, 'support/peer-1.5.0.mjs'), role, exchangeName], {
        env: { ...process.env, AMQP_URL: brokerUrl() },
        stdio: ['ignore', 'pipe', 'pipe'],
    });
    let buffered = '';
    child.stdout!.on('data', (chunk: Buffer) => {
        const lines = (buffered + chunk.toString()).split('\n');
        buffered = lines.pop()!;
        for (const line of lines) steps.push(JSON.parse(line));
    });
    child.stderr!.on('data', (chunk: Buffer) => { stderr += chunk.toString(); });
    const reached = async (step: string) => {
        await until(`1.5.0 ${role} reaches '${step}'`, () => steps.some((s) => s.step === step) || child.exitCode !== null)
            .catch((error: Error) => { throw new Error(`${error.message}; saw ${JSON.stringify(steps)} ${stderr}`); });
        if (!steps.some((s) => s.step === step)) throw new Error(`peer exited before '${step}': ${JSON.stringify(steps)} ${stderr}`);
    };
    return { steps, reached, kill: () => child.kill() };
}

it('a 1.5.0 client works against this server', async () => {
    const exchangeName = testNamespace('interop');
    const server = new McpServer({ name: 'this-version', version: '0' });
    const errors: Error[] = [];
    server.server.onerror = (error) => { errors.push(error); };
    let aborted = false;
    server.tool('echo', async () => ({ content: [{ type: 'text', text: 'from this version' }] }));
    server.tool('slow', (extra) => new Promise((resolve) => {
        extra.signal.addEventListener('abort', () => { aborted = true; resolve({ content: [] }); });
    }));
    server.tool('announce', async () => { server.sendToolListChanged(); return { content: [] }; });
    await server.connect(new AMQPServerTransport({ amqpUrl: brokerUrl(), exchangeName, queuePrefix: exchangeName }));

    const peer = startPeer('client', exchangeName);
    try {
        await peer.reached('done');
        expect(peer.steps).toEqual([
            { step: 'server', detail: 'this-version' },
            { step: 'echo', detail: 'from this version' },
            { step: 'slow-cancelled' },
            { step: 'list-changed' },
            { step: 'done' },
        ]);
        expect(aborted).toBe(true);
        expect(errors).toEqual([]);
    } finally {
        peer.kill();
        await server.close();
    }
});

it('this client works against a 1.5.0 server', async () => {
    const exchangeName = testNamespace('interop');
    const peer = startPeer('server', exchangeName);
    const client = new Client({ name: 'this-version', version: '0' });
    try {
        await peer.reached('ready');
        const errors: Error[] = [];
        client.onerror = (error) => { errors.push(error); };
        let listChanged = 0;
        client.setNotificationHandler(ToolListChangedNotificationSchema, () => { listChanged += 1; });
        await client.connect(new AMQPClientTransport({ amqpUrl: brokerUrl(), exchangeName, serverQueuePrefix: exchangeName }));
        expect(client.getServerVersion()?.name).toBe('peer-1.5.0');
        expect((await client.callTool({ name: 'echo' })).content).toEqual([{ type: 'text', text: 'from 1.5.0' }]);

        const abort = new AbortController();
        const slow = client.callTool({ name: 'slow' }, undefined, { signal: abort.signal });
        slow.catch(() => undefined);
        await peer.reached('slow-started');
        abort.abort('changed my mind');
        await expect(slow).rejects.toThrow();
        await peer.reached('slow-aborted');

        await client.callTool({ name: 'announce' });
        await until('list_changed', () => listChanged === 1);
        expect(errors).toEqual([]);
    } finally {
        await client.close();
        peer.kill();
    }
});
