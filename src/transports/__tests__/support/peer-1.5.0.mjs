/**
 * One end of a conversation, run on the published 1.5.0 of this package in its own process, for
 * interop.int.test.ts.  It reports each step as one JSON line on stdout.
 *
 *   node peer-1.5.0.mjs server|client <exchangeName>     (AMQP_URL in the environment)
 */

import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import { ToolListChangedNotificationSchema } from '@modelcontextprotocol/sdk/types.js';
import { AMQPClientTransport, AMQPServerTransport } from 'amqp-mcp-transport-1.5.0';

const [role, exchangeName] = process.argv.slice(2);
const amqpUrl = process.env.AMQP_URL;
const report = (step, detail) => process.stdout.write(`${JSON.stringify({ step, detail })}\n`);

if (role === 'server') {
    const server = new McpServer({ name: 'peer-1.5.0', version: '1.5.0' });
    server.tool('echo', async () => ({ content: [{ type: 'text', text: 'from 1.5.0' }] }));
    server.tool('slow', (extra) => new Promise((resolve) => {
        report('slow-started');
        extra.signal.addEventListener('abort', () => { report('slow-aborted'); resolve({ content: [] }); });
    }));
    server.tool('announce', async () => {
        server.sendToolListChanged();
        return { content: [] };
    });
    await server.connect(new AMQPServerTransport({ amqpUrl, exchangeName, queuePrefix: exchangeName }));
    report('ready');
} else {
    const client = new Client({ name: 'peer-1.5.0', version: '1.5.0' });
    client.onerror = (error) => report('error', error.message);
    const listChanged = new Promise((resolve) => {
        client.setNotificationHandler(ToolListChangedNotificationSchema, () => resolve());
    });
    await client.connect(new AMQPClientTransport({ amqpUrl, exchangeName, serverQueuePrefix: exchangeName }));
    report('server', client.getServerVersion().name);
    report('echo', (await client.callTool({ name: 'echo' })).content[0].text);
    const abort = new AbortController();
    const slow = client.callTool({ name: 'slow' }, undefined, { signal: abort.signal });
    slow.catch(() => undefined);
    // `slow` holds the server's attention; a second request shows it was received before the abort.
    await client.callTool({ name: 'echo' });
    abort.abort('changed my mind');
    await slow.catch(() => report('slow-cancelled'));
    await client.callTool({ name: 'announce' });
    await listChanged;
    report('list-changed');
    await client.close();
    report('done');
    process.exit(0);
}
