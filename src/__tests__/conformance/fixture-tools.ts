/**
 * The conformance fixture's MCP server: the FIXTURE_TOOLS of harness.ts, as an SDK 2.x server
 * factory. fixture-server.ts serves it over AMQP in a child process; in-process tests use it too.
 *
 * Schemas are built once at module scope and the factory only registers (the spike's R1
 * "hoisted" pattern).
 */

import { randomBytes } from 'node:crypto';
import {
    createRequestStateCodec,
    inputRequired,
    McpServer,
    type McpServerFactory,
    type ServerContext,
} from '@modelcontextprotocol/server';
import { z } from 'zod';
import { FIXTURE_TOOLS } from './harness.js';

const anyArgs = z.looseObject({});
const waitArgs = z.object({ ms: z.number().int().min(0).max(120_000) });
const askArgs = z.object({ question: z.string() });
const answerSchema = { type: 'object' as const, properties: { answer: { type: 'string' as const } }, required: ['answer'] };

/** Resolves after `ms`, or rejects as soon as the request is aborted (cancel, deadline, return). */
function wait(ms: number, signal: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
        if (signal.aborted) return reject(signal.reason);
        const timer = setTimeout(() => {
            signal.removeEventListener('abort', onAbort);
            resolve();
        }, ms);
        const onAbort = () => {
            clearTimeout(timer);
            reject(signal.reason);
        };
        signal.addEventListener('abort', onAbort, { once: true });
    });
}

export interface FixtureOptions {
    /** The requestState HMAC key, hex. A fresh random key per factory when absent. */
    requestStateKey?: string;
    /** Called once per execution of `touch`, the fixture's side effect. */
    onTouch?: (ctx: ServerContext) => void;
    /** Called when a tool's handler sees its request aborted. */
    onAborted?: (tool: string, reason: unknown) => void;
}

export function fixtureFactory(options: FixtureOptions = {}): McpServerFactory {
    const key = options.requestStateKey !== undefined ? Buffer.from(options.requestStateKey, 'hex') : randomBytes(32);
    const codec = createRequestStateCodec<{ question: string }>({ key });

    const slow = (tool: string) => async ({ ms }: { ms: number }, ctx: ServerContext) => {
        try {
            await wait(ms, ctx.mcpReq.signal);
        } catch (reason) {
            options.onAborted?.(tool, reason);
            throw reason;
        }
        return { content: [{ type: 'text' as const, text: `${tool} waited ${ms} ms` }] };
    };

    return () => {
        const server = new McpServer(
            { name: 'conformance-fixture', version: '0.0.0' },
            {
                capabilities: { tools: { listChanged: true }, logging: {} },
                requestState: { verify: (state, ctx) => codec.verify(state, ctx) },
            },
        );
        server.registerTool(FIXTURE_TOOLS.echo, {
            description: 'Answers with its arguments',
            inputSchema: anyArgs,
            annotations: { readOnlyHint: true },
        }, async (args) => ({ content: [{ type: 'text', text: JSON.stringify(args) }] }));
        server.registerTool(FIXTURE_TOOLS.touch, {
            description: 'A side effect: not idempotent',
            inputSchema: anyArgs,
        }, async (_args, ctx) => {
            options.onTouch?.(ctx);
            return { content: [{ type: 'text', text: 'touched' }] };
        });
        server.registerTool(FIXTURE_TOOLS.slow, {
            description: 'Waits, then answers; not idempotent',
            inputSchema: waitArgs,
        }, slow(FIXTURE_TOOLS.slow));
        server.registerTool(FIXTURE_TOOLS.slowReadOnly, {
            description: 'Waits, then answers; read-only',
            inputSchema: waitArgs,
            annotations: { readOnlyHint: true },
        }, slow(FIXTURE_TOOLS.slowReadOnly));
        server.registerTool(FIXTURE_TOOLS.progress, {
            description: 'Reports progress and logs, then answers',
            inputSchema: anyArgs,
            annotations: { readOnlyHint: true },
        }, async (_args, ctx) => {
            const progressToken = ctx.mcpReq._meta?.progressToken;
            for (let step = 1; step <= 3; step++) {
                if (progressToken !== undefined) {
                    await ctx.mcpReq.notify({ method: 'notifications/progress', params: { progressToken, progress: step, total: 3 } });
                }
                await ctx.mcpReq.log('info', `step ${step}`);
            }
            return { content: [{ type: 'text', text: 'progress done' }] };
        });
        server.registerTool(FIXTURE_TOOLS.ask, {
            description: 'Asks the client a question (MRTR), then answers with the reply',
            inputSchema: askArgs,
            annotations: { readOnlyHint: true },
        }, async ({ question }, ctx) => {
            const state = ctx.mcpReq.requestState<{ question: string }>();
            if (state === undefined) {
                return inputRequired({
                    inputRequests: { answer: inputRequired.elicit({ message: question, requestedSchema: answerSchema }) },
                    requestState: await codec.mint({ question }, ctx),
                });
            }
            const reply = ctx.mcpReq.inputResponses?.['answer'] as { content?: { answer?: unknown } } | undefined;
            return { content: [{ type: 'text', text: `${state.question} ${String(reply?.content?.answer)}` }] };
        });
        return server;
    };
}
