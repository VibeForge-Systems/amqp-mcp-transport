/**
 * Opening the broker connection, shared by both transports.  Internal: the
 * package index does not export this module.
 *
 * Every error that leaves here is safe to log and to serve from a status
 * endpoint: none carries the broker URL or its password. The broker's own
 * refusals are passed on as they are, and those can name the user.
 */

import type { AMQPConnection } from "./amqp-server-transport.js";
import type { AmqpSocketOptions } from "./types.js";
import { brokerUrlProblem, mayMisreadCredentials, redactAmqpUrl } from "./broker-url.js";

export type AmqpConnectFn = (url: string, socketOptions?: AmqpSocketOptions) => Promise<AMQPConnection>;

export const DEFAULT_CONNECT_TIMEOUT = 30_000;

/** An `Error` for `error` whose text carries neither the broker URL nor its password.  A refusal by the broker can name the user. */
export function safeError(error: unknown, amqpUrl: string): Error {
    const resolved = error instanceof Error ? error : new Error(String(error));
    const message = redactAmqpUrl(resolved.message, amqpUrl);
    // Node's ERR_INVALID_URL keeps the whole URL in `input`, which a logger may print.
    if (message === resolved.message && !('input' in resolved)) {
        return resolved;
    }
    return withCode(new Error(message), resolved);
}

function withCode(error: Error, source: unknown): Error {
    const code: unknown = (source as { code?: unknown } | null)?.code;
    return typeof code === 'string' || typeof code === 'number' ? Object.assign(error, { code }) : error;
}

export async function openConnection(
    options: { amqpUrl: string; connectTimeout?: number | undefined; socketOptions?: AmqpSocketOptions | undefined },
    connectFn: AmqpConnectFn | undefined,
): Promise<AMQPConnection> {
    const { amqpUrl, connectTimeout, socketOptions } = options;
    const problem = brokerUrlProblem(amqpUrl);
    if (problem) {
        throw new Error(problem);
    }
    const connect = connectFn ?? await loadConnectFn();
    try {
        return await connect(amqpUrl, {
            ...socketOptions,
            timeout: connectTimeout ?? socketOptions?.timeout ?? DEFAULT_CONNECT_TIMEOUT,
        });
    } catch (error) {
        if (mayMisreadCredentials(amqpUrl)) {
            throw withCode(
                new Error(
                    "Could not connect to the AMQP broker. The AMQP URL has an '@' after its host: percent-encode " +
                    'reserved characters in the user name and password.',
                ),
                error,
            );
        }
        throw safeError(error, amqpUrl);
    }
}

async function loadConnectFn(): Promise<AmqpConnectFn> {
    try {
        const amqp = await import('amqplib');
        return async (url, socketOptions) => (await amqp.connect(url, socketOptions as Parameters<typeof amqp.connect>[1])) as unknown as AMQPConnection;
    } catch {
        throw new Error('amqplib package not found. Please install with: npm install amqplib');
    }
}
