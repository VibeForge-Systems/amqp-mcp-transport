/**
 * The live broker the integration tests use (*.int.test.ts).
 *
 * AMQP_TEST_URL wins when set. Otherwise the URL is built from AMQP_TEST_HOST, AMQP_TEST_PORT,
 * AMQP_TEST_USER and AMQP_TEST_PASS, whose defaults match what `.vibeforge/rabbitmq.sh up` starts:
 * a throwaway local container, not a deployment.
 */

import { randomBytes } from 'node:crypto';

export function brokerUrl(env: NodeJS.ProcessEnv = process.env): string {
    if (env.AMQP_TEST_URL) return env.AMQP_TEST_URL;
    const host = env.AMQP_TEST_HOST || '127.0.0.1';
    const port = env.AMQP_TEST_PORT || '5672';
    const user = encodeURIComponent(env.AMQP_TEST_USER || 'mcp');
    const pass = encodeURIComponent(env.AMQP_TEST_PASS || 'discovery');
    return `amqp://${user}:${pass}@${host}:${port}`;
}

/** The broker user the tests connect as: the principal RabbitMQ validates `user_id` against. */
export function brokerUser(env: NodeJS.ProcessEnv = process.env): string {
    if (env.AMQP_TEST_URL) return decodeURIComponent(new URL(env.AMQP_TEST_URL).username);
    return env.AMQP_TEST_USER || 'mcp';
}

/** Host and port of the broker's AMQP listener, for a proxy to forward to. */
export function brokerAddress(env: NodeJS.ProcessEnv = process.env): { host: string; port: number } {
    const u = new URL(brokerUrl(env));
    return { host: u.hostname, port: Number(u.port || 5672) };
}

/**
 * The RabbitMQ management HTTP API of the same broker: AMQP_TEST_MGMT_URL, or the broker's host on
 * AMQP_TEST_MGMT_PORT (default 15672). `.vibeforge/rabbitmq.sh up` publishes that port.
 */
export function managementUrl(env: NodeJS.ProcessEnv = process.env): string {
    if (env.AMQP_TEST_MGMT_URL) return env.AMQP_TEST_MGMT_URL.replace(/\/$/, '');
    return `http://${brokerAddress(env).host}:${env.AMQP_TEST_MGMT_PORT || '15672'}`;
}

/**
 * Call a management API path on the default vhost, as the test user. GET unless `method` says
 * otherwise. Returns undefined for 404, so a test can assert that an object is gone, and for an
 * empty response.
 */
export async function management<T = unknown>(path: string, method = 'GET', body?: unknown): Promise<T | undefined> {
    const u = new URL(brokerUrl());
    const auth = Buffer.from(`${decodeURIComponent(u.username)}:${decodeURIComponent(u.password)}`).toString('base64');
    const res = await fetch(`${managementUrl()}/api${path}`, {
        method,
        headers: { authorization: `Basic ${auth}`, 'content-type': 'application/json' },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    if (res.status === 404) return undefined;
    if (!res.ok) throw new Error(`management API ${method} ${path}: HTTP ${res.status} ${await res.text()}`);
    const text = await res.text();
    return text ? (JSON.parse(text) as T) : undefined;
}

/**
 * A broker account that exists for one test, with the given permissions on the default vhost.
 * `topic` also limits the routing keys it may use on an exchange, which must exist.
 */
export async function createAccount(
    permissions: { configure: string; write: string; read: string },
    topic?: { exchange: string; write: string; read: string },
): Promise<{ url: string; remove: () => Promise<unknown> }> {
    const name = testNamespace('account');
    const password = randomBytes(12).toString('hex');
    await management(`/users/${name}`, 'PUT', { password, tags: '' });
    await management(`/permissions/%2F/${name}`, 'PUT', permissions);
    if (topic) await management(`/topic-permissions/%2F/${name}`, 'PUT', topic);
    const u = new URL(brokerUrl());
    u.username = name;
    u.password = password;
    return { url: u.toString(), remove: () => management(`/users/${name}`, 'DELETE') };
}

/**
 * A namespace unique to one test, valid as BINDING §2 `{ns}` (`^[a-z0-9][a-z0-9_-]{0,62}$`), so
 * tests sharing a broker never see each other's objects.
 */
export function testNamespace(prefix = 't'): string {
    return `${prefix}-${randomBytes(5).toString('hex')}`;
}
