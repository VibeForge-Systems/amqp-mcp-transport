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
 * GET a management API path on the default vhost, as the test user. Returns undefined for 404,
 * so a test can assert that an object is gone.
 */
export async function management<T = unknown>(path: string, env: NodeJS.ProcessEnv = process.env): Promise<T | undefined> {
    const u = new URL(brokerUrl(env));
    const auth = Buffer.from(`${decodeURIComponent(u.username)}:${decodeURIComponent(u.password)}`).toString('base64');
    const res = await fetch(`${managementUrl(env)}/api${path}`, { headers: { authorization: `Basic ${auth}` } });
    if (res.status === 404) return undefined;
    if (!res.ok) throw new Error(`management API ${path}: HTTP ${res.status}`);
    return (await res.json()) as T;
}

/**
 * A namespace unique to one test, valid as BINDING §2 `{ns}` (`^[a-z0-9][a-z0-9_-]{0,62}$`), so
 * tests sharing a broker never see each other's objects.
 */
export function testNamespace(prefix = 't'): string {
    return `${prefix}-${randomBytes(5).toString('hex')}`;
}
