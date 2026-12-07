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

/**
 * A namespace unique to one test, valid as BINDING §2 `{ns}` (`^[a-z0-9][a-z0-9_-]{0,62}$`), so
 * tests sharing a broker never see each other's objects.
 */
export function testNamespace(prefix = 't'): string {
    return `${prefix}-${randomBytes(5).toString('hex')}`;
}
