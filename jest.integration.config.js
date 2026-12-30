import base from './jest.config.js';

/**
 * Integration tests: the *.int.test.ts files, against a live RabbitMQ 4.x.
 *
 * The broker comes from AMQP_TEST_URL, or from AMQP_TEST_HOST, AMQP_TEST_PORT, AMQP_TEST_USER and
 * AMQP_TEST_PASS (src/transports/__tests__/support/broker.ts has the defaults). `.vibeforge/rabbitmq.sh up`
 * starts a matching broker. Files run one at a time: they share one broker, and each file works
 * in its own namespace, but a serial run keeps broker-side timing out of the results.
 *
 * @type {import('jest').Config}
 */
export default {
  ...base,
  testMatch: ['**/__tests__/**/*.int.test.ts'],
  testPathIgnorePatterns: ['/node_modules/'],
  maxWorkers: 1,
  testTimeout: 30000,
};
