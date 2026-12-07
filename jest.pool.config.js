import base from './jest.config.js';

/**
 * The two-instance conformance pins (*.pool.test.ts): P5, P6, P9, P10 and P1's pool case, each
 * with two server-instance processes on one RabbitMQ 4.x. The merge bar runs this as its own
 * check, `two-instance`. Same broker variables as jest.integration.config.js.
 *
 * @type {import('jest').Config}
 */
export default {
  ...base,
  testMatch: ['**/__tests__/**/*.pool.test.ts'],
  testPathIgnorePatterns: ['/node_modules/'],
  maxWorkers: 1,
  testTimeout: 60000,
};
