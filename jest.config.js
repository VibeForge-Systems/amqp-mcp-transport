/** @type {import('jest').Config} */
export default {
  preset: 'ts-jest/presets/default-esm',
  extensionsToTreatAsEsm: ['.ts'],
  transform: {
    '^.+\\.ts$': ['ts-jest', {
      useESM: true
    }]
  },
  testEnvironment: 'node',
  setupFilesAfterEnv: ['<rootDir>/jest.setup.js'],
  moduleNameMapper: {
    '^(\\.{1,2}/.*)\\.js$': '$1'
  },
  collectCoverageFrom: [
    'src/**/*.ts',
    '!src/**/*.d.ts',
    '!src/**/__tests__/**',
    '!src/**/types.ts'
  ],
  coverageDirectory: 'coverage',
  coverageReporters: ['text', 'lcov', 'html'],
  testMatch: [
    '**/__tests__/**/*.test.ts'
  ],
  // Tests that need a live RabbitMQ 4.x are named *.int.test.ts and run with
  // `npm run test:integration` (jest.integration.config.js); the two-instance
  // conformance pins are *.pool.test.ts (jest.pool.config.js). Neither runs here.
  testPathIgnorePatterns: ['/node_modules/', '\\.int\\.test\\.ts$', '\\.pool\\.test\\.ts$']
};
