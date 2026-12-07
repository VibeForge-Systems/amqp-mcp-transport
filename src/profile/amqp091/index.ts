/**
 * The AMQP 0-9.1 profile (BINDING §4–§10 on RabbitMQ 4.x): connection and channel lifecycle,
 * topology, confirms, returns, backpressure and recovery. Internal to this package: serveAmqp,
 * AmqpClientTransport and AmqpServerEventBus are built on it.
 */

export * from './errors.js';
export * from './envelope.js';
export * from './publisher.js';
export * from './connection.js';
export * from './server-profile.js';
