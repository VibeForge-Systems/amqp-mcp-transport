/**
 * The serving entry (BINDING §6–§7): serveAmqp, the AMQP bridge, and the serving-engine seam
 * (plan decision D-2) with engine B behind it. Internal until the package entry exports serveAmqp.
 */

export * from './engine.js';
export * from './engine-b.js';
export * from './bridge.js';
export * from './serve-amqp.js';
