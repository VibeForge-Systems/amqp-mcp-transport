/**
 * The merge bar's broker is RabbitMQ 4.x and supports what the 0-9.1 profile declares.
 *
 * This is the integration suite's floor: if it fails, no other *.int.test.ts result means
 * anything.
 */

import amqp, { type ChannelModel } from 'amqplib';
import { brokerUrl, testNamespace } from './support/broker.js';

describe('integration broker', () => {
    let conn: ChannelModel;

    beforeAll(async () => {
        conn = await amqp.connect(brokerUrl());
    });

    afterAll(async () => {
        await conn?.close();
    });

    it('is RabbitMQ 4.x', () => {
        const props = conn.connection.serverProperties;
        expect(props.product).toBe('RabbitMQ');
        expect(String(props.version)).toMatch(/^4\./);
    });

    it('declares a quorum queue with the BINDING §4.1 request-queue arguments', async () => {
        const ch = await conn.createChannel();
        const q = `${testNamespace()}.svc.requests`;
        const args = {
            'x-queue-type': 'quorum',
            'x-delivery-limit': 3,
            'x-max-length': 1000,
            'x-overflow': 'reject-publish',
        };
        try {
            await ch.assertQueue(q, { durable: true, arguments: args });
            // Re-declaring with the same arguments is accepted, which is what lets every pool
            // member declare the queue.
            const again = await ch.assertQueue(q, { durable: true, arguments: args });
            expect(again.queue).toBe(q);
        } finally {
            await ch.deleteQueue(q);
            await ch.close();
        }
    });
});
