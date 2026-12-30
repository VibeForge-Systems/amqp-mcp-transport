/**
 * A TCP proxy between a test's AMQP client and the broker, so a test can break the network the
 * way production does: drop every connection at once, refuse new ones for a while, or stop
 * forwarding (a stalled peer). Nothing here talks AMQP; it moves bytes.
 */

import net from 'node:net';

export class TcpProxy {
    private readonly pairs = new Set<{ client: net.Socket; upstream: net.Socket }>();
    private refusing = false;
    private stalled = false;

    private constructor(
        private readonly server: net.Server,
        private readonly target: { host: string; port: number },
    ) {}

    static async start(target: { host: string; port: number }): Promise<TcpProxy> {
        const server = net.createServer();
        const proxy = new TcpProxy(server, target);
        server.on('connection', (client) => proxy.accept(client));
        await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
        return proxy;
    }

    get port(): number {
        return (this.server.address() as net.AddressInfo).port;
    }

    /** `url` with its host and port replaced by the proxy's. */
    url(url: string): string {
        const u = new URL(url);
        u.hostname = '127.0.0.1';
        u.port = String(this.port);
        return u.toString();
    }

    get connections(): number {
        return this.pairs.size;
    }

    /** Destroy every proxied connection, both sides, like a network failure. */
    dropAll(): void {
        for (const { client, upstream } of this.pairs) {
            client.destroy();
            upstream.destroy();
        }
        this.pairs.clear();
    }

    /** While on, new connections are closed as soon as they arrive. */
    refuse(on: boolean): void {
        this.refusing = on;
    }

    /** While on, nothing the client sends reaches the broker (the client's writes back up). */
    stall(on: boolean): void {
        this.stalled = on;
        for (const { client } of this.pairs) {
            if (on) client.pause();
            else client.resume();
        }
    }

    async close(): Promise<void> {
        this.dropAll();
        await new Promise<void>((resolve) => this.server.close(() => resolve()));
    }

    private accept(client: net.Socket): void {
        if (this.refusing) {
            client.destroy();
            return;
        }
        const upstream = net.connect(this.target.port, this.target.host);
        const pair = { client, upstream };
        this.pairs.add(pair);
        const end = () => {
            client.destroy();
            upstream.destroy();
            this.pairs.delete(pair);
        };
        client.on('error', end).on('close', end);
        upstream.on('error', end).on('close', end);
        client.pipe(upstream);
        upstream.pipe(client);
        if (this.stalled) client.pause();
    }
}
