/** Wait until `condition` holds, or fail with `what` after `ms`. */
export async function until(what: string, condition: () => boolean, ms = 10_000): Promise<void> {
    const deadline = Date.now() + ms;
    while (!condition()) {
        if (Date.now() > deadline) throw new Error(`timed out waiting: ${what}`);
        await new Promise((resolve) => setTimeout(resolve, 10));
    }
}
