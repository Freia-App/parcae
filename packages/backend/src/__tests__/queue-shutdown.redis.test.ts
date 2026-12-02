/**
 * A job that is running when the server shuts down still lands the
 * follow-up it enqueues, into a queue nobody has started closing. Real
 * BullMQ against a real Redis. The queues share one connection, which a
 * closing queue leaves open, so the add itself lands in either close
 * order; the queue's own closing state is what the order changes.
 *
 * Runs only when PARCAE_TEST_REDIS_URL is set. Every queue name is unique
 * to the run, so a shared Redis is safe, and the run removes its queues.
 */

import { describe, expect, it } from "vitest";
import { QueueService } from "../services/queue";

const url = process.env.PARCAE_TEST_REDIS_URL;

describe.skipIf(!url)("QueueService.close() while a job runs", () => {
  it("keeps the follow-up a job enqueues after the shutdown began", async () => {
    const name = `parcae-shutdown-test-${process.pid}-${Date.now()}`;
    const service = new QueueService({ url, name });
    const inspector = new QueueService({ url, name });
    await Promise.all([service.building, inspector.building]);
    const deliverName = service.queueNameFor("deliver");
    const followName = service.queueNameFor("follow-up");
    const follow = service.get(followName)!;

    let release!: () => void;
    const held = new Promise<void>((resolve) => (release = resolve));
    try {
      let markStarted!: () => void;
      const started = new Promise<void>((resolve) => (markStarted = resolve));
      let followError: unknown = null;
      let followClosing: unknown;

      service.createWorker(deliverName, async () => {
        markStarted();
        await held;
        followClosing = follow.closing;
        try {
          await follow.add("follow-up", { from: "deliver" });
        } catch (error) {
          followError = error;
          throw error;
        }
      });

      await service.get(deliverName)!.add("deliver", {});
      await started;

      const closing = service.close();
      // Let close() reach its awaits before the job finishes.
      await new Promise((resolve) => setTimeout(resolve, 50));
      release();
      await closing;

      expect(followClosing).toBeUndefined();
      expect(followError).toBeNull();
      expect(await inspector.get(followName)!.getWaitingCount()).toBe(1);
    } finally {
      release();
      await service.close();
      for (const queueName of [deliverName, followName]) {
        await inspector.get(queueName)!.obliterate({ force: true });
      }
      await inspector.close();
    }
  }, 20_000);
});
