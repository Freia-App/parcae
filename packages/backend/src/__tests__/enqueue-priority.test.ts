import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { _clearServices, _setServices, enqueue } from "../services/context";

// A priority goes to BullMQ with the job as it is added: set afterwards, a
// free worker could take the job first, since BullMQ serves a job with no
// priority ahead of every prioritised one.
describe("enqueue with a priority", () => {
  const added: Array<{ name: string; opts: Record<string, unknown> }> = [];
  beforeEach(() => {
    added.length = 0;
    const queue = {
      name: "jobs",
      add: async (name: string, _data: unknown, opts: Record<string, unknown>) => {
        added.push({ name, opts });
        return { id: String(added.length) };
      },
    };
    _setServices(
      { queueNameFor: (n: string) => n, get: () => queue } as never,
      {} as never,
    );
  });
  afterEach(() => _clearServices());

  it("adds the job with its priority, and with none when none is given", async () => {
    await enqueue("reads:one", { id: "a" }, { priority: 3 });
    await enqueue("reads:one", { id: "b" });

    expect(added.map((each) => each.opts.priority)).toEqual([3, undefined]);
    expect("priority" in added[1]!.opts).toBe(false);
  });
});
