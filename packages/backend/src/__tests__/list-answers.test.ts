import { describe, expect, it, vi } from "vitest";
import { resyncQueries } from "../app";
import type { Change } from "../services/change-bus";
import { runQuerySubscription } from "../services/query-subscription";
import { QuerySubscriptionManager } from "../services/subscriptions";

// A list's answer to a screen (its first load, or a reconnect's resync)
// must never carry a copy older than a frame the socket was already sent:
// the screen applies the frame, then the answer, and keeps the older copy.

type Row = { id: string; title: string };

function gate() {
  let open!: () => void;
  const opened = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { open, opened };
}

async function until(check: () => boolean): Promise<void> {
  for (let i = 0; i < 200 && !check(); i++) {
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  expect(check()).toBe(true);
}

/** A list of one model's rows; `heldCount` holds every count after the first. */
function list(modelType: string, rows: { current: Row[] }, limit?: number) {
  const wrap = (row: Row) => ({ __data: row, sanitize: () => ({ ...row }) });
  const counts = { calls: 0, held: null as Promise<void> | null };
  const adapter = {
    executeSubscriptionQuery: vi.fn(async () => rows.current.map(wrap)),
    executeSubscriptionCount: vi.fn(async () => {
      counts.calls++;
      if (counts.calls > 1 && counts.held) await counts.held;
      return rows.current.length;
    }),
  };
  const chain = (ids: string[] | null = null): any => {
    const query: any = {
      __adapter: adapter,
      __modelType: modelType,
      __modelClass: { type: modelType, __schema: { title: "string" } },
      exec: () => ({
        _single: { limit },
        toSQL: () => ({
          sql: `select * from "${modelType}s"${limit ? ` limit ${limit}` : ""}`,
          bindings: [],
        }),
      }),
      clone: () => chain(ids),
      where: (field: string, value: unknown) =>
        field === "id" ? chain([String(value)]) : query,
      whereIn: (field: string, values: string[]) =>
        field === "id" ? chain(values) : query,
      clearLimit: () => query,
      limit: () => query,
      offset: () => query,
      find: async () =>
        rows.current.filter((row) => !ids || ids.includes(row.id)).map(wrap),
    };
    return query;
  };
  return { adapter, counts, query: chain() };
}

function retitle(rows: { current: Row[] }, id: string, title: string): Change {
  rows.current = rows.current.map((row) => (row.id === id ? { ...row, title } : row));
  return { table: "things", op: "update", id, changedFields: ["title"] };
}

function prep(query: any) {
  return {
    query,
    countQuery: query,
    expandResolved: [],
    steps: [],
    denied: new Set<string>(),
    tenant: null,
    reads: [],
  };
}

/** A reconnect resyncing two lists, held while it reads the second. */
function reconnect() {
  const thingRows = { current: [{ id: "r1", title: "old" }] };
  const otherRows = { current: [{ id: "o1", title: "other" }] };
  const things = list("thing", thingRows);
  const others = list("other", otherRows);
  const otherRead = gate();
  const read = others.adapter.executeSubscriptionQuery.getMockImplementation()!;
  others.adapter.executeSubscriptionQuery.mockImplementation(async () => {
    await otherRead.opened;
    return read();
  });
  const frames: Array<{ socketId: string; data: any }> = [];
  const manager = new QuerySubscriptionManager(
    (socketId, _event, data) => frames.push({ socketId, data }),
    { debounceMs: 0, maxWaitMs: 0 },
  );
  const model = (type: string) => ({
    type,
    scope: { read: () => (qb: unknown) => qb },
  });
  const adapter = {
    modelsByType: new Map([
      ["thing", model("thing")],
      ["other", model("other")],
    ]),
    queryFromClient: (ModelClass: { type: string }) =>
      ModelClass.type === "thing" ? things.query : others.query,
    batchFindByType: vi.fn(async () => new Map()),
    executeSubscriptionCount: async (query: any) =>
      query.__adapter.executeSubscriptionCount(query),
    subscriptions: manager,
  };

  const answer = resyncQueries(
    "screen",
    null,
    [
      { key: "things", modelType: "thing", steps: [] },
      { key: "others", modelType: "other", steps: [] },
    ],
    adapter as any,
    { concurrency: 1, isSessionCurrent: () => true },
  );
  return {
    thingRows,
    frames,
    manager,
    answer,
    // The first list is subscribed; the second is still being read.
    secondListReading: until(
      () => others.adapter.executeSubscriptionQuery.mock.calls.length > 0,
    ),
    openSecondList: otherRead.open,
  };
}

describe("a list's answer to a screen", () => {
  it("a first load answers with a change the socket was sent while it counted", async () => {
    const rows = { current: [{ id: "r1", title: "old" }] };
    const things = list("thing", rows);
    const frames: Array<{ socketId: string; data: any }> = [];
    const manager = new QuerySubscriptionManager(
      (socketId, _event, data) => frames.push({ socketId, data }),
      { debounceMs: 0, maxWaitMs: 0 },
    );
    const adapter = { ...things.adapter, subscriptions: manager } as any;
    // Another screen already holds the list, so this one counts it.
    await runQuerySubscription({
      prep: prep(things.query) as any,
      socketId: "other",
      user: null,
      adapter,
      isSessionCurrent: () => true,
    });
    const counting = gate();
    things.counts.held = counting.opened;
    const calls = things.counts.calls;

    const loading = runQuerySubscription({
      prep: prep(things.query) as any,
      socketId: "screen",
      user: null,
      adapter,
      isSessionCurrent: () => true,
    });
    await until(() => things.counts.calls > calls);
    manager.onModelChange("thing", retitle(rows, "r1", "new"));
    await until(() => frames.some((frame) => frame.socketId === "screen"));
    counting.open();

    expect((await loading).answer().items).toEqual([{ id: "r1", title: "new" }]);
  });

  it("a first load's reply reads its rows as it goes out", async () => {
    const rows = { current: [{ id: "r1", title: "old" }] };
    const things = list("thing", rows);
    const frames: Array<{ socketId: string; data: any }> = [];
    const manager = new QuerySubscriptionManager(
      (socketId, _event, data) => frames.push({ socketId, data }),
      { debounceMs: 0, maxWaitMs: 0 },
    );
    const adapter = { ...things.adapter, subscriptions: manager } as any;
    const loaded = await runQuerySubscription({
      prep: prep(things.query) as any,
      socketId: "screen",
      user: null,
      adapter,
      isSessionCurrent: () => true,
    });
    // A frame the socket is sent after the subscribe, before the reply.
    manager.onModelChange("thing", retitle(rows, "r1", "new"));
    await until(() => frames.some((frame) => frame.socketId === "screen"));

    expect(loaded.answer().items).toEqual([{ id: "r1", title: "new" }]);
  });

  it("a reconnect answers each list with a change the socket was sent before the ack", async () => {
    const resync = reconnect();
    await resync.secondListReading;
    resync.manager.onModelChange("thing", retitle(resync.thingRows, "r1", "new"));
    await until(() => resync.frames.some((frame) => frame.socketId === "screen"));
    resync.openSecondList();

    const answer = await resync.answer;
    expect(answer()[0]!.items).toEqual([{ id: "r1", title: "new" }]);
  });

  it("a reconnect's total moves with the rows it answers with", async () => {
    const resync = reconnect();
    await resync.secondListReading;
    resync.thingRows.current = [
      ...resync.thingRows.current,
      { id: "r2", title: "added" },
    ];
    resync.manager.onModelChange("thing", {
      table: "things",
      op: "insert",
      id: "r2",
      changedFields: null,
    });
    await until(() => resync.frames.some((frame) => frame.socketId === "screen"));
    resync.openSecondList();

    const [things] = (await resync.answer)();
    expect(things!.items).toHaveLength(2);
    expect(things!.totalCount).toBe(2);
  });

  it("a total counted with a row the list had not read yet counts it once", async () => {
    const rows = { current: [{ id: "r1", title: "a" }] };
    const things = list("thing", rows);
    const frames: Array<{ socketId: string; data: any }> = [];
    const manager = new QuerySubscriptionManager(
      (socketId, _event, data) => frames.push({ socketId, data }),
      { debounceMs: 0, maxWaitMs: 0 },
    );
    const adapter = { ...things.adapter, subscriptions: manager } as any;
    const load = (socketId: string) =>
      runQuerySubscription({
        prep: prep(things.query) as any,
        socketId,
        user: null,
        adapter,
        isSessionCurrent: () => true,
      });
    await load("other");
    // Committed before the count; its notice reaches the list after it.
    rows.current = [...rows.current, { id: "r2", title: "b" }];
    const loaded = await load("screen");
    manager.onModelChange("thing", {
      table: "things",
      op: "insert",
      id: "r2",
      changedFields: null,
    });
    await until(() => frames.some((frame) => frame.socketId === "screen"));

    expect(loaded.answer()).toMatchObject({ totalCount: 2 });
  });

  it("a list that is whole when it answers is its own total", async () => {
    const rows = {
      current: [
        { id: "r1", title: "a" },
        { id: "r2", title: "b" },
        { id: "r3", title: "c" },
      ],
    };
    // Three of four rows read under a limit of three.
    const things = list("thing", rows, 3);
    things.adapter.executeSubscriptionCount.mockImplementation(async () => 4);
    const frames: Array<{ socketId: string; data: any }> = [];
    const manager = new QuerySubscriptionManager(
      (socketId, _event, data) => frames.push({ socketId, data }),
      { debounceMs: 0, maxWaitMs: 0 },
    );
    const adapter = { ...things.adapter, subscriptions: manager } as any;
    const loaded = await runQuerySubscription({
      prep: prep(things.query) as any,
      socketId: "screen",
      user: null,
      adapter,
      isSessionCurrent: () => true,
    });
    // Two rows go; what is left fits under the limit.
    rows.current = [{ id: "r1", title: "a" }];
    things.adapter.executeSubscriptionCount.mockImplementation(async () => 1);
    manager.onModelChange("thing", {
      table: "things",
      op: "delete",
      id: "r3",
      changedFields: null,
    });
    await until(() => frames.some((frame) => frame.socketId === "screen"));

    expect(loaded.answer()).toMatchObject({ items: [{ id: "r1" }], totalCount: 1 });
  });
});
