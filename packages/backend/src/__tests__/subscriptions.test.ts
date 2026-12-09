import { describe, it, expect, beforeEach, afterEach, vi } from "vitest";
import {
  QuerySubscriptionManager,
  parsePositiveInteger,
} from "../services/subscriptions";
import type { Change } from "../services/change-bus";

// ─── Mock Data ───────────────────────────────────────────────────────────────

function row(id: string, data: Record<string, any> = {}) {
  return { id, ...data };
}

// ─── Mock Query Chain ────────────────────────────────────────────────────────

/**
 * Creates a mock QueryChain that returns results from a mutable source.
 * Supports exec().toSQL() for hashing, clone() for re-evaluation,
 * and __modelType for type indexing.
 */
function makeMockQuery(
  modelType: string,
  getResults: () => Record<string, any>[],
  sqlIdentity: string = "default",
) {
  const chain: any = new Proxy(
    {},
    {
      get(_target, prop: string) {
        if (prop === "__modelType") return modelType;
        if (prop === "find") {
          return async () =>
            getResults().map((r) => ({
              __data: r,
              sanitize: () => r,
            }));
        }
        if (prop === "first") {
          return async () => {
            const rows = getResults();
            return rows[0]
              ? { __data: rows[0], sanitize: () => rows[0] }
              : null;
          };
        }
        if (prop === "count") return async () => getResults().length;
        if (prop === "exec") {
          return () => ({
            toSQL: () => ({
              sql: `SELECT * FROM ${modelType}s WHERE ${sqlIdentity}`,
              bindings: [],
            }),
          });
        }
        if (prop === "clone") return () => chain;
        // All chainable methods return the chain
        return (..._args: any[]) => chain;
      },
    },
  );
  return chain;
}

function makePrivateUserQuery(getCredits: () => number) {
  const chain: any = new Proxy(
    {},
    {
      get(_target, prop: string) {
        if (prop === "__modelType") return "user";
        if (prop === "find") {
          return async () => [
            {
              id: "u1",
              credits: getCredits(),
              sanitize: (user?: { id: string }) => {
                if (user?.id === "u1") {
                  return { id: "u1", credits: getCredits() };
                }
                return { id: "u1" };
              },
            },
          ];
        }
        if (prop === "exec") {
          return () => ({
            toSQL: () => ({
              sql: "SELECT * FROM users WHERE id = ?",
              bindings: ["u1"],
            }),
          });
        }
        if (prop === "clone") return () => chain;
        return (..._args: any[]) => chain;
      },
    },
  );
  return chain;
}

// ─── Helper to create queries with mutable results ───────────────────────────

function createQuerySource(initialResults: Record<string, any>[] = []) {
  let currentResults = initialResults;
  return {
    setResults(results: Record<string, any>[]) {
      currentResults = results;
    },
    query(modelType: string, sqlIdentity?: string) {
      return makeMockQuery(modelType, () => currentResults, sqlIdentity);
    },
  };
}

function createTrackedQuerySource(
  modelType: string,
  initialResults: Record<string, any>[],
  options: {
    adapter?: any;
    sql?: string;
    realtime?: { reads?: string[] };
    /** Holds the nth find after it has read its rows, until the promise settles. */
    holdFind?: (n: number) => Promise<void> | undefined;
    schema?: Record<string, unknown>;
    /** The limit knex holds for the query, as a client query always has. */
    limit?: number;
  } = {},
) {
  let currentResults = initialResults;
  let nextFirstError: Error | null = null;
  // Rows that pass the query's filter without being on the page it shows.
  let offPage: string[] = [];
  // `find`: whole-list reads; `first`: scoped reads by id (an insert probe,
  // a row refresh), with the ids each named.
  const calls = { find: 0, first: [] as Array<string | string[] | null> };
  const wrap = (item: Record<string, any>) => ({
    __data: item,
    sanitize: () => item,
  });
  const makeChain = (id: string | string[] | null = null): any => {
    const chain: any = {
      __adapter: options.adapter,
      __modelClass: {
        type: modelType,
        realtime: options.realtime,
        __schema: options.schema ?? TRACKED_SCHEMA,
      },
      __modelType: modelType,
      clearLimit: () => chain,
      clone: () => makeChain(id),
      exec: () => ({
        _single: { limit: options.limit },
        toSQL: () => ({
          sql: options.sql ?? `SELECT * FROM ${modelType}s`,
          bindings: [],
        }),
      }),
      find: async () => {
        if (id !== null) {
          calls.first.push(id);
          if (nextFirstError) {
            const error = nextFirstError;
            nextFirstError = null;
            throw error;
          }
          const ids = Array.isArray(id) ? id : [id];
          return [
            ...currentResults.filter((row) => ids.includes(row.id)),
            ...ids.filter((i) => offPage.includes(i)).map((i) => ({ id: i })),
          ].map(wrap);
        }
        calls.find++;
        const results = currentResults;
        await options.holdFind?.(calls.find);
        return results.map(wrap);
      },
      where: (field: string, value: unknown) =>
        field === "id" ? makeChain(String(value)) : chain,
      whereIn: (field: string, values: string[]) =>
        field === "id" ? makeChain(values) : chain,
      limit: () => chain,
      offset: () => chain,
    };
    return chain;
  };
  return {
    calls,
    passFilterOffPage(ids: string[]) {
      offPage = ids;
    },
    failNextFirst(error: Error) {
      nextFirstError = error;
    },
    query: makeChain(),
    setResults(results: Record<string, any>[]) {
      currentResults = results;
    },
  };
}

// The columns the tracked lists filter on, as a model would declare them.
const TRACKED_SCHEMA = {
  org: "string",
  patient: { kind: "ref", target: {} },
  status: "string",
  thread: "string",
};

// ─── Tests ───────────────────────────────────────────────────────────────────

describe("QuerySubscriptionManager", () => {
  let source: ReturnType<typeof createQuerySource>;
  let emitted: Array<{ socketId: string; event: string; data: any }>;
  let manager: QuerySubscriptionManager;

  beforeEach(() => {
    source = createQuerySource([]);
    emitted = [];
    // The bulk of the existing tests rely on `await tick()` (a 10ms
    // setTimeout) flushing the re-eval cycle synchronously after
    // `onModelChange`. The 25/100ms default debounce windows would
    // break that. Drop both to 0 for the shared test fixture so we
    // keep the existing assertions intact — the dedicated
    // `coalescing` describe block constructs its own managers with
    // realistic windows.
    manager = new QuerySubscriptionManager(
      (socketId, event, data) => {
        emitted.push({ socketId, event, data });
      },
      { debounceMs: 0, maxWaitMs: 0 },
    );
  });

  // ── Subscribe ──────────────────────────────────────────────────────

  describe("subscribe", () => {
    it("should return initial query results and a hash", async () => {
      source.setResults([
        row("p1", { name: "Project 1" }),
        row("p2", { name: "Project 2" }),
      ]);

      const sub = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      expect(sub.hash).toBeTruthy();
      expect(sub.hash.length).toBe(16);
      expect(sub.items).toHaveLength(2);
      expect(sub.items[0]).toEqual({ id: "p1", name: "Project 1" });
      expect(sub.items[1]).toEqual({ id: "p2", name: "Project 2" });
    });

    it("executes subscription cache reads through the primary adapter", async () => {
      const find = vi.fn(async () => {
        throw new Error("read replica should not be used");
      });
      const executeSubscriptionQuery = vi.fn(async () => [
        { sanitize: () => row("p1", { name: "Primary" }) },
      ]);
      const query: any = {
        __adapter: { executeSubscriptionQuery },
        __modelType: "project",
        clone: () => query,
        exec: () => ({
          toSQL: () => ({ sql: "SELECT primary", bindings: [] }),
        }),
        find,
      };

      const sub = await manager.subscribe({ socketId: "s1", query });

      expect(sub.items).toEqual([row("p1", { name: "Primary" })]);
      expect(executeSubscriptionQuery).toHaveBeenCalledWith(query);
      expect(find).not.toHaveBeenCalled();
    });

    it("should deduplicate subscriptions with same query", async () => {
      source.setResults([row("p1")]);

      const sub1 = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      const sub2 = await manager.subscribe({
        socketId: "s2",
        query: source.query("project"),
      });

      expect(sub1.hash).toBe(sub2.hash);
      expect(manager.stats.queries).toBe(1);
      expect(manager.stats.subscribers).toBe(2);
    });

    it("merges concurrent first subscribers through one cache creation", async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let findCalls = 0;
      const chain: any = {
        __modelType: "project",
        exec: () => ({
          toSQL: () => ({ sql: "SELECT concurrent", bindings: [] }),
        }),
        clone: () => chain,
        find: async () => {
          findCalls++;
          await gate;
          return [{ sanitize: () => row("p1") }];
        },
      };

      const first = manager.subscribe({ socketId: "s1", query: chain });
      const second = manager.subscribe({ socketId: "s2", query: chain });
      await Promise.resolve();
      expect(findCalls).toBe(1);

      release();
      const [a, b] = await Promise.all([first, second]);
      expect(a.hash).toBe(b.hash);
      expect(a.items).toEqual([row("p1")]);
      expect(manager.stats).toEqual({ queries: 1, subscribers: 2, sockets: 2 });
    });

    it("reconciles a change received while the initial cache is loading", async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let findCalls = 0;
      const query: any = {
        __modelType: "project",
        exec: () => ({
          toSQL: () => ({ sql: "SELECT creation-race", bindings: [] }),
        }),
        clone: () => query,
        find: async () => {
          findCalls++;
          const result = row("p1", {
            name: findCalls === 1 ? "before" : "after",
          });
          if (findCalls === 1) await gate;
          return [{ sanitize: () => result }];
        },
      };

      const subscribing = manager.subscribe({ socketId: "s1", query });
      await Promise.resolve();
      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["name"],
      });
      release();

      await expect(subscribing).resolves.toMatchObject({
        items: [row("p1", { name: "after" })],
      });
      expect(findCalls).toBe(2);
    });

    it("should sanitize cached subscriptions and re-evals with the request user", async () => {
      let credits = 1000;
      const query = makePrivateUserQuery(() => credits);

      const owner = await manager.subscribe({
        socketId: "s1",
        query,
        user: { id: "u1" },
      });
      const other = await manager.subscribe({
        socketId: "s2",
        query,
        user: { id: "u2" },
      });

      expect(owner.hash).not.toBe(other.hash);
      expect(owner.items[0]).toEqual({ id: "u1", credits: 1000 });
      expect(other.items[0]).toEqual({ id: "u1" });

      credits = 750;
      manager.onModelChange("user");
      await tick();

      expect(emitted).toHaveLength(1);
      expect(emitted[0]!.socketId).toBe("s1");
      expect(emitted[0]!.event).toBe(`query:${owner.hash}`);
      expect(emitted[0]!.data.ops).toEqual([
        {
          op: "update",
          id: "u1",
          patch: [{ op: "replace", path: "/credits", value: 750 }],
        },
      ]);
    });

    it("includes all auth claims in sanitization and cache identity", async () => {
      const chain: any = {
        __modelType: "document",
        exec: () => ({
          toSQL: () => ({ sql: "SELECT claim_guarded", bindings: [] }),
        }),
        clone: () => chain,
        find: async () => [
          {
            sanitize: (user?: { id: string; role?: string }) => ({
              id: "d1",
              ...(user?.role === "admin" ? { secret: "classified" } : {}),
            }),
          },
        ],
      };

      const admin = await manager.subscribe({
        socketId: "admin",
        query: chain,
        user: { id: "u1", role: "admin" },
      });
      const member = await manager.subscribe({
        socketId: "member",
        query: chain,
        user: { id: "u1", role: "member" },
      });

      expect(admin.hash).not.toBe(member.hash);
      expect(admin.items).toEqual([{ id: "d1", secret: "classified" }]);
      expect(member.items).toEqual([{ id: "d1" }]);
    });

    it("hydrates initial expansions once through the primary adapter", async () => {
      const readBatch = vi.fn(async () => new Map());
      const writeBatch = vi.fn(async () =>
        new Map([
          [
            "f1",
            {
              sanitize: () => ({ id: "f1", type: "file", url: "/one" }),
            },
          ],
        ]),
      );
      const query: any = {
        __modelType: "asset",
        __adapter: {
          batchFindByType: readBatch,
          batchFindByTypeOnWrite: writeBatch,
        },
        exec: () => ({
          toSQL: () => ({ sql: "SELECT expanded", bindings: [] }),
        }),
        clone: () => query,
        find: async () => [
          { sanitize: () => ({ id: "a1", file: "f1" }) },
        ],
      };
      const expand: any = [
        {
          refField: "file",
          targetType: "file",
          targetClass: class File {},
          projection: null,
          readScope: {},
        },
      ];
      const sub = await manager.subscribe({
        socketId: "s1",
        query,
        expand,
      });
      expect(sub.items).toEqual([
        {
          id: "a1",
          file: { id: "f1", type: "file", url: "/one" },
          $file: "f1",
        },
      ]);
      expect(readBatch).not.toHaveBeenCalled();
      expect(writeBatch).toHaveBeenCalledTimes(1);
    });

    it("should create separate subscriptions for different queries", async () => {
      source.setResults([row("p1")]);

      await manager.subscribe({
        socketId: "s1",
        query: source.query("project", "status = 'active'"),
      });

      await manager.subscribe({
        socketId: "s1",
        query: source.query("project", "status = 'draft'"),
      });

      expect(manager.stats.queries).toBe(2);
    });

    it("should create separate subscriptions for different model types", async () => {
      source.setResults([row("p1")]);

      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      await manager.subscribe({
        socketId: "s1",
        query: source.query("file"),
      });

      expect(manager.stats.queries).toBe(2);
    });

    it("caps subscriptions per socket and returns empty items on overflow", async () => {
      // Use a small explicit cap so we don't burn time creating 500
      // distinct queries (the default in production). The
      // configurability itself is what's being tested — runaway
      // detection at the limit is observable at any cap size.
      const CAP = 10;
      const cappedManager = new QuerySubscriptionManager(
        (socketId, event, data) => {
          emitted.push({ socketId, event, data });
        },
        { debounceMs: 0, maxWaitMs: 0, maxSubscriptionsPerSocket: CAP },
      );
      source.setResults([row("p1")]);
      for (let i = 0; i < CAP; i++) {
        await cappedManager.subscribe({
          socketId: "attacker",
          query: source.query("project", `bucket_${i}`),
        });
      }
      expect(cappedManager.stats.queries).toBe(CAP);

      // The (CAP+1)th subscription is rejected — returns the hash so
      // the client can correlate but with an empty items list.
      const overflow = await cappedManager.subscribe({
        socketId: "attacker",
        query: source.query("project", `bucket_overflow`),
      });
      expect(overflow.items).toEqual([]);
      // The rejected subscription was NOT cached server-side.
      expect(cappedManager.stats.queries).toBe(CAP);

      // A DIFFERENT socket isn't affected by attacker's quota.
      const otherSocket = await cappedManager.subscribe({
        socketId: "honest",
        query: source.query("project", `bucket_overflow`),
      });
      expect(otherSocket.items).toHaveLength(1);
    });

    it("atomically caps concurrent distinct subscriptions on one socket", async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let findCalls = 0;
      const makeQuery = (sql: string) => {
        const chain: any = {
          __modelType: "project",
          exec: () => ({ toSQL: () => ({ sql, bindings: [] }) }),
          clone: () => chain,
          find: async () => {
            findCalls++;
            await gate;
            return [{ sanitize: () => row(sql) }];
          },
        };
        return chain;
      };
      const cappedManager = new QuerySubscriptionManager(() => {}, {
        maxSubscriptionsPerSocket: 2,
      });

      const attempts = Array.from({ length: 4 }, (_, index) =>
        cappedManager.subscribe({
          socketId: "resync-socket",
          query: makeQuery(`query_${index}`),
        }),
      );
      await Promise.resolve();

      expect(findCalls).toBe(2);
      await expect(attempts[2]).resolves.toMatchObject({ items: [] });
      await expect(attempts[3]).resolves.toMatchObject({ items: [] });
      release();
      const accepted = await Promise.all(attempts.slice(0, 2));
      expect(accepted.every((result) => result.items.length === 1)).toBe(true);
      expect(cappedManager.stats).toEqual({
        queries: 2,
        subscribers: 2,
        sockets: 1,
      });
    });

    it("releases a reserved subscription slot when creation fails", async () => {
      const cappedManager = new QuerySubscriptionManager(() => {}, {
        maxSubscriptionsPerSocket: 1,
      });
      const failed: any = {
        __modelType: "project",
        exec: () => ({
          toSQL: () => ({ sql: "failed-query", bindings: [] }),
        }),
        clone: () => failed,
        find: async () => {
          throw new Error("query failed");
        },
      };

      await expect(
        cappedManager.subscribe({ socketId: "s1", query: failed }),
      ).rejects.toThrow("query failed");
      const retry = await cappedManager.subscribe({
        socketId: "s1",
        query: source.query("project", "retry"),
      });
      expect(retry.items).toBeDefined();
      expect(cappedManager.stats.sockets).toBe(1);
    });

    it("re-subscribing to a cached hash on the same socket doesn't count against the cap", async () => {
      const CAP = 10;
      const cappedManager = new QuerySubscriptionManager(
        (socketId, event, data) => {
          emitted.push({ socketId, event, data });
        },
        { debounceMs: 0, maxWaitMs: 0, maxSubscriptionsPerSocket: CAP },
      );
      source.setResults([row("p1")]);
      // Fill to the cap.
      for (let i = 0; i < CAP; i++) {
        await cappedManager.subscribe({
          socketId: "s1",
          query: source.query("project", `b_${i}`),
        });
      }
      // Re-subscribing to one we already have → success.
      const dup = await cappedManager.subscribe({
        socketId: "s1",
        query: source.query("project", `b_5`),
      });
      expect(dup.items).toHaveLength(1);
    });
  });

  // ── Unsubscribe ────────────────────────────────────────────────────

  describe("unsubscribe", () => {
    it("should remove a socket from a query subscription", async () => {
      source.setResults([row("p1")]);
      const sub = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      manager.unsubscribe("s1", sub.hash);

      // Query should be cleaned up (no subscribers left)
      expect(manager.stats.queries).toBe(0);
      expect(manager.stats.subscribers).toBe(0);
    });

    it("a closed list leaves nothing in the index of tables it read", async () => {
      source.setResults([row("m1")]);
      const sub = await manager.subscribe({
        socketId: "s1",
        query: source.query("staff-message"),
        tenant: "a",
        reads: ["teams"],
      });

      manager.unsubscribe("s1", sub.hash);

      expect((manager as any).readIndex.size).toBe(0);
    });

    it("should keep query alive if other subscribers remain", async () => {
      source.setResults([row("p1")]);
      const sub = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      await manager.subscribe({
        socketId: "s2",
        query: source.query("project"),
      });

      manager.unsubscribe("s1", sub.hash);

      expect(manager.stats.queries).toBe(1);
      expect(manager.stats.subscribers).toBe(1);
    });

    it("unsubscribeAll should clean up all queries for a socket", async () => {
      source.setResults([row("p1")]);

      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      await manager.subscribe({
        socketId: "s1",
        query: source.query("file"),
      });

      manager.unsubscribeAll("s1");

      expect(manager.stats.queries).toBe(0);
      expect(manager.stats.sockets).toBe(0);
    });

    it("cancels a pending reservation before cache creation completes", async () => {
      const probe = new QuerySubscriptionManager(() => {});
      const queryIdentity = "pending-cancel";
      const hash = (
        await probe.subscribe({
          socketId: "probe",
          query: source.query("project", queryIdentity),
        })
      ).hash;
      probe.unsubscribeAll("probe");

      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const query: any = {
        __modelType: "project",
        exec: () => ({
          toSQL: () => ({
            sql: `SELECT * FROM projects WHERE ${queryIdentity}`,
            bindings: [],
          }),
        }),
        clone: () => query,
        find: async () => {
          await gate;
          return [{ sanitize: () => row("p1") }];
        },
      };

      const pending = manager.subscribe({ socketId: "s1", query });
      await Promise.resolve();
      manager.unsubscribe("s1", hash);
      release();

      await expect(pending).resolves.toMatchObject({ hash, items: [] });
      expect(manager.stats).toEqual({ queries: 0, subscribers: 0, sockets: 0 });
    });

    it("does not re-add a disconnected socket after late creation", async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const query: any = {
        __modelType: "project",
        exec: () => ({
          toSQL: () => ({ sql: "SELECT disconnect-race", bindings: [] }),
        }),
        clone: () => query,
        find: async () => {
          await gate;
          return [{ sanitize: () => row("p1") }];
        },
      };

      const pending = manager.subscribe({ socketId: "gone", query });
      await Promise.resolve();
      manager.unsubscribeAll("gone");
      release();
      await pending;

      expect(manager.stats).toEqual({ queries: 0, subscribers: 0, sockets: 0 });
    });

    it("invalidates an in-flight re-eval before recreating the same hash", async () => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let calls = 0;
      const query: any = {
        __modelType: "project",
        exec: () => ({
          toSQL: () => ({ sql: "SELECT cache-generation", bindings: [] }),
        }),
        clone: () => query,
        find: async () => {
          calls++;
          if (calls === 2) {
            await gate;
            return [{ sanitize: () => row("stale") }];
          }
          const id = calls === 1 ? "old" : "fresh";
          return [{ sanitize: () => row(id) }];
        },
      };

      const first = await manager.subscribe({ socketId: "s1", query });
      manager.onModelChange("project");
      await Promise.resolve();
      expect(calls).toBe(2);

      manager.unsubscribe("s1", first.hash);
      const recreated = await manager.subscribe({ socketId: "s2", query });
      expect(recreated.items).toEqual([row("fresh")]);

      release();
      await tick();
      expect(emitted).toHaveLength(0);
      expect(manager.stats).toEqual({ queries: 1, subscribers: 1, sockets: 1 });
    });
  });

  // ── onModelChange — the core diff engine ───────────────────────────

  describe("onModelChange", () => {
    it("should emit nothing when data has not changed", async () => {
      const items = [row("p1", { name: "A" }), row("p2", { name: "B" })];
      source.setResults(items);

      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Re-eval with same data
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(0);
    });

    it("should emit 'add' op when a new item appears in results", async () => {
      source.setResults([row("p1", { name: "A" }), row("p3", { name: "C" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      source.setResults([
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
        row("p3", { name: "C" }),
      ]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      const ops = emitted[0]!.data.ops;
      expect(ops).toHaveLength(1);
      expect(ops[0]).toEqual({
        op: "add",
        id: "p2",
        data: { id: "p2", name: "B" },
      });
      // Membership changed → order envelope present.
      expect(emitted[0]!.data.order).toEqual(["p1", "p2", "p3"]);
    });

    it("should emit 'remove' op when an item disappears from results", async () => {
      source.setResults([row("p1", { name: "A" }), row("p2", { name: "B" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // p2 no longer matches
      source.setResults([row("p1", { name: "A" })]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      const ops = emitted[0]!.data.ops;
      expect(ops).toHaveLength(1);
      expect(ops[0]).toEqual({ op: "remove", id: "p2" });
      // Membership changed → order envelope present.
      expect(emitted[0]!.data.order).toEqual(["p1"]);
    });

    it("should emit 'update' op with JSON Patch when an item's data changes", async () => {
      source.setResults([row("p1", { name: "A", views: 10 })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // p1's data changed
      source.setResults([row("p1", { name: "A", views: 42 })]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      const ops = emitted[0]!.data.ops;
      expect(ops).toHaveLength(1);
      expect(ops[0].op).toBe("update");
      expect(ops[0].id).toBe("p1");
      // Should carry a JSON Patch array, not the full data
      expect(ops[0].patch).toBeDefined();
      expect(ops[0].data).toBeUndefined();
      expect(ops[0].patch).toEqual([
        { op: "replace", path: "/views", value: 42 },
      ]);
      // Stable membership + stable order → no `order` envelope.
      expect(emitted[0]!.data.order).toBeUndefined();
    });

    it("should not emit update ops for updatedAt-only changes", async () => {
      source.setResults([
        row("p1", {
          name: "A",
          updatedAt: "2026-05-15T07:57:00.000Z",
          references: {
            nodes: [{ id: "r1", updatedAt: "2026-05-15T07:57:01.000Z" }],
          },
        }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      source.setResults([
        row("p1", {
          name: "A",
          updatedAt: "2026-05-15T07:58:00.000Z",
          references: {
            nodes: [{ id: "r1", updatedAt: "2026-05-15T07:58:01.000Z" }],
          },
        }),
      ]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(0);
    });

    it("should strip updatedAt paths from mixed update patches", async () => {
      source.setResults([
        row("p1", {
          name: "A",
          updatedAt: "2026-05-15T07:57:00.000Z",
          references: {
            nodes: [{ id: "r1", updatedAt: "2026-05-15T07:57:01.000Z" }],
          },
        }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      source.setResults([
        row("p1", {
          name: "A-updated",
          updatedAt: "2026-05-15T07:58:00.000Z",
          references: {
            nodes: [{ id: "r1", updatedAt: "2026-05-15T07:58:01.000Z" }],
          },
        }),
      ]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      expect(emitted[0]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "A-updated" },
      ]);
    });

    it("should emit multiple ops in a single event (add + remove + update)", async () => {
      source.setResults([
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
        row("p3", { name: "C" }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      source.setResults([
        row("p1", { name: "A-updated" }), // update
        // p2 removed
        row("p3", { name: "C" }), // unchanged
        row("p4", { name: "D" }), // add
      ]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      const ops = emitted[0]!.data.ops;
      expect(ops).toHaveLength(3);

      const byOp = new Map(ops.map((o: any) => [o.id, o]));

      const p1Op = byOp.get("p1") as any;
      expect(p1Op.op).toBe("update");
      expect(p1Op.patch).toEqual([
        { op: "replace", path: "/name", value: "A-updated" },
      ]);
      expect(p1Op.data).toBeUndefined();

      expect(byOp.get("p2")).toEqual({ op: "remove", id: "p2" });
      expect(byOp.get("p4")).toEqual({
        op: "add",
        id: "p4",
        data: { id: "p4", name: "D" },
      });
    });

    it("should only emit to subscribed sockets, not all sockets", async () => {
      source.setResults([row("p1", { name: "A" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      await manager.subscribe({
        socketId: "s2",
        query: source.query("project"),
      });

      source.setResults([row("p1", { name: "A-updated" })]);
      manager.onModelChange("project");
      await tick();

      // Both s1 and s2 should get the same ops
      expect(emitted).toHaveLength(2);
      expect(emitted[0]!.socketId).toBe("s1");
      expect(emitted[1]!.socketId).toBe("s2");
      expect(emitted[0]!.data).toEqual(emitted[1]!.data);
    });

    it("should NOT emit to sockets subscribed to a different model type", async () => {
      source.setResults([row("p1", { name: "A" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      await manager.subscribe({
        socketId: "s2",
        query: source.query("file"),
      });

      source.setResults([row("p1", { name: "A-updated" })]);
      // Only project changed
      manager.onModelChange("project");
      await tick();

      // Only s1 should get the emission (project subscriber)
      expect(emitted).toHaveLength(1);
      expect(emitted[0]!.socketId).toBe("s1");
    });

    it("should emit correct event name with query hash", async () => {
      source.setResults([row("p1", { name: "A" })]);
      const sub = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      source.setResults([row("p1", { name: "A-updated" })]);
      manager.onModelChange("project");
      await tick();

      expect(emitted[0]!.event).toBe(`query:${sub.hash}`);
    });

    it("should not emit after socket unsubscribes", async () => {
      source.setResults([row("p1", { name: "A" })]);
      const sub = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      manager.unsubscribe("s1", sub.hash);

      source.setResults([row("p1", { name: "A-updated" })]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(0);
    });

    it("refreshes one updated root row without re-running the list query", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
      ]);
      await manager.subscribe({ socketId: "s1", query: tracked.query });
      tracked.setResults([
        row("p1", { name: "A2" }),
        row("p2", { name: "B" }),
      ]);

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["name"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 1, first: [["p1"]] });
      expect(emitted[0]!.data).toEqual({
        ops: [
          {
            op: "update",
            id: "p1",
            patch: [{ op: "replace", path: "/name", value: "A2" }],
          },
        ],
      });
    });

    it("re-runs no list for an inserted row it does not belong on, on any model", async () => {
      // A model that declares nothing about realtime, whose list's scope
      // reads another table: that table's own changes re-run it.
      const tracked = createTrackedQuerySource("project", [row("p1")]);
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        reads: ["memberships"],
      });

      manager.onModelChange("project", {
        table: "projects",
        op: "insert",
        id: "p9",
        changedFields: null,
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 1, first: [["p9"]] });
      expect(emitted).toEqual([]);
    });

    it("re-runs nothing for an inserted row outside the query", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { name: "A" }),
      ]);
      await manager.subscribe({ socketId: "s1", query: tracked.query });

      manager.onModelChange("project", {
        table: "projects",
        op: "insert",
        id: "p9",
        changedFields: null,
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 1, first: [["p9"]] });
      expect(emitted).toEqual([]);
    });

    it("re-runs a page past the first for an inserted row that passes its filter", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p3", { name: "C" }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        steps: [
          { method: "limit", args: [2] },
          { method: "offset", args: [2] },
        ],
      });
      // A row sorted ahead of the page pushes another one onto it.
      tracked.passFilterOffPage(["p0"]);
      tracked.setResults([row("p2", { name: "B" })]);

      manager.onModelChange("project", {
        table: "projects",
        op: "insert",
        id: "p0",
        changedFields: null,
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [["p0"]] });
      expect(emitted[0]!.data.ops).toEqual([
        { op: "add", id: "p2", data: { id: "p2", name: "B" } },
        { op: "remove", id: "p3" },
      ]);
    });

    it("re-runs nothing on a page past the first for a row outside its filter", async () => {
      const tracked = createTrackedQuerySource("project", [row("p3")]);
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        steps: [
          { method: "limit", args: [2] },
          { method: "offset", args: [2] },
        ],
      });

      manager.onModelChange("project", {
        table: "projects",
        op: "insert",
        id: "p9",
        changedFields: null,
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 1, first: [["p9"]] });
      expect(emitted).toEqual([]);
    });

    it("re-runs the list for an inserted row the query matches", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { name: "A" }),
      ]);
      await manager.subscribe({ socketId: "s1", query: tracked.query });
      tracked.setResults([row("p1", { name: "A" }), row("p2", { name: "B" })]);

      manager.onModelChange("project", {
        table: "projects",
        op: "insert",
        id: "p2",
        changedFields: null,
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [["p2"]] });
      expect(emitted[0]!.data.ops).toEqual([
        { op: "add", id: "p2", data: { id: "p2", name: "B" } },
      ]);
    });

    it("falls back to a full query when the changed row leaves membership", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
      ]);
      await manager.subscribe({ socketId: "s1", query: tracked.query });
      tracked.setResults([row("p2", { name: "B" })]);

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["status"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [["p1"]] });
      expect(emitted[0]!.data.ops).toEqual([{ op: "remove", id: "p1" }]);
    });

    it("fully re-evaluates updates that can change explicit ordering", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { rank: 1 }),
        row("p2", { rank: 2 }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        steps: [{ method: "orderBy", args: ["rank", "asc"] }],
      });
      tracked.setResults([
        row("p2", { rank: 2 }),
        row("p1", { rank: 3 }),
      ]);

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["rank"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [] });
      expect(emitted[0]!.data.order).toEqual(["p2", "p1"]);
    });

    it("fully re-evaluates limited queries without stable ordering", async () => {
      const tracked = createTrackedQuerySource(
        "project",
        [row("p1", { name: "A" })],
        { sql: "SELECT * FROM projects LIMIT 25" },
      );
      await manager.subscribe({ socketId: "s1", query: tracked.query });
      tracked.setResults([row("p1", { name: "A2" })]);

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["name"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [] });
    });

    it("fully re-evaluates a limited non-unique order", async () => {
      const tracked = createTrackedQuerySource(
        "project",
        [row("p1", { name: "A", rank: 1 })],
        {
          sql: 'SELECT * FROM projects ORDER BY "rank" ASC LIMIT 25',
        },
      );
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        steps: [{ method: "orderBy", args: ["rank", "asc"] }],
      });
      tracked.setResults([row("p1", { name: "A2", rank: 1 })]);

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["name"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [] });
    });

    it("targets a limited query with an id order tie-breaker", async () => {
      const tracked = createTrackedQuerySource(
        "project",
        [row("p1", { name: "A", rank: 1 })],
        {
          sql: 'SELECT * FROM projects ORDER BY "rank" ASC, "id" ASC LIMIT 25',
        },
      );
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        steps: [
          { method: "orderBy", args: ["rank", "asc"] },
          { method: "orderBy", args: ["id", "asc"] },
        ],
      });
      tracked.setResults([row("p1", { name: "A2", rank: 1 })]);

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["name"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 1, first: [["p1"]] });
    });

    it("falls back to a full query when a targeted row read fails", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { name: "A" }),
      ]);
      await manager.subscribe({ socketId: "s1", query: tracked.query });
      tracked.setResults([row("p1", { name: "A2" })]);
      tracked.failNextFirst(new Error("targeted read failed"));

      manager.onModelChange("project", {
        table: "projects",
        op: "update",
        id: "p1",
        changedFields: ["name"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [["p1"]] });
      expect(emitted[0]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "A2" },
      ]);
    });

    it("rebuilds every cache after a LISTEN reconnect", async () => {
      const tracked = createTrackedQuerySource("project", [
        row("p1", { name: "A" }),
      ]);
      await manager.subscribe({ socketId: "s1", query: tracked.query });
      tracked.setResults([row("p1", { name: "reconciled" })]);

      manager.refreshAll();
      await tick();

      expect(tracked.calls).toEqual({ find: 2, first: [] });
      expect(emitted[0]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "reconciled" },
      ]);
    });

    it("rehydrates only cached parents referencing an updated expansion", async () => {
      const files = new Map([
        ["f1", { id: "f1", url: "before" }],
        ["f2", { id: "f2", url: "other" }],
      ]);
      const loadFiles = async (_type: string, ids: string[]) =>
        new Map(
          ids.flatMap((id) => {
            const file = files.get(id);
            return file
              ? [[id, { __data: file, sanitize: () => file }] as const]
              : [];
          }),
        );
      const adapter = {
        batchFindByType: vi.fn(async () => new Map()),
        batchFindByTypeOnWrite: vi.fn(loadFiles),
      };
      const tracked = createTrackedQuerySource(
        "asset",
        [row("a1", { file: "f1" }), row("a2", { file: "f2" })],
        { adapter },
      );
      const expand: any = [
        {
          refField: "file",
          targetType: "file",
          targetClass: { type: "file" },
          projection: null,
          readScope: {},
        },
      ];
      await manager.subscribe({
        socketId: "s1",
        query: tracked.query,
        expand,
      });
      adapter.batchFindByTypeOnWrite.mockClear();
      files.set("f1", { id: "f1", url: "after" });

      manager.onModelChange("file", {
        table: "files",
        op: "update",
        id: "f1",
        changedFields: ["url"],
      });
      await tick();

      expect(tracked.calls).toEqual({ find: 1, first: [] });
      expect(adapter.batchFindByType).not.toHaveBeenCalled();
      expect(adapter.batchFindByTypeOnWrite).toHaveBeenCalledWith(
        "file",
        ["f1"],
        {},
      );
      expect(emitted[0]!.data.ops).toEqual([
        {
          op: "update",
          id: "a1",
          patch: [{ op: "replace", path: "/file/url", value: "after" }],
        },
      ]);
    });
  });

  // ── Minimal data transfer ──────────────────────────────────────────

  describe("minimal data transfer", () => {
    it("should only include patch in update ops and nothing in remove", async () => {
      source.setResults([row("p1", { name: "A" }), row("p2", { name: "B" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Remove p1, update p2
      source.setResults([row("p2", { name: "B-updated" })]);
      manager.onModelChange("project");
      await tick();

      const ops = emitted[0]!.data.ops;
      const removeOp = ops.find((o: any) => o.op === "remove");
      const updateOp = ops.find((o: any) => o.op === "update");

      // Remove op should NOT carry any data — just the id
      expect(removeOp).toEqual({ op: "remove", id: "p1" });
      expect(removeOp.data).toBeUndefined();

      // Update op should carry a JSON Patch array, not the full data
      expect(updateOp.data).toBeUndefined();
      expect(updateOp.patch).toEqual([
        { op: "replace", path: "/name", value: "B-updated" },
      ]);
    });

    it("should not re-send unchanged items", async () => {
      source.setResults([
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
        row("p3", { name: "C" }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Only p2 changed, p1 and p3 are the same
      source.setResults([
        row("p1", { name: "A" }),
        row("p2", { name: "B-updated" }),
        row("p3", { name: "C" }),
      ]);
      manager.onModelChange("project");
      await tick();

      const ops = emitted[0]!.data.ops;
      // Only ONE op for p2 — not 3 ops for all items
      expect(ops).toHaveLength(1);
      expect(ops[0].id).toBe("p2");
      expect(ops[0].op).toBe("update");
    });
  });

  // ── Edge cases ─────────────────────────────────────────────────────

  describe("edge cases", () => {
    it("should handle onModelChange for a type with no subscriptions", () => {
      // Should not throw
      manager.onModelChange("nonexistent");
      expect(emitted).toHaveLength(0);
    });

    it("should handle unsubscribe for non-existent hash", () => {
      // Should not throw
      manager.unsubscribe("s1", "nonexistent");
    });

    it("should handle unsubscribeAll for non-existent socket", () => {
      // Should not throw
      manager.unsubscribeAll("nonexistent");
    });

    it("should update cached results after reeval for next diff", async () => {
      source.setResults([row("p1", { name: "A" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // First change
      source.setResults([row("p1", { name: "B" })]);
      manager.onModelChange("project");
      await tick();

      emitted.length = 0;

      // Second change — diff should be against "B", not "A"
      source.setResults([row("p1", { name: "C" })]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      const op = emitted[0]!.data.ops[0];
      expect(op.op).toBe("update");
      expect(op.id).toBe("p1");
      expect(op.patch).toEqual([{ op: "replace", path: "/name", value: "C" }]);
    });

    it("should not emit if reeval returns same results after a previous change", async () => {
      source.setResults([row("p1", { name: "A" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Change to B
      source.setResults([row("p1", { name: "B" })]);
      manager.onModelChange("project");
      await tick();

      emitted.length = 0;

      // "Change" but data is still B — no diff
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(0);
    });
  });

  // ── Ordered-id emission ────────────────────────────────────────────

  describe("order envelope", () => {
    it("emits order array when only ordering changes (no membership change)", async () => {
      source.setResults([
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Same membership, swapped order (e.g. orderBy on a mutable field).
      source.setResults([
        row("p2", { name: "B" }),
        row("p1", { name: "A" }),
      ]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      const envelope = emitted[0]!.data;
      // No data changed, but the ORDER changed — no ops, just order.
      expect(envelope.ops).toEqual([]);
      expect(envelope.order).toEqual(["p2", "p1"]);
    });

    it("omits order when membership and order are both stable", async () => {
      source.setResults([
        row("p1", { name: "A" }),
        row("p2", { name: "B" }),
      ]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Only p1 contents change. Order is identical.
      source.setResults([
        row("p1", { name: "A2" }),
        row("p2", { name: "B" }),
      ]);
      manager.onModelChange("project");
      await tick();

      expect(emitted).toHaveLength(1);
      expect(emitted[0]!.data.order).toBeUndefined();
    });
  });

  // ── Coalescing (debounce + max-wait) ──────────────────────────────

  describe("coalescing", () => {
    it("flushes the first signal of a window on the leading edge", async () => {
      const fast = new QuerySubscriptionManager(
        (socketId, event, data) => {
          emitted.push({ socketId, event, data });
        },
        { debounceMs: 200, maxWaitMs: 1000 },
      );

      source.setResults([row("p1", { name: "A" })]);
      await fast.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // An isolated write reaches subscribers immediately — no
      // 200ms trailing-debounce wait.
      source.setResults([row("p1", { name: "B" })]);
      fast.onModelChange("project");
      await new Promise((r) => setTimeout(r, 20));

      expect(emitted).toHaveLength(1);
      expect(emitted[0]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "B" },
      ]);
    });

    it("asks once for a burst of inserted rows, not once per row", async () => {
      const fast = new QuerySubscriptionManager(
        (socketId, event, data) => {
          emitted.push({ socketId, event, data });
        },
        { debounceMs: 30, maxWaitMs: 120 },
      );
      const tracked = createTrackedQuerySource("project", [row("p1")]);
      await fast.subscribe({ socketId: "s1", query: tracked.query });

      for (const id of ["p7", "p8", "p9", "p10"]) {
        fast.onModelChange("project", {
          table: "projects",
          op: "insert",
          id,
          changedFields: null,
        });
      }
      await new Promise((r) => setTimeout(r, 70));

      // The leading edge asks for the first; the rest go in one probe.
      expect(tracked.calls).toEqual({
        find: 1,
        first: [["p7"], ["p8", "p9", "p10"]],
      });
      expect(emitted).toEqual([]);
    });

    it("collapses a burst of onModelChange into a single re-eval", async () => {
      // Use realistic windows so we observe coalescing in practice.
      const fast = new QuerySubscriptionManager(
        (socketId, event, data) => {
          emitted.push({ socketId, event, data });
        },
        { debounceMs: 30, maxWaitMs: 120 },
      );

      source.setResults([row("p1", { name: "A" })]);
      await fast.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Eight rapid signals in a row — only ONE emission should
      // land, and it should reflect the FINAL state of the source.
      // (The leading edge flushes the first signal immediately; the
      // remaining seven coalesce into a trailing re-eval that finds
      // no further diff and emits nothing.)
      source.setResults([row("p1", { name: "A8" })]);
      for (let i = 0; i < 8; i++) fast.onModelChange("project");

      // Well after debounce window (30ms) but inside max-wait (120ms).
      await new Promise((r) => setTimeout(r, 70));

      expect(emitted).toHaveLength(1);
      expect(emitted[0]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "A8" },
      ]);
    });

    it("max-wait forces a re-eval during a sustained write storm", async () => {
      const fast = new QuerySubscriptionManager(
        (socketId, event, data) => {
          emitted.push({ socketId, event, data });
        },
        { debounceMs: 30, maxWaitMs: 80 },
      );

      source.setResults([row("p1", { name: "A" })]);
      await fast.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Push a new signal every 20ms so the debounce timer never gets
      // to fire. The max-wait ceiling has to break the deadlock.
      source.setResults([row("p1", { name: "A!" })]);
      const t0 = Date.now();
      const interval = setInterval(() => {
        fast.onModelChange("project");
      }, 20);

      // Wait long enough that the max-wait (80ms) must have fired but
      // less than enough for debounce alone to ever land.
      await new Promise((r) => setTimeout(r, 140));
      clearInterval(interval);
      const elapsed = Date.now() - t0;

      expect(emitted.length).toBeGreaterThanOrEqual(1);
      expect(emitted[0]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "A!" },
      ]);
      // Sanity — the first emission landed before we cleared.
      expect(elapsed).toBeLessThanOrEqual(160);
    });

    it("respects per-Model `realtime` override", async () => {
      // The default mock-query Proxy intercepts every prop including
      // `__modelClass`, so we can't just patch one in. Build a small
      // plain-object query that exposes the minimum surface the
      // manager needs PLUS a real `__modelClass.realtime`.
      let resultsFor = [row("p1", { name: "A" })];
      const buildQuery = (modelClass: { realtime?: any }) => {
        const q: any = {
          __modelType: "project",
          __modelClass: modelClass,
          find: async () =>
            resultsFor.map((r) => ({
              __data: r,
              sanitize: () => r,
            })),
          exec: () => ({
            sql: "SELECT * FROM projects WHERE realtime_override",
            bindings: [],
            toSQL: () => ({
              sql: "SELECT * FROM projects WHERE realtime_override",
              bindings: [],
            }),
          }),
          clone: () => q,
        };
        return q;
      };

      const ownEmitted: any[] = [];
      const m = new QuerySubscriptionManager(
        (socketId, event, data) => {
          ownEmitted.push({ socketId, event, data });
        },
        // Default windows are 25/100ms — Model.realtime overrides.
      );

      await m.subscribe({
        socketId: "s1",
        query: buildQuery({ realtime: { debounceMs: 200, maxWaitMs: 400 } }),
      });

      // Leading edge: the first signal of a window flushes
      // immediately, regardless of the override's debounce.
      resultsFor = [row("p1", { name: "B" })];
      m.onModelChange("project");
      await new Promise((r) => setTimeout(r, 20));
      expect(ownEmitted).toHaveLength(1);

      // A second signal INSIDE the window coalesces through the
      // override's trailing debounce (200ms) — under the default
      // 25ms debounce it would have fired well before 120ms.
      resultsFor = [row("p1", { name: "C" })];
      m.onModelChange("project");
      await new Promise((r) => setTimeout(r, 120));
      expect(ownEmitted).toHaveLength(1);

      // Wait through the override's debounce.
      await new Promise((r) => setTimeout(r, 200));
      expect(ownEmitted).toHaveLength(2);
      expect(ownEmitted[1]!.data.ops[0].patch).toEqual([
        { op: "replace", path: "/name", value: "C" },
      ]);
    });
  });

  // ── Force-refresh (drift poll) ────────────────────────────────────

  describe("force-refresh", () => {
    it("rebuilds the cached result and emits drift to all subscribers", async () => {
      // Set up two subscribers on the same query.
      source.setResults([row("p1", { name: "A" })]);
      const sub1 = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });
      await manager.subscribe({
        socketId: "s2",
        query: source.query("project"),
      });
      // Both sockets share one cache entry.
      expect(manager.stats.queries).toBe(1);

      // Simulate drift: an external write changes the row while the
      // LISTEN connection is unavailable. The cache still thinks p1 is "A".
      source.setResults([row("p1", { name: "A-drifted" })]);

      // s1 polls with force: true. The drift is detected, every
      // subscriber receives the update, and the response carries
      // the freshly-rebuilt items.
      const force = await manager.subscribe(
        { socketId: "s1", query: source.query("project") },
        { force: true },
      );

      expect(force.hash).toBe(sub1.hash);
      expect(force.items).toEqual([{ id: "p1", name: "A-drifted" }]);

      // Both sockets received a `query:{hash}` emission with the
      // drift op.
      const s1Emits = emitted.filter((e) => e.socketId === "s1");
      const s2Emits = emitted.filter((e) => e.socketId === "s2");
      expect(s1Emits).toHaveLength(1);
      expect(s2Emits).toHaveLength(1);
      expect(s1Emits[0]!.data.ops).toEqual([
        {
          op: "update",
          id: "p1",
          patch: [{ op: "replace", path: "/name", value: "A-drifted" }],
        },
      ]);
    });

    it("does nothing when force is false", async () => {
      source.setResults([row("p1", { name: "A" })]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Drift simulated but no force.
      source.setResults([row("p1", { name: "A-drifted" })]);
      const refetch = await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      // Stale cached items — no DB re-execution happened.
      expect(refetch.items).toEqual([{ id: "p1", name: "A" }]);
      expect(emitted).toHaveLength(0);
    });

    it("waits for an in-flight re-eval instead of racing it", async () => {
      // Gated find(): pauses inside the body while the gate is
      // closed so we can hold a re-eval mid-flight.
      let gateOpen = true;
      let findCalls = 0;
      const waiters: Array<() => void> = [];
      let results = [row("p1", { name: "A" })];

      const chain: any = new Proxy(
        {},
        {
          get(_t, prop: string) {
            if (prop === "__modelType") return "project";
            if (prop === "find") {
              return async () => {
                findCalls++;
                if (!gateOpen) {
                  await new Promise<void>((r) => waiters.push(r));
                }
                return results.map((r) => ({ __data: r, sanitize: () => r }));
              };
            }
            if (prop === "exec") {
              return () => ({ toSQL: () => ({ sql: "gated", bindings: [] }) });
            }
            if (prop === "clone") return () => chain;
            return (..._args: any[]) => chain;
          },
        },
      );

      await manager.subscribe({ socketId: "s1", query: chain });
      expect(findCalls).toBe(1);

      // A write lands; the (0ms-window) re-eval starts and pauses
      // inside the gated find().
      gateOpen = false;
      manager.onModelChange("project");
      await new Promise((r) => setTimeout(r, 1));
      expect(findCalls).toBe(2);

      // The drift poll arrives mid-re-eval. It must NOT launch a
      // concurrent find() on the same cached query — two concurrent
      // `_reeval`s would diff against (and swap) the same cached
      // result. It waits for the in-flight run, then runs a fresh
      // one: the in-flight read may predate the drift being polled.
      results = [row("p1", { name: "A-drifted" })];
      const forcePromise = manager.subscribe(
        { socketId: "s1", query: chain },
        { force: true },
      );
      await new Promise((r) => setTimeout(r, 5));
      expect(findCalls).toBe(2);

      gateOpen = true;
      waiters.shift()!();
      const force = await forcePromise;
      expect(findCalls).toBe(3);
      expect(force.items).toEqual([{ id: "p1", name: "A-drifted" }]);
    });

    it("bounds concurrent force re-evals with the reevalConcurrency cap", async () => {
      // Drift polls are timer-driven — every client fires one per
      // poll interval — so unlike the request-scoped initial load
      // they MUST honour the same semaphore as debounced re-evals.
      let gateOpen = true;
      let inFlight = 0;
      let peak = 0;
      const waiters: Array<() => void> = [];
      const source = createQuerySource([row("p1")]);

      const makeGatedQuery = (sql: string) => {
        const chain: any = new Proxy(
          {},
          {
            get(_t, prop: string) {
              if (prop === "__modelType") return "project";
              if (prop === "find") {
                return async () => {
                  inFlight++;
                  if (inFlight > peak) peak = inFlight;
                  if (!gateOpen) {
                    await new Promise<void>((r) => waiters.push(r));
                  }
                  inFlight--;
                  return source.query("project").find();
                };
              }
              if (prop === "exec") {
                return () => ({ toSQL: () => ({ sql, bindings: [] }) });
              }
              if (prop === "clone") return () => chain;
              return (..._args: any[]) => chain;
            },
          },
        );
        return chain;
      };

      const REEVAL_CAP = 2;
      const m = new QuerySubscriptionManager(() => {}, {
        debounceMs: 0,
        maxWaitMs: 0,
        reevalConcurrency: REEVAL_CAP,
      });

      const N = 6;
      const queries = Array.from({ length: N }, (_, i) =>
        makeGatedQuery(`sql_${i}`),
      );
      for (const query of queries) {
        await m.subscribe({ socketId: "s1", query });
      }

      gateOpen = false;
      peak = 0;
      const polls = queries.map((query) =>
        m.subscribe({ socketId: "s1", query }, { force: true }),
      );
      await new Promise((r) => setTimeout(r, 5));
      expect(peak).toBe(REEVAL_CAP);

      while (waiters.length > 0) {
        waiters.shift()!();
        await new Promise((r) => setTimeout(r, 1));
        expect(peak).toBeLessThanOrEqual(REEVAL_CAP);
      }
      await Promise.all(polls);
      expect(m.reevalInFlight).toBe(0);
    });
  });

  // ── Stats ──────────────────────────────────────────────────────────

  describe("stats", () => {
    it("should track query/subscriber/socket counts", async () => {
      expect(manager.stats).toEqual({
        queries: 0,
        subscribers: 0,
        sockets: 0,
      });

      source.setResults([row("p1")]);
      await manager.subscribe({
        socketId: "s1",
        query: source.query("project"),
      });

      expect(manager.stats).toEqual({
        queries: 1,
        subscribers: 1,
        sockets: 1,
      });

      await manager.subscribe({
        socketId: "s2",
        query: source.query("project"),
      });

      expect(manager.stats).toEqual({
        queries: 1,
        subscribers: 2,
        sockets: 2,
      });
    });
  });
});

describe("parsePositiveInteger", () => {
  it("accepts finite positive integers", () => {
    expect(parsePositiveInteger("8", "limit")).toBe(8);
    expect(parsePositiveInteger(12, "limit")).toBe(12);
  });

  it.each(["NaN", "Infinity", "1.5", "0", "-1"])(
    "rejects invalid safeguard value %s",
    (value) => {
      expect(() => parsePositiveInteger(value, "limit")).toThrow(
        "limit must be a finite positive integer",
      );
    },
  );
});

// ─── DOL-1047: concurrency cap + Socket.IO rooms ────────────────────────────
//
// Three new contracts pinned here:
//
//   1. Re-eval semaphore — a burst of scheduled refreshes across N
//      distinct cached queries does NOT launch N simultaneous DB
//      round-trips. The manager caps in-flight re-evals at
//      `reevalConcurrency` (default 8), so the worst-case pool load
//      from a write-storm stays bounded.
//
//   2. Socket.IO room broadcast — when the constructor is given an
//      `emitToRoom` callback (and `joinRoom`/`leaveRoom`), every
//      subscriber for a given cached query joins `query:${hash}` and
//      re-eval emits ONCE via the room instead of N×emitToSocket.
//
//   3. Per-row clone — `jsonClone` (JSON.parse(JSON.stringify(...)))
//      gets replaced with a single recursive walker that converts
//      Date → ISO string but skips the intermediate string
//      materialisation. Behavioural smoke: dates still come back as
//      ISO strings in the cached result.

describe("QuerySubscriptionManager — re-eval concurrency cap (DOL-1047)", () => {
  it("limits concurrent in-flight re-evals to `reevalConcurrency`", async () => {
    const source = createQuerySource([row("p1")]);

    // Gated `find()` — pauses inside the body until we explicitly
    // release it, recording its in-flight contribution while paused.
    // The first `find()` per query runs during `subscribe`'s initial
    // load and is released immediately so the subscribe loop can
    // make progress; subsequent `find()`s are the re-eval bodies
    // whose concurrency we want to observe.
    let gateOpen = true;
    let inFlight = 0;
    let peak = 0;
    const waiters: Array<() => void> = [];

    const makeGatedQuery = (sql: string) => {
      const chain: any = new Proxy(
        {},
        {
          get(_t, prop: string) {
            if (prop === "__modelType") return "project";
            if (prop === "find") {
              return async () => {
                inFlight++;
                if (inFlight > peak) peak = inFlight;
                if (!gateOpen) {
                  await new Promise<void>((resolve) =>
                    waiters.push(resolve),
                  );
                }
                inFlight--;
                return source.query("project").find();
              };
            }
            if (prop === "exec") {
              return () => ({ toSQL: () => ({ sql, bindings: [] }) });
            }
            if (prop === "clone") return () => chain;
            return (..._args: any[]) => chain;
          },
        },
      );
      return chain;
    };

    const REEVAL_CAP = 3;
    const m = new QuerySubscriptionManager(() => {}, {
      debounceMs: 0,
      maxWaitMs: 0,
      reevalConcurrency: REEVAL_CAP,
    });

    // Phase 1 — subscribe N queries with the gate OPEN so the
    // initial `_execQuery` returns immediately.
    const N = 12;
    for (let i = 0; i < N; i++) {
      await m.subscribe({ socketId: "s1", query: makeGatedQuery(`sql_${i}`) });
    }
    expect(peak).toBe(1); // sanity — initial loads ran one at a time

    // Phase 2 — close the gate, reset stats, trigger a re-eval burst.
    gateOpen = false;
    peak = 0;
    m.onModelChange("project");
    await new Promise((r) => setTimeout(r, 5));

    // With cap=REEVAL_CAP, at most REEVAL_CAP `_execQuery` bodies
    // should be paused-and-waiting in the gate at the same time.
    expect(peak).toBe(REEVAL_CAP);
    expect(m.reevalInFlight).toBe(REEVAL_CAP);

    // Drain the waiters in chunks and verify the semaphore lets the
    // next batch in as old ones finish — never exceeding the cap.
    while (waiters.length > 0) {
      const next = waiters.shift()!;
      next();
      await new Promise((r) => setTimeout(r, 1));
      expect(peak).toBeLessThanOrEqual(REEVAL_CAP);
    }
  });
});

describe("QuerySubscriptionManager — Socket.IO room broadcast (DOL-1047)", () => {
  it("when emitToRoom is provided, emits ONCE per cached query (not per-subscriber)", async () => {
    const source = createQuerySource([row("p1", { name: "first" })]);
    const perSocket: Array<{ socketId: string; event: string }> = [];
    const perRoom: Array<{ room: string; event: string; data: any }> = [];
    const joins: Array<{ socketId: string; room: string }> = [];
    const leaves: Array<{ socketId: string; room: string }> = [];

    const m = new QuerySubscriptionManager(
      {
        emitToSocket: (socketId, event) => {
          perSocket.push({ socketId, event });
        },
        emitToRoom: (room, event, data) => {
          perRoom.push({ room, event, data });
        },
        joinRoom: (socketId, room) => {
          joins.push({ socketId, room });
        },
        leaveRoom: (socketId, room) => {
          leaves.push({ socketId, room });
        },
      },
      { debounceMs: 0, maxWaitMs: 0 },
    );

    const sub1 = await m.subscribe({
      socketId: "s1",
      query: source.query("project"),
    });
    await m.subscribe({
      socketId: "s2",
      query: source.query("project"),
    });
    await m.subscribe({
      socketId: "s3",
      query: source.query("project"),
    });

    // Joining the room is done at subscribe-time so the manager
    // doesn't need a socket reference when it later broadcasts.
    expect(joins).toEqual([
      { socketId: "s1", room: `query:${sub1.hash}` },
      { socketId: "s2", room: `query:${sub1.hash}` },
      { socketId: "s3", room: `query:${sub1.hash}` },
    ]);

    // Trigger a re-eval that changes the data.
    source.setResults([row("p1", { name: "second" })]);
    m.onModelChange("project");
    await new Promise((r) => setTimeout(r, 10));

    // Single room broadcast — not N per-socket emits.
    expect(perRoom).toHaveLength(1);
    expect(perRoom[0]!.room).toBe(`query:${sub1.hash}`);
    expect(perRoom[0]!.event).toBe(`query:${sub1.hash}`);
    expect(perSocket).toHaveLength(0);

    // Unsubscribe must mirror the join with a leave.
    m.unsubscribe("s2", sub1.hash);
    expect(leaves).toContainEqual({
      socketId: "s2",
      room: `query:${sub1.hash}`,
    });
  });

  it("falls back to per-socket emit when only the legacy emitToSocket callback is provided", async () => {
    const source = createQuerySource([row("p1", { name: "first" })]);
    const perSocket: Array<{ socketId: string; event: string }> = [];

    const m = new QuerySubscriptionManager(
      (socketId, event) => {
        perSocket.push({ socketId, event });
      },
      { debounceMs: 0, maxWaitMs: 0 },
    );

    const sub = await m.subscribe({
      socketId: "s1",
      query: source.query("project"),
    });
    await m.subscribe({
      socketId: "s2",
      query: source.query("project"),
    });

    source.setResults([row("p1", { name: "second" })]);
    m.onModelChange("project");
    await new Promise((r) => setTimeout(r, 10));

    // Backward-compat path: one emit per subscriber.
    expect(perSocket).toEqual([
      { socketId: "s1", event: `query:${sub.hash}` },
      { socketId: "s2", event: `query:${sub.hash}` },
    ]);
  });
});

describe("QuerySubscriptionManager — Date safety on re-eval clone (DOL-1047)", () => {
  it("preserves Date → ISO string coercion on rows after re-eval", async () => {
    const source = createQuerySource([
      row("p1", {
        name: "first",
        updatedAt: new Date("2024-01-01T00:00:00Z"),
      }),
    ]);
    const m = new QuerySubscriptionManager(
      () => {},
      { debounceMs: 0, maxWaitMs: 0 },
    );

    const sub = await m.subscribe({
      socketId: "s1",
      query: source.query("project"),
    });
    // The cached result must hold ISO strings, not Date instances —
    // matches the contract `jsonClone` (now `dateSafeClone`) gives.
    expect(sub.items[0]!.updatedAt).toBe("2024-01-01T00:00:00.000Z");
    expect(typeof sub.items[0]!.updatedAt).toBe("string");
  });
});

describe("QuerySubscriptionManager — a change reaches only the lists it can change", () => {
  let emitted: Array<{ socketId: string; event: string; data: any }>;
  let manager: QuerySubscriptionManager;

  beforeEach(() => {
    emitted = [];
    manager = new QuerySubscriptionManager(
      (socketId, event, data) => {
        emitted.push({ socketId, event, data });
      },
      { debounceMs: 0, maxWaitMs: 0 },
    );
  });

  /** The stored rows `readRowsOnWrite` answers from, and every read's ids. */
  function storedRows(rows: Record<string, Record<string, unknown>>) {
    const asked: string[][] = [];
    return {
      asked,
      rows,
      adapter: {
        readRowsOnWrite: async (_type: string, ids: string[]) => {
          asked.push(ids);
          return new Map(
            ids.filter((id) => rows[id]).map((id) => [id, rows[id]!]),
          );
        },
      },
    };
  }

  const opsTo = (socketId: string) =>
    emitted
      .filter((entry) => entry.socketId === socketId)
      .flatMap((entry) => entry.data.ops);

  it("a change to one tenant's row reads nothing for a list pinned to another tenant", async () => {
    const stored = storedRows({ t1: { id: "t1", org: "a", title: "new" } });
    const inA = createTrackedQuerySource("task", [row("t1", { org: "a", title: "old" })], {
      adapter: stored.adapter,
      sql: "SELECT * FROM tasks WHERE org = 'a'",
    });
    const inB = createTrackedQuerySource("task", [row("t7", { org: "b" })], {
      adapter: stored.adapter,
      sql: "SELECT * FROM tasks WHERE org = 'b'",
    });
    await manager.subscribe({ socketId: "a1", query: inA.query, tenant: "a" });
    await manager.subscribe({ socketId: "b1", query: inB.query, tenant: "b" });
    inA.setResults([row("t1", { org: "a", title: "new" })]);

    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t1",
      changedFields: ["title"],
      tenants: ["a"],
    });
    manager.onModelChange("task", {
      table: "tasks",
      op: "insert",
      id: "t2",
      changedFields: [],
      tenants: ["a"],
    });
    await tick();

    expect(inB.calls).toEqual({ find: 1, first: [] });
    expect(opsTo("a1")).toEqual([
      {
        op: "update",
        id: "t1",
        patch: [{ op: "replace", path: "/title", value: "new" }],
      },
    ]);
    expect(opsTo("b1")).toEqual([]);
  });

  it("a row moved to another tenant leaves the old tenant's list and joins the new one's", async () => {
    const stored = storedRows({ r1: { id: "r1", org: "b" } });
    const inA = createTrackedQuerySource("inbound-result", [row("r1", { org: "a" })], {
      adapter: stored.adapter,
      sql: "SELECT * FROM inbound-results WHERE org = 'a'",
    });
    const inB = createTrackedQuerySource("inbound-result", [], {
      adapter: stored.adapter,
      sql: "SELECT * FROM inbound-results WHERE org = 'b'",
    });
    await manager.subscribe({ socketId: "a1", query: inA.query, tenant: "a" });
    await manager.subscribe({ socketId: "b1", query: inB.query, tenant: "b" });
    inA.setResults([]);
    inB.setResults([row("r1", { org: "b" })]);

    manager.onModelChange("inbound-result", {
      table: "inbound-results",
      op: "update",
      id: "r1",
      changedFields: ["org"],
      tenants: ["b", "a"],
    });
    await tick();

    expect(opsTo("a1")).toEqual([{ op: "remove", id: "r1" }]);
    expect(opsTo("b1")).toEqual([
      { op: "add", id: "r1", data: { id: "r1", org: "b" } },
    ]);
  });

  it("a list pinned to no tenant hears every tenant, and a change that names none reaches every list", async () => {
    const stored = storedRows({
      t3: { id: "t3", org: "b" },
      t4: { id: "t4", org: "b" },
    });
    const staff = createTrackedQuerySource("task", [], {
      adapter: stored.adapter,
      sql: "SELECT * FROM tasks",
    });
    const inA = createTrackedQuerySource("task", [], {
      adapter: stored.adapter,
      sql: "SELECT * FROM tasks WHERE org = 'a'",
    });
    await manager.subscribe({ socketId: "staff", query: staff.query });
    await manager.subscribe({ socketId: "a1", query: inA.query, tenant: "a" });

    manager.onModelChange("task", {
      table: "tasks",
      op: "insert",
      id: "t3",
      changedFields: [],
      tenants: ["b"],
    });
    await tick();
    // An insert is probed on each list it reaches.
    expect({ staff: staff.calls.first, inA: inA.calls.first }).toEqual({
      staff: [["t3"]],
      inA: [],
    });

    // A trigger from before tenants, or a table with no tenant column.
    manager.onModelChange("task", {
      table: "tasks",
      op: "insert",
      id: "t4",
      changedFields: [],
    });
    await tick();
    expect({ staff: staff.calls.first, inA: inA.calls.first }).toEqual({
      staff: [["t3"], ["t4"]],
      inA: [["t4"]],
    });
  });

  it("one read of a changed row serves every list, and a list whose own steps reject it is not read", async () => {
    const stored = storedRows({
      t9: { id: "t9", patient: "p3", status: "open" },
      t1: { id: "t1", patient: "p1", status: "done" },
    });
    const list = (sql: string) =>
      createTrackedQuerySource("task", [], { adapter: stored.adapter, sql });
    const forP1 = list("p1");
    const forP2 = list("p2");
    const open = list("open");
    await manager.subscribe({
      socketId: "s1",
      query: forP1.query,
      tenant: "a",
      steps: [{ method: "where", args: ["patient", "p1"] }],
    });
    await manager.subscribe({
      socketId: "s2",
      query: forP2.query,
      tenant: "a",
      steps: [{ method: "where", args: ["patient", "p2"] }],
    });
    await manager.subscribe({
      socketId: "s3",
      query: open.query,
      tenant: "a",
      steps: [{ method: "whereIn", args: ["status", ["open", "waiting"]] }],
    });

    // Another patient's new task, still open.
    manager.onModelChange("task", {
      table: "tasks",
      op: "insert",
      id: "t9",
      changedFields: [],
    });
    await tick();
    expect(stored.asked).toEqual([["t9"]]);
    expect([forP1.calls, forP2.calls, open.calls]).toEqual([
      { find: 1, first: [] },
      { find: 1, first: [] },
      { find: 1, first: [["t9"]] },
    ]);

    // Patient 1's task closed: only patient 1's list could show it now.
    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t1",
      changedFields: ["status"],
    });
    // Gone before anyone held it: nothing to read.
    manager.onModelChange("task", {
      table: "tasks",
      op: "delete",
      id: "t8",
      changedFields: [],
    });
    await tick();
    expect(stored.asked).toEqual([["t9"], ["t1"]]);
    expect([forP1.calls, forP2.calls, open.calls]).toEqual([
      { find: 1, first: [["t1"]] },
      { find: 1, first: [] },
      { find: 1, first: [["t9"]] },
    ]);
  });

  it("a list holding a row its own steps now reject drops it", async () => {
    const stored = storedRows({ t1: { id: "t1", status: "done" } });
    const open = createTrackedQuerySource("task", [row("t1", { status: "open" })], {
      adapter: stored.adapter,
      sql: "open",
    });
    await manager.subscribe({
      socketId: "s1",
      query: open.query,
      tenant: "a",
      steps: [{ method: "where", args: ["status", "open"] }],
    });
    open.setResults([]);

    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t1",
      changedFields: ["status"],
    });
    await tick();

    expect(opsTo("s1")).toEqual([{ op: "remove", id: "t1" }]);
  });

  it("a later page re-runs when a row it never held changes, since that row may have left an earlier page", async () => {
    const stored = storedRows({ t5: { id: "t5", status: "done" } });
    const page2 = createTrackedQuerySource("task", [row("t30", { status: "open" })], {
      adapter: stored.adapter,
      sql: "open, page 2",
    });
    await manager.subscribe({
      socketId: "s1",
      query: page2.query,
      tenant: "a",
      steps: [
        { method: "where", args: ["status", "open"] },
        { method: "orderBy", args: ["createdAt", "desc"] },
        { method: "offset", args: [25] },
      ],
    });
    page2.setResults([row("t31", { status: "open" })]);

    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t5",
      changedFields: ["status"],
    });
    await tick();

    expect(stored.asked).toEqual([]);
    expect(page2.calls.find).toBe(2);
  });

  it("a list's steps rule out only what Postgres would compare the same way", async () => {
    const stored = storedRows({
      r1: {
        id: "r1",
        patient: null,
        value: "positive",
        pageFrom: "1.0",
        deletedAt: new Date(0),
      },
    });
    const schema = {
      patient: { kind: "ref", target: {} },
      value: "json",
      pageFrom: "number",
      deletedAt: "datetime",
    };
    const lists = {
      // Every table's id, which the model's schema leaves out.
      byId: [{ method: "where", args: ["id", "r9"] }],
      someIds: [{ method: "whereIn", args: ["id", ["r8", "r9"]] }],
      notDeleted: [{ method: "where", args: [{ deletedAt: null }] }],
      // A stored NULL equals no patient.
      patient: [{ method: "where", args: ["patient", "p1"] }],
      // A json string is compared as json text by Postgres.
      json: [{ method: "where", args: ["value", '"positive"'] }],
      // A numeric column reads back as text; 1 = '1.0' in Postgres.
      numeric: [{ method: "where", args: ["pageFrom", 1] }],
      numericText: [{ method: "where", args: ["pageFrom", "1"] }],
    };
    const sources = Object.fromEntries(
      Object.keys(lists).map((name) => [
        name,
        createTrackedQuerySource("inbound-result", [], {
          adapter: stored.adapter,
          sql: name,
          schema,
        }),
      ]),
    );
    for (const [name, steps] of Object.entries(lists)) {
      await manager.subscribe({
        socketId: name,
        query: sources[name]!.query,
        tenant: "a",
        steps,
      });
    }

    manager.onModelChange("inbound-result", {
      table: "inbound-results",
      op: "insert",
      id: "r1",
      changedFields: [],
    });
    await tick();

    expect(stored.asked).toEqual([["r1"]]);
    expect(
      Object.fromEntries(
        Object.entries(sources).map(([name, source]) => [
          name,
          source.calls.first.length,
        ]),
      ),
    ).toEqual({
      byId: 0,
      someIds: 0,
      notDeleted: 0,
      patient: 0,
      json: 1,
      numeric: 1,
      numericText: 1,
    });
  });

  it("a list with an orWhere is never ruled out in memory", async () => {
    const stored = storedRows({ t2: { id: "t2", status: "waiting" } });
    const list = createTrackedQuerySource("task", [], {
      adapter: stored.adapter,
      sql: "open or waiting",
    });
    await manager.subscribe({
      socketId: "s1",
      query: list.query,
      tenant: "a",
      steps: [
        { method: "where", args: ["status", "open"] },
        { method: "orWhere", args: ["status", "waiting"] },
      ],
    });
    list.setResults([row("t2", { status: "waiting" })]);

    manager.onModelChange("task", {
      table: "tasks",
      op: "insert",
      id: "t2",
      changedFields: [],
    });
    await tick();

    expect(opsTo("s1")).toEqual([
      { op: "add", id: "t2", data: { id: "t2", status: "waiting" } },
    ]);
  });

  it("a list mid re-run hears a change its steps reject, since the re-run may have read the row before it", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const stored = storedRows({ t1: { id: "t1", patient: "p1" } });
    const forP1 = createTrackedQuerySource("task", [], {
      adapter: stored.adapter,
      sql: "p1",
      holdFind: (n) => (n === 2 ? gate : undefined),
    });
    await manager.subscribe({
      socketId: "s1",
      query: forP1.query,
      tenant: "a",
      steps: [{ method: "where", args: ["patient", "p1"] }],
    });

    // The re-run for the new task reads it as patient 1's, then waits.
    forP1.setResults([row("t1", { patient: "p1" })]);
    manager.onModelChange("task", {
      table: "tasks",
      op: "insert",
      id: "t1",
      changedFields: [],
    });
    await tick();

    // The task moves to patient 2 before that re-run lands.
    stored.rows.t1 = { id: "t1", patient: "p2" };
    forP1.setResults([]);
    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t1",
      changedFields: ["patient"],
    });
    await tick();
    release();
    await tick();
    await tick();

    expect(opsTo("s1").at(-1)).toEqual({ op: "remove", id: "t1" });
  });

  it("a change to a table a list's scope reads re-runs that tenant's lists, with no change to their own rows", async () => {
    // A staff member taken out of a team keeps its thread open; no message
    // is sent, and the team's own change takes the thread away.
    const list = (rows: Record<string, any>[], sql: string) =>
      createTrackedQuerySource("staff-message", rows, { sql });
    const inA = list([row("m1", { org: "a", thread: "team:t1" })], "a");
    const inB = list([row("m7", { org: "b", thread: "team:t1" })], "b");
    const undeclared = list([row("m1", { org: "a", thread: "team:t1" })], "a, undeclared");
    await manager.subscribe({ socketId: "a1", query: inA.query, tenant: "a", reads: ["teams"] });
    await manager.subscribe({ socketId: "b1", query: inB.query, tenant: "b", reads: ["teams"] });
    await manager.subscribe({ socketId: "a2", query: undeclared.query, tenant: "a" });
    inA.setResults([]);

    manager.onModelChange("team", {
      table: "teams",
      op: "update",
      id: "t1",
      changedFields: ["members"],
      tenants: ["a"],
    });
    await tick();
    expect([inA.calls.find, inB.calls.find, undeclared.calls.find]).toEqual([2, 1, 1]);
    expect(opsTo("a1")).toEqual([{ op: "remove", id: "m1" }]);

    // A change that names no tenant re-runs every tenant's lists that read the table.
    manager.onModelChange("team", {
      table: "teams",
      op: "delete",
      id: "t1",
      changedFields: [],
    });
    await tick();
    expect([inA.calls.find, inB.calls.find, undeclared.calls.find]).toEqual([3, 2, 1]);

    // Nor does a row of it that has no tenant: it may still decide any
    // tenant's rows.
    manager.onModelChange("team", {
      table: "teams",
      op: "update",
      id: "t2",
      changedFields: ["members"],
      tenants: [],
    });
    await tick();
    expect([inA.calls.find, inB.calls.find, undeclared.calls.find]).toEqual([4, 3, 1]);

    // Nor one whose tenant is empty.
    manager.onModelChange("team", {
      table: "teams",
      op: "update",
      id: "t3",
      changedFields: ["members"],
      tenants: [""],
    });
    await tick();
    expect([inA.calls.find, inB.calls.find, undeclared.calls.find]).toEqual([5, 4, 1]);
  });

  it("a list that reads a table by column re-runs only for a change that may touch it", async () => {
    // Staff files read `patients."userId"` alone; a patient's other edits
    // leave the list as it is.
    const files = createTrackedQuerySource("file", [row("f1", { org: "a" })], { sql: "files" });
    await manager.subscribe({ socketId: "f1", query: files.query, tenant: "a", reads: ["patients.userId"] });
    const patient = (changedFields: string[]): Change => ({
      table: "patients",
      op: "update",
      id: "p1",
      changedFields,
      tenants: ["a"],
    });

    manager.onModelChange("patient", patient(["name", "updatedAt"]));
    await tick();
    expect(files.calls.find).toBe(1);

    manager.onModelChange("patient", patient(["userId"]));
    await tick();
    expect(files.calls.find).toBe(2);
  });

  it("a list whose scope reads its own table re-runs once for a change to it", async () => {
    // A recipe shown because another recipe row says so reads its own table.
    const recipes = createTrackedQuerySource("recipe", [row("r1", { org: "a" })], {
      sql: "recipes",
    });
    await manager.subscribe({ socketId: "r1", query: recipes.query, tenant: "a", reads: ["recipes"] });

    manager.onModelChange("recipe", {
      table: "recipes",
      op: "update",
      id: "r9",
      changedFields: ["browsable"],
      tenants: ["a"],
    });
    await tick();
    expect(recipes.calls.find).toBe(2);

    // A row of it with no tenant reaches the list through what it reads.
    manager.onModelChange("recipe", {
      table: "recipes",
      op: "update",
      id: "r8",
      changedFields: ["browsable"],
      tenants: [],
    });
    await tick();
    expect(recipes.calls.find).toBe(3);
  });

  it("a change to a table the model's sanitize reads re-runs its lists", async () => {
    const meals = createTrackedQuerySource("meal", [row("n1", { photo: "signed" })], {
      sql: "meals",
      realtime: { reads: ["folders"] },
    });
    await manager.subscribe({ socketId: "s1", query: meals.query, tenant: "a" });
    meals.setResults([row("n1", { photo: "" })]);

    manager.onModelChange("folder", {
      table: "folders",
      op: "update",
      id: "f1",
      changedFields: ["visibility"],
      tenants: ["a"],
    });
    await tick();

    expect(opsTo("s1")).toEqual([
      { op: "update", id: "n1", patch: [{ op: "replace", path: "/photo", value: "" }] },
    ]);
  });

  it("a list opening while a table its scope reads changes reads again", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    let finds = 0;
    const query: any = {
      __modelType: "staff-message",
      exec: () => ({ toSQL: () => ({ sql: "opening", bindings: [] }) }),
      clone: () => query,
      find: async () => {
        const n = ++finds;
        if (n === 1) await gate;
        return n === 1 ? [{ sanitize: () => row("m1") }] : [];
      },
    };
    const subscribing = manager.subscribe({
      socketId: "a1",
      query,
      tenant: "a",
      reads: ["teams"],
    });
    await Promise.resolve();
    manager.onModelChange("team", {
      table: "teams",
      op: "update",
      id: "t1",
      changedFields: ["members"],
      tenants: ["a"],
    });
    release();
    await expect(subscribing).resolves.toMatchObject({ items: [] });
    expect(finds).toBe(2);
  });

  it("a list opening while another tenant's row changes reads once, and twice for its own tenant's", async () => {
    const opening = (title: (n: number) => string) => {
      let release!: () => void;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      let finds = 0;
      const query: any = {
        __modelType: "task",
        exec: () => ({ toSQL: () => ({ sql: `opening ${Math.random()}`, bindings: [] }) }),
        clone: () => query,
        find: async () => {
          const n = ++finds;
          const result = row("t1", { title: title(n) });
          if (n === 1) await gate;
          return [{ sanitize: () => result }];
        },
      };
      return { query, release: () => release(), finds: () => finds };
    };

    const quiet = opening(() => "steady");
    const subscribing = manager.subscribe({ socketId: "b1", query: quiet.query, tenant: "b" });
    await Promise.resolve();
    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t9",
      changedFields: ["title"],
      tenants: ["a"],
    });
    // A row filed from the tenant-less triage queue to another tenant.
    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t8",
      changedFields: ["org"],
      tenants: ["a", ""],
    });
    quiet.release();
    await expect(subscribing).resolves.toMatchObject({ items: [row("t1", { title: "steady" })] });
    expect(quiet.finds()).toBe(1);

    const busy = opening((n) => (n === 1 ? "before" : "after"));
    const subscribingBusy = manager.subscribe({ socketId: "b2", query: busy.query, tenant: "b" });
    await Promise.resolve();
    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t1",
      changedFields: ["title"],
      tenants: ["b"],
    });
    busy.release();
    await expect(subscribingBusy).resolves.toMatchObject({ items: [row("t1", { title: "after" })] });
    expect(busy.finds()).toBe(2);
  });

  it("a row the read cannot reach is checked by every list's own scoped read", async () => {
    const lists = ["p1", "p2"].map((patient) =>
      createTrackedQuerySource("task", [], {
        adapter: {
          readRowsOnWrite: async () => {
            throw new Error("connection reset");
          },
        },
        sql: patient,
      }),
    );
    for (const [i, list] of lists.entries()) {
      await manager.subscribe({
        socketId: `s${i}`,
        query: list.query,
        tenant: "a",
        steps: [{ method: "where", args: ["patient", `p${i + 1}`] }],
      });
    }

    manager.onModelChange("task", {
      table: "tasks",
      op: "update",
      id: "t5",
      changedFields: ["status"],
    });
    await tick();

    expect(lists.map((list) => list.calls)).toEqual([
      { find: 1, first: [["t5"]] },
      { find: 1, first: [["t5"]] },
    ]);
  });
});

describe("QuerySubscriptionManager, reads in batches", () => {
  let emitted: Array<{ socketId: string; event: string; data: any }>;
  let manager: QuerySubscriptionManager;

  beforeEach(() => {
    emitted = [];
    manager = new QuerySubscriptionManager(
      (socketId, event, data) => {
        emitted.push({ socketId, event, data });
      },
      { debounceMs: 0, maxWaitMs: 0 },
    );
  });

  const update = (id: string, changedFields = ["status"]): Change => ({
    table: "tasks",
    op: "update",
    id,
    changedFields,
  });

  it("rows that change together are read in one query for every list that might hold them", async () => {
    const asked: string[][] = [];
    // Another patient's tasks: both lists rule every one out on that read.
    const stored: Record<string, Record<string, unknown>> = {
      t1: { id: "t1", patient: "p3", status: "open" },
      t2: { id: "t2", patient: "p3", status: "open" },
      t3: { id: "t3", patient: "p4", status: "open" },
    };
    const adapter = {
      readRowsOnWrite: async (_type: string, ids: string[]) => {
        asked.push(ids);
        return new Map(ids.map((id) => [id, stored[id]!]));
      },
    };
    const lists = ["p1", "p2"].map((patient) =>
      createTrackedQuerySource("task", [], { adapter, sql: patient }),
    );
    for (const [i, list] of lists.entries()) {
      await manager.subscribe({
        socketId: `s${i}`,
        query: list.query,
        tenant: "a",
        steps: [{ method: "where", args: ["patient", `p${i + 1}`] }],
      });
    }

    for (const id of ["t1", "t2", "t3"]) manager.onModelChange("task", update(id));
    await tick();

    expect(asked).toEqual([["t1", "t2", "t3"]]);
    expect(lists.map((list) => list.calls)).toEqual([
      { find: 1, first: [] },
      { find: 1, first: [] },
    ]);
  });

  it("the rows waiting behind a refresh are read in one query", async () => {
    const tracked = createTrackedQuerySource("task", [
      row("t1", { status: "open" }),
      row("t2", { status: "open" }),
      row("t3", { status: "open" }),
    ]);
    await manager.subscribe({ socketId: "s1", query: tracked.query });
    tracked.setResults([
      row("t1", { status: "done" }),
      row("t2", { status: "waiting" }),
      row("t3", { status: "open" }),
    ]);

    // The first change starts a refresh; the two behind it wait for it.
    manager.onModelChange("task", update("t1"));
    manager.onModelChange("task", update("t2"));
    manager.onModelChange("task", update("t3"));
    await tick();

    expect(tracked.calls).toEqual({ find: 1, first: [["t1"], ["t2", "t3"]] });
    expect(emitted.map((entry) => entry.data)).toEqual([
      { ops: [{ op: "update", id: "t1", patch: [{ op: "replace", path: "/status", value: "done" }] }] },
      { ops: [{ op: "update", id: "t2", patch: [{ op: "replace", path: "/status", value: "waiting" }] }] },
    ]);
  });

  it("a first read under its limit with no offset is whole and is not counted", async () => {
    let counts = 0;
    const adapter = {
      executeSubscriptionCount: async () => {
        counts++;
        return 40;
      },
    };
    const open = (sql: string, limit: number, results = [row("t1"), row("t2")]) => {
      const list = createTrackedQuerySource("task", results, { adapter, sql, limit });
      return { query: list.query, count: list.query };
    };
    const totals: Array<number | undefined> = [];
    const read = async (socketId: string, list: ReturnType<typeof open>) => {
      totals.push((await manager.subscribe({ socketId, ...list })).answer().totalCount);
      return counts;
    };

    const under = open("under", 25);
    expect(await read("s1", under)).toBe(0);
    // A list another screen already holds may lag the database, so it is counted.
    expect(await read("s2", under)).toBe(1);
    // A full page may have more rows behind it.
    expect(await read("s1", open("full", 2))).toBe(2);
    expect(await read("s1", open("paged OFFSET 25", 25, [row("t3")]))).toBe(3);
    expect(totals).toEqual([2, 40, 40, 40]);
  });

  it("a second subscribe from one socket to one list waits for the first", async () => {
    let counts = 0;
    let fail!: (err: Error) => void;
    const adapter = {
      executeSubscriptionCount: () => {
        counts++;
        // The first count fails after the second subscribe would have ended.
        return counts === 1
          ? new Promise<number>((_resolve, reject) => {
              fail = reject;
            })
          : Promise.resolve(3);
      },
    };
    const list = createTrackedQuerySource("task", [row("t1")], {
      adapter,
      sql: "held",
      limit: 1,
    });

    const first = manager.subscribe({ socketId: "s1", query: list.query, count: list.query });
    const second = manager.subscribe({ socketId: "s1", query: list.query, count: list.query });
    await tick();
    fail(new Error("connection reset"));

    await expect(first).rejects.toThrow("connection reset");
    expect((await second).answer()).toMatchObject({ totalCount: 3 });
    expect(manager.stats).toMatchObject({ queries: 1, subscribers: 1 });
  });

  it("a subscribe waiting its turn when the socket's session ends subscribes nothing", async () => {
    let counted!: (n: number) => void;
    let counts = 0;
    const adapter = {
      executeSubscriptionCount: () =>
        ++counts === 1
          ? new Promise<number>((resolve) => {
              counted = resolve;
            })
          : Promise.resolve(3),
    };
    const list = createTrackedQuerySource("task", [row("t1")], {
      adapter,
      sql: "held",
      limit: 1,
    });

    const first = manager.subscribe({ socketId: "s1", query: list.query, count: list.query });
    const second = manager.subscribe({ socketId: "s1", query: list.query, count: list.query });
    await tick();
    manager.unsubscribeAll("s1");
    counted(3);

    await expect(first).resolves.toMatchObject({ items: [] });
    await expect(second).resolves.toMatchObject({ items: [] });
    expect(manager.stats).toMatchObject({ queries: 0, subscribers: 0 });
  });

  it("a subscribe waiting its turn when the client closes the list subscribes nothing", async () => {
    let counted!: (n: number) => void;
    let counts = 0;
    const adapter = {
      executeSubscriptionCount: () =>
        ++counts === 1
          ? new Promise<number>((resolve) => {
              counted = resolve;
            })
          : Promise.resolve(3),
    };
    const list = createTrackedQuerySource("task", [row("t1")], {
      adapter,
      sql: "held",
      limit: 1,
    });
    const { hash } = await manager.subscribe({ socketId: "s0", query: list.query });

    const first = manager.subscribe({ socketId: "s1", query: list.query, count: list.query });
    const second = manager.subscribe({ socketId: "s1", query: list.query, count: list.query });
    await tick();
    manager.unsubscribe("s1", hash);
    counted(3);

    await expect(first).resolves.toMatchObject({ items: [] });
    await expect(second).resolves.toMatchObject({ items: [] });
    expect(manager.stats).toMatchObject({ queries: 1, subscribers: 1 });
  });

  it("a list that selects columns sends only those, with id, on its read and its refresh", async () => {
    const tracked = createTrackedQuerySource("task", [
      row("t1", { status: "open", patient: "p1", note: "private-ish" }),
    ]);
    const { items } = await manager.subscribe({
      socketId: "s1",
      query: tracked.query,
      columns: new Set(["id", "status", "patient"]),
    });
    tracked.setResults([
      row("t1", { status: "done", patient: "p1", note: "changed" }),
    ]);

    manager.onModelChange("task", update("t1", ["status", "note"]));
    await tick();

    expect(items).toEqual([{ id: "t1", status: "open", patient: "p1" }]);
    expect(emitted.map((entry) => entry.data.ops)).toEqual([
      [{ op: "update", id: "t1", patch: [{ op: "replace", path: "/status", value: "done" }] }],
    ]);
  });
});

describe("QuerySubscriptionManager, a failed re-eval is retried", () => {
  let emitted: Array<{ socketId: string; event: string; data: any }>;
  let manager: QuerySubscriptionManager;
  let rows: Record<string, any>[];
  let reads: number;
  let failing: boolean;

  const build = () =>
    makeMockQuery("project", () => {
      reads++;
      if (failing) throw new Error("read failed");
      return rows;
    });

  const subscribe = async () => {
    await manager.subscribe({ socketId: "s1", query: build() });
    reads = 0;
  };

  beforeEach(() => {
    vi.useFakeTimers();
    emitted = [];
    rows = [row("p1", { name: "A" })];
    reads = 0;
    failing = false;
    manager = new QuerySubscriptionManager(
      (socketId, event, data) => {
        emitted.push({ socketId, event, data });
      },
      { debounceMs: 0, maxWaitMs: 0 },
    );
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("re-reads after 2s and sends the corrected list with no new write", async () => {
    await subscribe();
    failing = true;
    rows = [row("p1", { name: "B" })];
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    expect(emitted).toHaveLength(0);

    failing = false;
    await vi.advanceTimersByTimeAsync(1999);
    expect(emitted).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(1);
    expect(emitted).toHaveLength(1);
    expect(emitted[0]!.data.ops[0].patch).toEqual([
      { op: "replace", path: "/name", value: "B" },
    ]);
  });

  it("retries at 2s, 4s and 8s and then stops", async () => {
    await subscribe();
    failing = true;
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(1);

    await vi.advanceTimersByTimeAsync(2000);
    expect(reads).toBe(2);
    await vi.advanceTimersByTimeAsync(3999);
    expect(reads).toBe(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(reads).toBe(3);
    await vi.advanceTimersByTimeAsync(7999);
    expect(reads).toBe(3);
    await vi.advanceTimersByTimeAsync(1);
    expect(reads).toBe(4);
    await vi.advanceTimersByTimeAsync(60000);
    expect(reads).toBe(4);
  });

  it("starts the schedule over after a success", async () => {
    await subscribe();
    failing = true;
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(2000);
    expect(reads).toBe(2);

    failing = false;
    await vi.advanceTimersByTimeAsync(4000);
    expect(reads).toBe(3);

    failing = true;
    reads = 0;
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(1);
    await vi.advanceTimersByTimeAsync(2000);
    expect(reads).toBe(2);
  });

  it("keeps one retry timer per list when a new write fails again", async () => {
    await subscribe();
    failing = true;
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(2);

    await vi.advanceTimersByTimeAsync(2000);
    expect(reads).toBe(2);
    await vi.advanceTimersByTimeAsync(2000);
    expect(reads).toBe(3);
  });

  it("does not read a list that was torn down before its retry", async () => {
    await subscribe();
    failing = true;
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(1);

    manager.unsubscribeAll("s1");
    await vi.advanceTimersByTimeAsync(60000);
    expect(reads).toBe(1);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("does not read a list that was replaced in the cache", async () => {
    await subscribe();
    failing = true;
    manager.onModelChange("project");
    await vi.advanceTimersByTimeAsync(0);
    expect(reads).toBe(1);

    const cache = (manager as any).queries as Map<string, unknown>;
    const [hash] = [...cache.keys()];
    cache.set(hash!, { ...(cache.get(hash!) as object) });
    await vi.advanceTimersByTimeAsync(60000);
    expect(reads).toBe(1);
  });
});

// ── Helper ───────────────────────────────────────────────────────────────────

/** Flush microtask queue so async _reeval completes */
function tick() {
  return new Promise((r) => setTimeout(r, 10));
}
