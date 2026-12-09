import { dateSafeClone } from "@parcae/model";
import { log } from "../log";
/**
 * QuerySubscriptionManager — server-side realtime query subscriptions.
 *
 * Clients subscribe to queries. On model changes, queries are re-evaluated,
 * diffed against cached results, and surgical add/remove/update ops are
 * emitted to subscribers.
 *
 * Update ops carry RFC 6902 JSON Patch arrays — only the changed fields are
 * sent over the wire, not the entire document.
 *
 * The emitted envelope is `{ ops, order? }`:
 *   - `ops` — `add` / `remove` / `update` ops (existing contract).
 *   - `order` — the new ordered id list, included whenever membership
 *     changed or the previous order differs from the new order. Lets
 *     ordered queries (`.orderBy(...)`) place freshly-added rows in
 *     the right slot client-side rather than appending to the end.
 *
 * Re-eval is debounced per-query — bursts of writes (e.g. a job
 * patching every block in a project) collapse into one re-eval per
 * `debounceMs` window, with a `maxWaitMs` ceiling so changes never
 * stall on a sustained write loop. Per-Model overrides via
 * `static realtime = { debounceMs, maxWaitMs }` on the Model class.
 *
 * Extracted from Dollhouse Studio's adapters/subscriptions.ts (308 lines).
 */

import { createHash } from "node:crypto";
import {
  orderEmissionDisabled,
  type QueryChain,
  type QueryStep,
} from "@parcae/model";
import fastJsonPatch from "fast-json-patch";
import type { Operation } from "fast-json-patch";
import type { ReadScope } from "./field-policy";
import { RefLoader } from "./ref-loader";
import {
  getWireRefId,
  hydrateExpansions,
  projectForWire,
  type ResolvedExpand,
} from "./hydrate-expansions";
import type { Change } from "./change-bus";
import {
  listPlan,
  routeChange,
  readChanged,
  tenantsReached,
  type ListPlan,
  type Route,
  type StoredRead,
} from "./change-router";

// ─── Types ───────────────────────────────────────────────────────────────────

type DiffOp =
  | { op: "add"; id: string; data: Record<string, any> }
  | { op: "remove"; id: string }
  | { op: "update"; id: string; patch: Operation[] };

type SanitizerUser = { id: string; [key: string]: unknown } | null;

/** Wire envelope sent on `query:{hash}`. */
export interface QueryEmitEnvelope {
  ops: DiffOp[];
  /** Ordered id list, present whenever membership/order changed. */
  order?: string[];
}

interface CachedQuery {
  hash: string;
  /** Invalidated before this cache identity is removed or replaced. */
  generation: number;
  modelType: string;
  query: QueryChain<any>;
  /** Request user used for model `sanitize(user)` during re-evals. */
  user: SanitizerUser;
  /**
   * Per-query ref expansions recorded by `.expand(...)`. Drives the
   * per-emit `hydrateExpansions` pass that inlines linked rows in
   * the cached result. Empty when the subscriber didn't ask for any
   * expansions — identical to the no-expand emit path.
   */
  expand: readonly ResolvedExpand[];
  /** The columns its `select` named, with `id`: each row it sends keeps only those. */
  columns: ReadonlySet<string> | null;
  /**
   * Iteration order of this Map IS the order rows came back from the
   * DB on the last re-eval (and therefore matches the orderBy spec
   * the query was built with). The client-side `applyOps` uses the
   * `order` field on the envelope to reorder; this map is the
   * server-side source of truth for that ordering.
   */
  result: Map<string, Record<string, any>>;
  subscribers: Set<string>;
  /**
   * Whether to emit the `order` field on the wire envelope. `false`
   * when the query carries `.orderBy(false)` — consumers don't
   * care about the ordered id list and we save bytes + spare the
    * client a `reorderByIds` pass.
   *
   * Always `true` for the first subscriber's `subscribe()` call; if
   * a later subscriber for the same hash opts out, we honour the
   * opt-out (one false poisons the channel). In practice the hash
   * is derived from the SQL the query produces, so two distinct
   * subscriptions with different `orderBy(false)` choices would
   * share a hash only if their other steps and SQL are identical
   * — and in that case the false-leaning preference is what every
   * caller actually wants.
   */
  emitOrder: boolean;
  /** What a change does to this list is decided on this (`change-router`). */
  plan: ListPlan;
  creationReconcile: Promise<void> | null;
  needsCreationReconcile: boolean;
  /** Coalescing state, lazily initialised on first onModelChange. */
  coalesce: {
    /** Trailing debounce — reset on each onModelChange. */
    debounceTimer: ReturnType<typeof setTimeout> | null;
    /** Max-wait ceiling — armed on first incoming change, never reset. */
    maxWaitTimer: ReturnType<typeof setTimeout> | null;
    retryTimer: ReturnType<typeof setTimeout> | null;
    retryCount: number;
    /**
     * The re-eval currently in flight, `null` when idle. Follow-up
     * changes set `needsFollowup`; the force path awaits it so a
     * drift poll can't race a debounced re-eval on the same query.
     */
    inFlight: Promise<void> | null;
    needsFollowup: boolean;
    /**
     * When the last re-eval started (ms epoch, 0 = never). Drives
     * the leading edge in `_schedule`: a signal arriving at least
     * `debounceMs` after the last run flushes immediately instead
     * of waiting out the trailing window.
     */
    lastRunAt: number;
    full: boolean;
    root: Map<string, Change>;
    expand: Map<string, { modelType: string; change: Change }>;
    /** Override window from `Model.realtime` or manager default. */
    debounceMs: number;
    maxWaitMs: number;
  };
}

interface SubscriptionOptions {
  socketId: string;
  query: QueryChain<any>;
  /** Request user used for model `sanitize(user)` during cache builds. */
  user?: SanitizerUser;
  /**
   * Per-query ref expansions recorded by `.expand(...)` on the
   * client. Subscriptions with different expand projections live as
   * distinct cached queries (the hash includes the projection key
   * via `expandHashKey`) so emits ship the right shape per
   * consumer. Empty → no expansions.
   */
  expand?: readonly ResolvedExpand[];
  /**
   * Raw client-sent steps. Used to detect `.orderBy(false)` so the
   * subscriptions manager skips order envelope emission for queries
   * whose consumers don't care about ordering.
   *
   * `undefined` means "use the default" (emit order whenever it
   * changes). Pass the original step list from `prepareClientQuery`
   * to honour an `orderBy(false)` opt-out.
   */
  steps?: QueryStep[];
  /** The tenant the read scope pinned the query to; null or absent for any. */
  tenant?: string | null;
  /** The other tables the read scope declared it reads (`readsTables`). */
  reads?: readonly string[];
  /** The columns its `select` named, with `id`; null or absent for every column. */
  columns?: ReadonlySet<string> | null;
  /**
   * The list's count, without limit or offset. Given, the answer carries
   * the total; a fresh first read under its limit with no offset is whole
   * and needs no count.
   */
  count?: QueryChain<any>;
}

export interface ListAnswer {
  items: Record<string, any>[];
  totalCount?: number;
}

export interface SubscribeResult {
  hash: string;
  items: Record<string, any>[];
  /**
   * The list's rows as of the call, with its total as counted. Call it
   * as the reply goes out: a frame the socket was sent before is in the
   * rows, and every later one reaches the socket after the reply. `items`
   * were read earlier and would put an older copy back over such a frame.
   * A client applies the reply before a later frame only when each message
   * is its own task, as a browser's or React Native's WebSocket delivers
   * it; long polling delivers a batch in one.
   */
  answer(): ListAnswer;
}

interface SubscribeExtraOptions {
  /**
   * Force the cached result to be rebuilt from the database. Used by
   * the client drift-poll path so an `__forceRefresh: true` request
   * reconciles any cache drift (e.g. a missed cross-process event)
   * for the polling client AND every other subscriber on the same
   * hash in a single re-eval cycle.
   */
  force?: boolean;
}

interface ManagerOptions {
  /** Default trailing-debounce window for re-eval, in ms. Default 25ms. */
  debounceMs?: number;
  /** Default max-wait ceiling for re-eval, in ms. Default 100ms. */
  maxWaitMs?: number;
  /**
   * Maximum concurrent `_reeval` operations across all cached queries.
   * Default 8. See `Semaphore` JSDoc for the rationale — a write-storm
   * on a hot table can schedule N distinct cached-query re-evals at
   * the same instant; without a cap, every one of them hits the DB
   * pool in parallel.
   *
   * Overridable at boot via the `PARCAE_REEVAL_CONCURRENCY` env var
   * (parsed by `createApp()` and passed in via this option).
   */
  reevalConcurrency?: number;
  /**
   * Per-socket distinct-subscription cap. See the
   * `DEFAULT_MAX_SUBSCRIPTIONS_PER_SOCKET` JSDoc below for the
   * rationale; the default (500) is sized to cover heavy SPA
   * navigation (every visited page leaves its useQuery subscriptions
   * warm for ~60s via the SDK's GC delay, so a user clicking through
   * ~50 detail pages with ~10 queries each in under a minute stays
   * under the cap). Apps with much heavier subscription footprints
   * can bump it higher; the cap is per-socket so the cost is bounded
   * by `(cap × concurrent sockets)`.
   *
   * Overridable at boot via the `PARCAE_MAX_SUBSCRIPTIONS_PER_SOCKET`
   * env var (parsed by `createApp()` and passed in via this option).
   */
  maxSubscriptionsPerSocket?: number;
}

/**
 * Socket.IO backend hooks. The legacy form passes just `emitToSocket`
 * and the manager fans out re-eval envelopes via a per-subscriber
 * loop (one `io.to(socketId).emit(...)` per subscriber, N for N
 * subscribers).
 *
 * The room-aware form also supplies `emitToRoom`,
 * `joinRoom`, and `leaveRoom`. Every subscriber for a given cached
 * query joins the Socket.IO room `query:${hash}` at subscribe-time,
 * so re-eval can broadcast ONCE via `io.to(room).emit(...)` regardless
 * of how many sockets are listening. Substantial savings at scale
 * (100 subscribers per query: 100 emits → 1).
 */
type EmitToSocket = (socketId: string, event: string, data: any) => void;
type EmitToRoom = (room: string, event: string, data: any) => void;
type JoinRoom = (socketId: string, room: string) => void;
type LeaveRoom = (socketId: string, room: string) => void;

interface IoBackend {
  emitToSocket: EmitToSocket;
  /** Optional room broadcast. When present, used in place of per-socket emits. */
  emitToRoom?: EmitToRoom;
  joinRoom?: JoinRoom;
  leaveRoom?: LeaveRoom;
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

function hashFrom(
  toSQL: { sql: string; bindings: any[] },
  expand: readonly ResolvedExpand[],
  user: SanitizerUser,
  tenant: string | null,
): string {
  // Expand projections are part of the cache key: a `.find()` with
  // and without `.expand("file")` returns different wire shapes and
  // must NOT share a cached subscription. Per-ref projection lists
  // are sorted so callers that vary argument order still collapse.
  const expandKey =
    expand.length === 0
      ? ""
      : expand
          .map((e) => {
            if (!e.projection) return e.refField;
            const fields = Array.from(e.projection).sort();
            return `${e.refField}.{${fields.join(",")}}`;
          })
          .sort()
          .join("|");
  const payload = stableStringify({
    sql: toSQL.sql,
    bindings: toSQL.bindings,
    expand: expandKey,
    user,
    ...(tenant === null ? {} : { tenant }),
  });
  return createHash("sha256").update(payload).digest("hex").slice(0, 16);
}

function stableStringify(value: unknown): string {
  return JSON.stringify(value, (_key, current: unknown) => {
    if (
      !current ||
      typeof current !== "object" ||
      Array.isArray(current)
    ) {
      return current;
    }
    return Object.fromEntries(
      Object.entries(current as Record<string, unknown>).sort(([a], [b]) =>
        a.localeCompare(b),
      ),
    );
  });
}

function mergeChange(previous: Change | undefined, next: Change): Change {
  if (!previous) return next;
  const changedFields =
    previous.changedFields === null || next.changedFields === null
      ? null
      : Array.from(
          new Set([...previous.changedFields, ...next.changedFields]),
        );
  return { ...next, changedFields };
}

export function parsePositiveInteger(
  value: string | number | undefined,
  label: string,
): number | undefined {
  if (value === undefined) return undefined;
  const parsed = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(parsed) || !Number.isInteger(parsed) || parsed <= 0) {
    throw new Error(`${label} must be a finite positive integer`);
  }
  return parsed;
}

/**
 * Fixed-permit semaphore used to bound concurrent `_reeval` work
 * across all cached queries. A burst write-storm on a hot table
 * schedules every cached query for re-eval at roughly the same ms;
 * without a cap, every re-eval hits the DB pool in parallel and
 * either queues on `acquireTimeoutMillis` or starves concurrent
 * request handlers. With the cap, work runs at most `permits` at a
 * time and the queue drains naturally.
 */
class Semaphore {
  private free: number;
  private waiters: Array<() => void> = [];
  private readonly capacity: number;
  constructor(permits: number) {
    this.free = permits;
    this.capacity = permits;
  }
  async acquire(): Promise<void> {
    if (this.free > 0) {
      this.free--;
      return;
    }
    await new Promise<void>((resolve) => this.waiters.push(resolve));
  }
  release(): void {
    const next = this.waiters.shift();
    if (next) {
      next();
    } else {
      this.free++;
    }
  }
  /** Number of acquisitions currently held — exposed for tests. */
  get inFlight(): number {
    return this.capacity - this.free;
  }
}

function isUpdatedAtPath(path: string): boolean {
  const segments = path.split("/");
  return segments[segments.length - 1] === "updatedAt";
}

function stripVolatilePatchOps(patch: Operation[]): Operation[] {
  return patch.filter((op) => !isUpdatedAtPath(op.path));
}

/**
 * Read per-Model realtime tuning. Models can declare:
 *   ```ts
 *   class Asset extends Model {
 *     static realtime = { debounceMs: 250, maxWaitMs: 1000 };
 *   }
 *   ```
 *  to coalesce writes more aggressively on hot tables.
 *
 * `reads` names the tables the model's `sanitize()` reads besides the row.
 */
interface RealtimeOverrides {
  debounceMs?: number;
  maxWaitMs?: number;
  reads?: readonly string[];
}

function realtimeOverridesFor(query: QueryChain<any>): RealtimeOverrides {
  const modelClass = query.__modelClass as
    | { realtime?: RealtimeOverrides }
    | undefined;
  const realtime = modelClass?.realtime;
  if (!realtime || typeof realtime !== "object") return {};
  const out: RealtimeOverrides = {};
  if (typeof realtime.debounceMs === "number") out.debounceMs = realtime.debounceMs;
  if (typeof realtime.maxWaitMs === "number") out.maxWaitMs = realtime.maxWaitMs;
  if (Array.isArray(realtime.reads)) out.reads = realtime.reads;
  return out;
}

type TenantIndex = Map<string, Map<string | null, Set<string>>>;

function indexBy(index: TenantIndex, key: string, tenant: string | null): Set<string> {
  let byTenant = index.get(key);
  if (!byTenant) {
    byTenant = new Map();
    index.set(key, byTenant);
  }
  let bucket = byTenant.get(tenant);
  if (!bucket) {
    bucket = new Set();
    byTenant.set(tenant, bucket);
  }
  return bucket;
}

function unindexBy(
  index: TenantIndex,
  key: string,
  tenant: string | null,
  hash: string,
): void {
  const byTenant = index.get(key);
  const bucket = byTenant?.get(tenant);
  bucket?.delete(hash);
  if (bucket?.size === 0) byTenant!.delete(tenant);
  if (byTenant?.size === 0) index.delete(key);
}

/** The hashes in one key's tenant buckets that a change can reach (`tenantsReached`). */
function* routedHashes(
  byTenant: Map<string | null, Set<string>> | undefined,
  change?: Change,
): Iterable<string> {
  if (!byTenant) return;
  const tenants = change ? tenantsReached(change) : null;
  if (tenants === null) {
    for (const bucket of byTenant.values()) yield* bucket;
    return;
  }
  for (const tenant of tenants) {
    const bucket = byTenant.get(tenant);
    if (bucket) yield* bucket;
  }
}

function ordersEqual(a: string[], b: string[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

// ─── Manager ─────────────────────────────────────────────────────────────────

/**
 * Default per-socket subscription cap. Without it, a misbehaving
 * client can subscribe to N distinct queries — each cached
 * server-side with its own row set + per-model-change re-eval cost —
 * and exhaust the server.
 *
 * 500 is sized for SPA navigation: the client SDK keeps each
 * subscription warm for ~60s after the React component unmounts
 * (cheap back-navigation), so a user clicking through ~50 detail
 * pages with ~10 useQuery calls each within that window stays under
 * the cap. Apps with heavier footprints can override via
 * `ManagerOptions.maxSubscriptionsPerSocket`.
 *
 * Hitting the cap is a runaway-render-loop mistake or an attack, not
 * a legitimate runtime case — log loudly and silently drop the new
 * subscription's items (the client gets an empty result for that
 * query, consistent with how an unsubscribed query reads).
 */
const DEFAULT_MAX_SUBSCRIPTIONS_PER_SOCKET = 500;

const DEFAULT_DEBOUNCE_MS = 25;
const DEFAULT_MAX_WAIT_MS = 100;
const DEFAULT_REEVAL_CONCURRENCY = 8;
const RETRY_LIMIT = 3;
const RETRY_BASE_MS = 2_000;
// Bindings in one scoped row read (an insert probe, a row refresh); a bigger
// burst re-runs the list instead.
const MAX_ROW_READ_IDS = 1_000;

const EMPTY_EXPAND: readonly ResolvedExpand[] = Object.freeze([]);

export class QuerySubscriptionManager {
  private queries = new Map<string, CachedQuery>();
  private creating = new Map<string, Promise<CachedQuery>>();
  private subscribing = new Map<string, Promise<void>>();
  /** Lists a client closed while a subscribe to them was in progress. */
  private closes = new Map<string, number>();
  private socketQueries = new Map<string, Set<string>>();
  private socketGenerations = new Map<string, number>();
  private pendingSockets = new Map<string, number>();
  /** Cached query hashes by model, then by the tenant they are pinned to (null: any). */
  private typeIndex: TenantIndex = new Map();
  private changeRevisions = new Map<string, number>();
  /** Changes by model and the tenant they named (null: a change that named none). */
  private tenantRevisions = new Map<string, Map<string | null, number>>();
  /**
   * Cached query hashes by a table their scope or their model's `sanitize()`
   * reads, then by tenant (null: any).
   */
  private readIndex: TenantIndex = new Map();
  /** Changes by table, for a list opening while a table it reads changes. */
  private tableRevisions = new Map<string, number>();
  private refreshRevision = 0;
  /**
   * Secondary index from expanded-target-type → cached query hashes.
   * When a `File` row changes, every cached query that expanded
   * `file` can cheaply identify cached parents that reference that id.
   * Field-aware projection filtering remains a follow-up.
   */
  private expandTargetIndex = new Map<string, Set<string>>();
  /** Per adapter: the changed rows of one tick are read together, per model. */
  private rowLoaders = new WeakMap<object, RefLoader>();

  private emitToSocket: EmitToSocket;
  private emitToRoom: EmitToRoom | null;
  private joinRoom: JoinRoom | null;
  private leaveRoom: LeaveRoom | null;
  private defaultDebounceMs: number;
  private defaultMaxWaitMs: number;
  private reevalSemaphore: Semaphore;
  private maxSubscriptionsPerSocket: number;

  constructor(io: EmitToSocket | IoBackend, opts: ManagerOptions = {}) {
    // Two shapes for backward compatibility. The legacy form (a bare
    // function) is still used by every existing test fixture; the
    // room-aware form is what `createApp()` wires in production.
    if (typeof io === "function") {
      this.emitToSocket = io;
      this.emitToRoom = null;
      this.joinRoom = null;
      this.leaveRoom = null;
    } else {
      this.emitToSocket = io.emitToSocket;
      this.emitToRoom = io.emitToRoom ?? null;
      this.joinRoom = io.joinRoom ?? null;
      this.leaveRoom = io.leaveRoom ?? null;
    }
    this.defaultDebounceMs = opts.debounceMs ?? DEFAULT_DEBOUNCE_MS;
    this.defaultMaxWaitMs = opts.maxWaitMs ?? DEFAULT_MAX_WAIT_MS;
    this.reevalSemaphore = new Semaphore(
      parsePositiveInteger(
        opts.reevalConcurrency ?? DEFAULT_REEVAL_CONCURRENCY,
        "reevalConcurrency",
      )!,
    );
    this.maxSubscriptionsPerSocket = parsePositiveInteger(
      opts.maxSubscriptionsPerSocket ?? DEFAULT_MAX_SUBSCRIPTIONS_PER_SOCKET,
      "maxSubscriptionsPerSocket",
    )!;
  }

  /** @internal — exposed for diagnostics + tests. */
  get reevalInFlight(): number {
    return this.reevalSemaphore.inFlight;
  }

  /** Resolve the room name for a cached query. Stable across re-evals. */
  private _roomFor(hash: string): string {
    return `query:${hash}`;
  }

  // ── Subscribe ──────────────────────────────────────────────────────

  async subscribe(
    opts: SubscriptionOptions,
    extra: SubscribeExtraOptions = {},
  ): Promise<SubscribeResult> {
    const { socketId, query, steps } = opts;
    const user: SanitizerUser = opts.user ? dateSafeClone(opts.user) : null;
    const tenant = opts.tenant ?? null;
    const expand = opts.expand ?? EMPTY_EXPAND;
    const orderOptedOut = orderEmissionDisabled(steps);
    // `__modelType` lives on the QueryChain interface as @internal —
    // populated by every chain factory (`Model._query` → `lazyQuery`
    // server-side, the adapter's `query()` factory client-side).
    const modelType = query.__modelType;
    const compiled = query.exec().toSQL();
    const hash = hashFrom(compiled, expand, user, tenant);
    const socketGeneration = this.socketGenerations.get(socketId) ?? 0;

    // One subscribe at a time per socket and list: one that overlapped
    // another would skip the room the other had not joined yet, and the
    // other failing would release this one's subscription with its own.
    const key = turnKey(socketId, hash);
    const ahead = this.subscribing.get(key);
    let endTurn!: () => void;
    const turn = new Promise<void>((resolve) => {
      endTurn = resolve;
    });
    this.subscribing.set(key, turn);
    // Pending from arrival, so the socket's generation is kept for a
    // subscribe still waiting its turn.
    this.pendingSockets.set(
      socketId,
      (this.pendingSockets.get(socketId) ?? 0) + 1,
    );

    let reserved = false;
    try {
      if (ahead) {
        const closesBefore = this.closes.get(key) ?? 0;
        await ahead;
        if (
          (this.socketGenerations.get(socketId) ?? 0) !== socketGeneration ||
          (this.closes.get(key) ?? 0) !== closesBefore
        ) {
          return unanswered(hash);
        }
      }

      // Per-socket cap enforced BEFORE the cache lookup so a socket
      // can't unlock new subscriptions by re-requesting an already-
      // cached hash. The cap is on the socket's distinct-hash set
      // size, not on the cached query's total subscribers — sharing a
      // query across many sockets is fine and intentional.
      let socketHashes = this.socketQueries.get(socketId);
      const alreadySubscribed = socketHashes?.has(hash) ?? false;
      if (
        !alreadySubscribed &&
        (socketHashes?.size ?? 0) >= this.maxSubscriptionsPerSocket
      ) {
        log.warn(
          "subscriptions: socket hit the subscription cap, refusing new query",
          { socket: socketId, cap: this.maxSubscriptionsPerSocket, model: modelType },
        );
        return unanswered(hash);
      }

      reserved = !alreadySubscribed;
      if (reserved) {
        if (!socketHashes) {
          socketHashes = new Set();
          this.socketQueries.set(socketId, socketHashes);
        }
        socketHashes.add(hash);
      }

      let cached = this.queries.get(hash);
      let created = false;
      if (!cached) {
        let creation = this.creating.get(hash);
        if (!creation) {
          created = true;
          creation = this._createCached({
            hash,
            modelType,
            query,
            user,
            expand,
            columns: opts.columns ?? null,
            emitOrder: !orderOptedOut,
            plan: listPlan(query, steps, compiled.sql, tenant, [
              ...(opts.reads ?? []),
              ...(realtimeOverridesFor(query).reads ?? []),
            ]),
          });
          this.creating.set(hash, creation);
        }
        try {
          cached = await creation;
        } finally {
          if (this.creating.get(hash) === creation) this.creating.delete(hash);
        }
      }

      if (
        (this.socketGenerations.get(socketId) ?? 0) !== socketGeneration ||
        !this.socketQueries.get(socketId)?.has(hash)
      ) {
        this._deleteCachedIfUnused(cached);
        return unanswered(hash);
      }

      cached.subscribers.add(socketId);
      // Honour the most-restrictive emitOrder choice across all subscribers
      // sharing this hash.
      if (orderOptedOut) cached.emitOrder = false;
      await this._reconcileCreation(cached);
      if (extra.force && !created) await this._forceReeval(cached);
      const { hasOffset, limit } = cached.plan;
      let totalCount: number | undefined;
      if (opts.count) {
        // A fresh read under its limit with no offset holds every row that matches.
        if (created && !hasOffset && limit !== null && cached.result.size < limit) {
          totalCount = cached.result.size;
        } else {
          const countAdapter = this._queryAdapter(opts.count);
          totalCount = await (countAdapter?.executeSubscriptionCount
            ? countAdapter.executeSubscriptionCount(opts.count)
            : opts.count.count());
        }
      }
      if (
        (this.socketGenerations.get(socketId) ?? 0) !== socketGeneration ||
        !this.socketQueries.get(socketId)?.has(hash)
      ) {
        cached.subscribers.delete(socketId);
        this._deleteCachedIfUnused(cached);
        return unanswered(hash);
      }

      // When the IO backend supports rooms, join the socket so the
      // `_reeval` broadcast (`io.to(room).emit`) reaches it. Skipped on
      // re-subscribe: Socket.IO's `join` is idempotent but the call
      // round-trips through the adapter, so guard on alreadySubscribed.
      if (this.joinRoom && !alreadySubscribed) {
        this.joinRoom(socketId, this._roomFor(hash));
      }

      const answered = cached;
      return {
        hash,
        items: [...cached.result.values()],
        // The total stays as counted: the rows cannot tell whether the
        // count is older or newer than they are.
        answer: () => {
          if (!answered.subscribers.has(socketId)) return { items: [] };
          const items = [...answered.result.values()];
          return totalCount === undefined ? { items } : { items, totalCount };
        },
      };
    } catch (err) {
      if (reserved) this._leave(socketId, hash);
      throw err;
    } finally {
      endTurn();
      if (this.subscribing.get(key) === turn) {
        this.subscribing.delete(key);
        this.closes.delete(key);
      }
      const pending = (this.pendingSockets.get(socketId) ?? 1) - 1;
      if (pending > 0) this.pendingSockets.set(socketId, pending);
      else {
        this.pendingSockets.delete(socketId);
        if (!this.socketQueries.has(socketId)) {
          this.socketGenerations.delete(socketId);
        }
      }
    }
  }

  private async _createCached(opts: {
    hash: string;
    modelType: string;
    query: QueryChain<any>;
    user: SanitizerUser;
    expand: readonly ResolvedExpand[];
    columns: ReadonlySet<string> | null;
    emitOrder: boolean;
    plan: ListPlan;
  }): Promise<CachedQuery> {
    const { hash, modelType, query, user, expand, columns, emitOrder, plan } =
      opts;
    const { tenant } = plan;
    const watchedTypes = new Set([
      modelType,
      ...expand.map((entry) => entry.targetType),
    ]);
    // A list opening while another tenant's row changes need not read twice.
    const revisionOf = (type: string) =>
      type === modelType && tenant !== null
        ? this._tenantRevision(type, tenant)
        : (this.changeRevisions.get(type) ?? 0);
    const revisions = new Map(
      [...watchedTypes].map((type) => [type, revisionOf(type)]),
    );
    const tableRevisionsBefore = [...plan.reads].map(
      (table) => this.tableRevisions.get(table) ?? 0,
    );
    const refreshRevision = this.refreshRevision;
    const rows = await this._execQuery(query, expand, user, columns);
    const result = new Map<string, Record<string, any>>();
    for (const row of rows) {
      const clean = dateSafeClone(row);
      result.set(clean.id, clean);
    }

    const overrides = realtimeOverridesFor(query);
    const cached: CachedQuery = {
      hash,
      generation: 0,
      modelType,
      query,
      user,
      expand,
      columns,
      result,
      subscribers: new Set(),
      emitOrder,
      plan,
      creationReconcile: null,
      needsCreationReconcile: false,
      coalesce: {
        debounceTimer: null,
        maxWaitTimer: null,
        retryTimer: null,
        retryCount: 0,
        inFlight: null,
        needsFollowup: false,
        lastRunAt: 0,
        full: false,
        root: new Map(),
        expand: new Map(),
        debounceMs: overrides.debounceMs ?? this.defaultDebounceMs,
        maxWaitMs: overrides.maxWaitMs ?? this.defaultMaxWaitMs,
      },
    };
    this.queries.set(hash, cached);

    indexBy(this.typeIndex, modelType, tenant).add(hash);
    for (const table of plan.reads) {
      indexBy(this.readIndex, table, tenant).add(hash);
    }
    for (const exp of expand) {
      let bucket = this.expandTargetIndex.get(exp.targetType);
      if (!bucket) {
        bucket = new Set();
        this.expandTargetIndex.set(exp.targetType, bucket);
      }
      bucket.add(hash);
    }
    cached.needsCreationReconcile =
      refreshRevision !== this.refreshRevision ||
      [...revisions].some(([type, revision]) => revisionOf(type) !== revision) ||
      [...plan.reads].some(
        (table, i) =>
          (this.tableRevisions.get(table) ?? 0) !== tableRevisionsBefore[i],
      );
    return cached;
  }

  private async _reconcileCreation(cached: CachedQuery): Promise<void> {
    if (this._hasPendingRefresh(cached)) {
      cached.needsCreationReconcile = true;
    }
    if (cached.creationReconcile) {
      await cached.creationReconcile;
      return;
    }
    if (!cached.needsCreationReconcile) return;
    cached.needsCreationReconcile = false;
    const reconciliation = this._forceReeval(cached);
    cached.creationReconcile = reconciliation;
    try {
      await reconciliation;
    } finally {
      if (cached.creationReconcile === reconciliation) {
        cached.creationReconcile = null;
      }
    }
  }

  private _hasPendingRefresh(cached: CachedQuery): boolean {
    const c = cached.coalesce;
    return c.full || c.root.size > 0 || c.expand.size > 0;
  }

  // ── Unsubscribe ────────────────────────────────────────────────────

  unsubscribe(socketId: string, hash: string): void {
    const key = turnKey(socketId, hash);
    // A subscribe to this list still waiting its turn sees it was closed.
    if (this.subscribing.has(key)) {
      this.closes.set(key, (this.closes.get(key) ?? 0) + 1);
    }
    this._leave(socketId, hash);
  }

  private _leave(socketId: string, hash: string): void {
    const hashes = this.socketQueries.get(socketId);
    hashes?.delete(hash);
    if (hashes?.size === 0) this.socketQueries.delete(socketId);

    const cached = this.queries.get(hash);
    if (!cached) return;

    const wasSubscribed = cached.subscribers.delete(socketId);

    if (wasSubscribed && this.leaveRoom) {
      this.leaveRoom(socketId, this._roomFor(hash));
    }

    this._deleteCachedIfUnused(cached);
  }

  unsubscribeAll(socketId: string): void {
    this.socketGenerations.set(
      socketId,
      (this.socketGenerations.get(socketId) ?? 0) + 1,
    );
    const hashes = this.socketQueries.get(socketId);
    if (!hashes) {
      if (!this.pendingSockets.has(socketId)) {
        this.socketGenerations.delete(socketId);
      }
      return;
    }
    this.socketQueries.delete(socketId);

    for (const hash of hashes) {
      const cached = this.queries.get(hash);
      if (!cached) continue;
      const wasSubscribed = cached.subscribers.delete(socketId);
      if (wasSubscribed && this.leaveRoom) {
        this.leaveRoom(socketId, this._roomFor(hash));
      }
      this._deleteCachedIfUnused(cached);
    }
  }

  private _deleteCachedIfUnused(cached: CachedQuery): void {
    if (cached.subscribers.size > 0 || this._hasReservation(cached.hash)) return;
    if (this.queries.get(cached.hash) !== cached) return;
    cached.generation++;
    this._teardownCoalesce(cached);
    this.queries.delete(cached.hash);
    unindexBy(this.typeIndex, cached.modelType, cached.plan.tenant, cached.hash);
    for (const table of cached.plan.reads) {
      unindexBy(this.readIndex, table, cached.plan.tenant, cached.hash);
    }
    for (const exp of cached.expand) {
      this.expandTargetIndex.get(exp.targetType)?.delete(cached.hash);
    }
  }

  private _hasReservation(hash: string): boolean {
    for (const hashes of this.socketQueries.values()) {
      if (hashes.has(hash)) return true;
    }
    return false;
  }

  // ── On Model Change ────────────────────────────────────────────────

  /** Route one committed Postgres row change to affected local caches. */
  onModelChange(modelType: string, change?: Change): void {
    this.changeRevisions.set(
      modelType,
      (this.changeRevisions.get(modelType) ?? 0) + 1,
    );
    let byTenant = this.tenantRevisions.get(modelType);
    if (!byTenant) {
      byTenant = new Map();
      this.tenantRevisions.set(modelType, byTenant);
    }
    for (const tenant of change?.tenants ?? [null]) {
      byTenant.set(tenant, (byTenant.get(tenant) ?? 0) + 1);
    }
    const absent: CachedQuery[] = [];
    const routed = new Set<string>();
    for (const hash of routedHashes(this.typeIndex.get(modelType), change)) {
      const cached = this.queries.get(hash);
      if (!cached) continue;
      routed.add(hash);
      if (!change) {
        this._scheduleFullReeval(cached);
        continue;
      }
      const route = this._route(cached, change);
      if (route === "read") absent.push(cached);
      else this._apply(cached, change, route);
    }
    if (change && absent.length > 0) void this._admit(modelType, change, absent);

    if (change) {
      this.tableRevisions.set(
        change.table,
        (this.tableRevisions.get(change.table) ?? 0) + 1,
      );
      // A row a list reads that has no tenant (on either side of the
      // change) may still decide the rows of any tenant's lists, so it
      // reaches them all.
      const reach =
        change.tenants && change.tenants.length > 0 && change.tenants.every(Boolean)
          ? change
          : { ...change, tenants: undefined };
      for (const hash of routedHashes(this.readIndex.get(change.table), reach)) {
        const cached = this.queries.get(hash);
        // A list routed above for its own row is done.
        if (cached && !routed.has(hash) && readChanged(change, cached.plan)) {
          this._apply(cached, change, "whole");
        }
      }
    }

    const viaExpand = this.expandTargetIndex.get(modelType);
    if (!viaExpand || viaExpand.size === 0) return;
    for (const hash of viaExpand) {
      const cached = this.queries.get(hash);
      if (!cached) continue;
      if (!change) {
        this._scheduleFullReeval(cached);
        continue;
      }
      const referencesRow = cached.expand.some(
        (exp) =>
          exp.targetType === modelType &&
          [...cached.result.values()].some(
            (row) => getWireRefId(row, exp.refField) === change.id,
          ),
      );
      if (referencesRow) this._scheduleExpandRefresh(cached, modelType, change);
    }
  }

  /** Reconcile every local cache after a non-durable LISTEN connection gap. */
  refreshAll(): void {
    this.refreshRevision++;
    for (const cached of this.queries.values()) {
      this._scheduleFullReeval(cached);
    }
  }

  /** Changes that could reach a list of `modelType` pinned to `tenant`. */
  private _tenantRevision(modelType: string, tenant: string): number {
    const byTenant = this.tenantRevisions.get(modelType);
    return (byTenant?.get(null) ?? 0) + (byTenant?.get(tenant) ?? 0);
  }

  private _route(cached: CachedQuery, change: Change, read?: StoredRead): Route {
    return routeChange(
      change,
      cached.plan,
      {
        holds: cached.result.has(change.id),
        rerunning: cached.coalesce.inFlight !== null,
      },
      read,
    );
  }

  private _apply(cached: CachedQuery, change: Change, route: Route): void {
    if (route === "whole") this._scheduleFullReeval(cached);
    else if (route === "rows") this._scheduleRootRefresh(cached, change);
  }

  /**
   * One read of a changed row serves every list that does not hold it: a
   * list whose own steps reject the row is not scheduled. A row that cannot
   * be read is checked by each list's scoped read, as before.
   */
  private async _admit(
    modelType: string,
    change: Change,
    absent: readonly CachedQuery[],
  ): Promise<void> {
    const read: StoredRead = {
      row: await this._readRow(absent[0]!.query, modelType, change.id),
    };
    for (const cached of absent) {
      this._apply(cached, change, this._route(cached, change, read));
    }
  }

  /**
   * The changed row as stored, or null once gone; undefined when it cannot
   * be read. The rows that change in one tick are read in one query per
   * model, however many changes and lists ask.
   */
  private async _readRow(
    query: QueryChain<any>,
    modelType: string,
    id: string,
  ): Promise<Record<string, unknown> | null | undefined> {
    const adapter = this._queryAdapter(query);
    const readRows = adapter?.readRowsOnWrite;
    if (!adapter || !readRows) return undefined;
    let loader = this.rowLoaders.get(adapter);
    if (!loader) {
      loader = new RefLoader(async (type, ids) => {
        await this.reevalSemaphore.acquire();
        try {
          return await readRows.call(adapter, type, ids);
        } finally {
          this.reevalSemaphore.release();
        }
      });
      this.rowLoaders.set(adapter, loader);
    }
    try {
      return (await loader.load(modelType, id)) as Record<string, unknown> | null;
    } catch (err) {
      log.warn("subscriptions: changed row read failed; re-checking every list", {
        model: modelType,
        error: err,
      });
      return undefined;
    }
  }

  // ── Re-evaluation ──────────────────────────────────────────────────

  private _scheduleFullReeval(cached: CachedQuery): void {
    cached.coalesce.full = true;
    cached.coalesce.root.clear();
    cached.coalesce.expand.clear();
    this._schedule(cached);
  }

  private _scheduleRootRefresh(cached: CachedQuery, change: Change): void {
    const c = cached.coalesce;
    if (!c.full) c.root.set(change.id, mergeChange(c.root.get(change.id), change));
    this._schedule(cached);
  }

  private _scheduleExpandRefresh(
    cached: CachedQuery,
    modelType: string,
    change: Change,
  ): void {
    const c = cached.coalesce;
    if (!c.full) {
      const key = `${modelType}\0${change.id}`;
      const previous = c.expand.get(key);
      c.expand.set(key, {
        modelType,
        change: mergeChange(previous?.change, change),
      });
    }
    this._schedule(cached);
  }

  private _schedule(cached: CachedQuery): void {
    if (this.queries.get(cached.hash) !== cached) return;
    const c = cached.coalesce;
    if (cached.subscribers.size === 0) return;

    if (c.inFlight) {
      c.needsFollowup = true;
      return;
    }

    // Fast-path: both windows at 0 → fire synchronously. Used by
    // tests that want predictable behaviour, and by call sites that
    // turn coalescing off via `Model.realtime`.
    if (c.debounceMs <= 0 && c.maxWaitMs <= 0) {
      void this._runRefresh(cached);
      return;
    }

    // Leading edge: a signal arriving at least `debounceMs` after
    // the last run flushes immediately — isolated writes (the common
    // case: a job lifecycle's status flips are seconds apart) reach
    // clients with zero artificial latency. Signals landing INSIDE
    // the window fall through to the trailing timer below, so a
    // burst still coalesces into one frame.
    if (Date.now() - c.lastRunAt >= c.debounceMs) {
      void this._runRefresh(cached);
      return;
    }

    // Reset the trailing debounce on every signal. Whichever timer
    // fires first wins; both get cleared at that point.
    if (c.debounceTimer) clearTimeout(c.debounceTimer);
    c.debounceTimer = setTimeout(() => {
      void this._runRefresh(cached);
    }, c.debounceMs);

    // Max-wait fires regardless. Only armed on the first signal of
    // the current window so a steady stream of writes can't push it
    // back indefinitely.
    if (!c.maxWaitTimer) {
      c.maxWaitTimer = setTimeout(() => {
        void this._runRefresh(cached);
      }, c.maxWaitMs);
    }
  }

  private _runRefresh(cached: CachedQuery): Promise<void> {
    const c = cached.coalesce;
    if (c.debounceTimer) {
      clearTimeout(c.debounceTimer);
      c.debounceTimer = null;
    }
    if (c.maxWaitTimer) {
      clearTimeout(c.maxWaitTimer);
      c.maxWaitTimer = null;
    }
    c.lastRunAt = Date.now();

    const full = c.full;
    const root = [...c.root.values()];
    const expand = [...c.expand.values()];
    c.full = false;
    c.root.clear();
    c.expand.clear();
    c.needsFollowup = false;
    const run = (async () => {
      let failed = false;
      // Bound the parallel DB hits across the whole manager. Without
      // the semaphore, N distinct cached queries all hitting `onModelChange`
      // in the same tick launch N concurrent SELECTs and either queue
      // on the pool or starve unrelated handlers.
      await this.reevalSemaphore.acquire();
      try {
        let didFullReeval = full;
        if (full) {
          await this._reeval(cached);
        } else {
          const inserts = root.filter((change) => change.op === "insert");
          if (inserts.length > 0 && (await this._insertsMatch(cached, inserts))) {
            await this._reeval(cached);
            didFullReeval = true;
          } else {
            didFullReeval = await this._refreshRoots(
              cached,
              root.filter((change) => change.op !== "insert").map((change) => change.id),
            );
          }
          if (!didFullReeval) {
            for (const pending of expand) {
              await this._refreshExpand(
                cached,
                pending.modelType,
                pending.change,
              );
            }
          }
        }
      } catch (err) {
        if (!full) {
          log.warn(
            "subscriptions: targeted refresh failed; falling back to full re-eval",
            { hash: cached.hash, error: err },
          );
          try {
            await this._reeval(cached);
          } catch (fallbackError) {
            failed = true;
            log.error("subscriptions: fallback re-eval failed", {
              hash: cached.hash,
              error: fallbackError,
            });
          }
        } else {
          failed = true;
          log.error("subscriptions: re-eval failed", {
            hash: cached.hash,
            error: err,
          });
        }
      } finally {
        this.reevalSemaphore.release();
        c.inFlight = null;
      }
      if (failed) this._armRetry(cached);
      else this._clearRetry(c);
      if (
        c.needsFollowup ||
        c.full ||
        c.root.size > 0 ||
        c.expand.size > 0
      ) {
        c.needsFollowup = false;
        this._schedule(cached);
      }
    })();
    c.inFlight = run;
    return run;
  }

  private _armRetry(cached: CachedQuery): void {
    const c = cached.coalesce;
    if (c.retryTimer) {
      clearTimeout(c.retryTimer);
      c.retryTimer = null;
    }
    if (c.retryCount >= RETRY_LIMIT) return;
    const delay = RETRY_BASE_MS * 2 ** c.retryCount;
    c.retryCount++;
    c.retryTimer = setTimeout(() => {
      c.retryTimer = null;
      if (this.queries.get(cached.hash) !== cached) return;
      c.full = true;
      this._schedule(cached);
    }, delay);
  }

  private _clearRetry(c: CachedQuery["coalesce"]): void {
    if (c.retryTimer) {
      clearTimeout(c.retryTimer);
      c.retryTimer = null;
    }
    c.retryCount = 0;
  }

  /**
   * Force path — the client drift poll (`__forceRefresh: true`).
   *
   * Runs through the SAME inFlight + semaphore protocol as the
   * debounced path. The poll is timer-driven (every client, every
   * `poll` interval), so calling `_reeval` directly here would both
   * bypass the `reevalConcurrency` cap the ManagerOptions contract
   * promises AND race a debounced re-eval mid-flight on the same
   * cached query (two concurrent `_reeval`s diff against — and swap —
   * the same `cached.result`).
   *
   * If a re-eval is already in flight, wait for it to land and run a
   * fresh one: the in-flight run's DB read may predate the drift this
   * poll is asking about. Any timers armed by a follow-up are
   * absorbed — `_runRefresh` clears them on entry.
   */
  private async _forceReeval(cached: CachedQuery): Promise<void> {
    const c = cached.coalesce;
    while (c.inFlight) await c.inFlight;
    c.full = true;
    c.root.clear();
    c.expand.clear();
    await this._runRefresh(cached);
  }

  private _teardownCoalesce(cached: CachedQuery): void {
    const c = cached.coalesce;
    if (c.debounceTimer) {
      clearTimeout(c.debounceTimer);
      c.debounceTimer = null;
    }
    if (c.maxWaitTimer) {
      clearTimeout(c.maxWaitTimer);
      c.maxWaitTimer = null;
    }
    this._clearRetry(c);
    c.needsFollowup = false;
    c.lastRunAt = 0;
    c.full = false;
    c.root.clear();
    c.expand.clear();
  }

  /**
   * Refresh the changed rows through the list's own scoped query, read
   * together. Returns true when it re-ran the list instead: a held row no
   * longer passes, or a row it does not hold now does.
   */
  private async _refreshRoots(
    cached: CachedQuery,
    ids: readonly string[],
  ): Promise<boolean> {
    if (cached.subscribers.size === 0 || ids.length === 0) return false;
    if (ids.length > MAX_ROW_READ_IDS) {
      await this._reeval(cached);
      return true;
    }
    const generation = cached.generation;
    const found = new Map(
      (await this._scopedRows(cached, ids, ids.length)).map((model) => [
        String(model.id ?? model.__data?.id),
        model,
      ]),
    );
    if (!this._isCurrent(cached, generation)) return false;
    if (ids.some((id) => found.has(id) !== cached.result.has(id))) {
      await this._reeval(cached);
      return true;
    }

    const rows = await Promise.all(
      [...found.values()].map((model) =>
        projectForWire(model, cached.user, cached.columns),
      ),
    );
    await this._hydrateRows(cached.query, rows, cached.expand, cached.user);
    if (!this._isCurrent(cached, generation)) return false;
    const ops: DiffOp[] = [];
    for (const row of rows) {
      const data = dateSafeClone(row);
      const previous = cached.result.get(data.id);
      cached.result.set(data.id, data);
      const patch = stripVolatilePatchOps(fastJsonPatch.compare(previous ?? {}, data));
      if (patch.length > 0) ops.push({ op: "update", id: data.id, patch });
    }
    if (ops.length > 0) this._emit(cached, { ops });
    return false;
  }

  /**
   * The list's own scoped query narrowed to some ids, on any page: with its
   * limit and offset dropped, it says which of them pass the list's filter.
   */
  private async _scopedRows(
    cached: CachedQuery,
    ids: readonly string[],
    limit: number,
  ): Promise<any[]> {
    const query = cached.query
      .clone()
      .whereIn("id", [...ids])
      .clearLimit()
      .offset(0)
      .limit(limit);
    const adapter = this._queryAdapter(cached.query);
    return adapter?.executeSubscriptionQuery
      ? adapter.executeSubscriptionQuery(query)
      : query.find();
  }

  /**
   * Whether any new row passes the list's filter, asked once for the rows
   * that arrive together: a transaction inserting a thousand rows costs one
   * query per open list, not one per row.
   */
  private async _insertsMatch(
    cached: CachedQuery,
    inserts: Change[],
  ): Promise<boolean> {
    if (cached.subscribers.size === 0) return false;
    if (inserts.length > MAX_ROW_READ_IDS) return true;
    const ids = inserts.map((change) => change.id);
    return (await this._scopedRows(cached, ids, 1)).length > 0;
  }

  /** Rehydrate only cached parents that point at the changed target row. */
  private async _refreshExpand(
    cached: CachedQuery,
    modelType: string,
    change: Change,
  ): Promise<void> {
    if (cached.subscribers.size === 0) return;
    const generation = cached.generation;
    const expand = cached.expand.filter(
      (entry) => entry.targetType === modelType,
    );
    const rows = [...cached.result.values()]
      .filter((row) =>
        expand.some(
          (entry) => getWireRefId(row, entry.refField) === change.id,
        ),
      )
      .map((row) => dateSafeClone(row));
    if (rows.length === 0) return;

    await this._hydrateRows(cached.query, rows, expand, cached.user);
    if (!this._isCurrent(cached, generation)) return;
    const ops: DiffOp[] = [];
    for (const data of rows) {
      const previous = cached.result.get(data.id);
      if (!previous) continue;
      const patch = stripVolatilePatchOps(fastJsonPatch.compare(previous, data));
      cached.result.set(data.id, data);
      if (patch.length > 0) {
        ops.push({ op: "update", id: data.id, patch });
      }
    }
    if (ops.length > 0) this._emit(cached, { ops });
  }

  private _isCurrent(cached: CachedQuery, generation: number): boolean {
    return (
      cached.generation === generation &&
      this.queries.get(cached.hash) === cached &&
      cached.subscribers.size > 0
    );
  }

  private async _reeval(cached: CachedQuery): Promise<void> {
    if (cached.subscribers.size === 0) return;
    const generation = cached.generation;

    const rows = await this._execQuery(
      cached.query,
      cached.expand,
      cached.user,
      cached.columns,
    );
    if (!this._isCurrent(cached, generation)) return;
    const newResult = new Map<string, Record<string, any>>();
    for (const row of rows) {
      const clean = dateSafeClone(row);
      newResult.set(clean.id, clean);
    }

    const ops: DiffOp[] = [];

    for (const [id, data] of newResult) {
      const prev = cached.result.get(id);
      if (!prev) {
        ops.push({ op: "add", id, data });
      } else {
        const patch = stripVolatilePatchOps(fastJsonPatch.compare(prev, data));
        if (patch.length > 0) {
          ops.push({ op: "update", id, patch });
        }
      }
    }

    for (const id of cached.result.keys()) {
      if (!newResult.has(id)) ops.push({ op: "remove", id });
    }

    // Compute the order envelope BEFORE we swap the cached result so
    // we can compare prev order to new order. Always include `order`
    // when membership changed (any add/remove) OR when the ordering
    // of surviving ids differs. Stable updates with stable order skip
    // it so we don't waste bytes.
    //
    // Queries that opted out via `.orderBy(false)` get no order
    // envelope, ever. We still emit op-only frames when ops exist;
    // we just never compute or ship the ordered id list.
    let includeOrder = false;
    let newOrder: string[] = [];
    if (cached.emitOrder) {
      const prevOrder = [...cached.result.keys()];
      newOrder = [...newResult.keys()];
      const hasMembershipChange = ops.some(
        (o) => o.op === "add" || o.op === "remove",
      );
      const orderChanged = !ordersEqual(prevOrder, newOrder);
      includeOrder = hasMembershipChange || orderChanged;
    }

    cached.result = newResult;

    if (ops.length === 0 && !includeOrder) return;

    const envelope: QueryEmitEnvelope = includeOrder
      ? { ops, order: newOrder }
      : { ops };

    this._emit(cached, envelope);
  }

  private _emit(cached: CachedQuery, envelope: QueryEmitEnvelope): void {
    const event = `query:${cached.hash}`;
    if (this.emitToRoom) {
      // Single broadcast — Socket.IO walks the room's socket set and
      // emits to each transport in one pass. For N subscribers this
      // is O(1) emits at the manager layer instead of O(N).
      this.emitToRoom(this._roomFor(cached.hash), event, envelope);
    } else {
      for (const socketId of cached.subscribers) {
        this.emitToSocket(socketId, event, envelope);
      }
    }
  }

  // ── Query Execution ────────────────────────────────────────────────

  private async _execQuery(
    query: QueryChain<any>,
    expand: readonly ResolvedExpand[],
    user: SanitizerUser,
    columns: ReadonlySet<string> | null,
  ): Promise<Record<string, any>[]> {
    const cloned = query.clone();
    const adapter = this._queryAdapter(query);
    const models = adapter?.executeSubscriptionQuery
      ? await adapter.executeSubscriptionQuery(cloned)
      : await cloned.find();
    // `query.find()` returns `Promise<any[]>` (the chain's generic is
    // `any`); the projection runs `sanitize()` for every Model row
    // and falls back to `__data` for any non-Model row that snuck
    // through (defensive — the default `sanitize` is now on Model
    // itself, so the fallback is effectively unreachable for real
    // model classes).
    const wireRows = await Promise.all(
      models.map((model) => projectForWire(model, user, columns)),
    );

    await this._hydrateRows(query, wireRows, expand, user);
    return wireRows;
  }

  private async _hydrateRows(
    query: QueryChain<any>,
    wireRows: Record<string, any>[],
    expand: readonly ResolvedExpand[],
    user: SanitizerUser,
  ): Promise<void> {
    if (expand.length === 0 || wireRows.length === 0) return;

    // Re-eval fires on `onModelChange`, outside any request, so the
    // load goes straight to the adapter's primary-backed batch.
    const adapter = this._queryAdapter(query);
    const batch =
      adapter?.batchFindByTypeOnWrite ?? adapter?.batchFindByType;
    if (!batch) return;
    await hydrateExpansions(
      wireRows,
      expand,
      (type, ids, scope) => batch.call(adapter, type, ids, scope),
      user ?? undefined,
    );
  }

  private _queryAdapter(query: QueryChain<any>): {
    batchFindByType?: (
      type: string,
      ids: string[],
      scope?: ReadScope,
    ) => Promise<Map<string, any>>;
    batchFindByTypeOnWrite?: (
      type: string,
      ids: string[],
      scope?: ReadScope,
    ) => Promise<Map<string, any>>;
    executeSubscriptionQuery?: (query: QueryChain<any>) => Promise<any[]>;
    executeSubscriptionCount?: (query: QueryChain<any>) => Promise<number>;
    readRowsOnWrite?: (
      type: string,
      ids: string[],
    ) => Promise<Map<string, Record<string, unknown>>>;
  } | null {
    return (query as any).__adapter ?? null;
  }

  // ── Stats ──────────────────────────────────────────────────────────

  get stats() {
    let totalSubscribers = 0;
    for (const cached of this.queries.values())
      totalSubscribers += cached.subscribers.size;
    return {
      queries: this.queries.size,
      subscribers: totalSubscribers,
      sockets: this.socketQueries.size,
    };
  }
}

function turnKey(socketId: string, hash: string): string {
  return `${socketId}\0${hash}`;
}

function unanswered(hash: string): SubscribeResult {
  return { hash, items: [], answer: () => ({ items: [] }) };
}
