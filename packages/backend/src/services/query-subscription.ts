/**
 * Client-query orchestration — the canonical pipeline for "client
 * `__query` steps → either a subscribed result with expand or a raw
 * query."
 *
 * Three helpers, each owning a discrete slice of the work:
 *
 *   prepareClientQuery({ ModelClass, scopeResult, rawSteps, ... })
 *     → { query, countQuery, expandResolved, steps }
 *
 *   runQuerySubscription({ ...prep, socketId, user, force? })
 *     → { hash, answer() }, answer() reading the rows at the reply and the
 *       total as counted
 *
 *   runQueryStatic({ ...prep, user })
 *     → { items, totalCount }
 *
 * `prepareClientQuery` is pure step-manipulation + query construction —
 * no I/O, no subscription side effects. It normalises raw steps, peels
 * off `.expand(...)`, strips expand from the SQL replay, and builds the
 * count companion. Four call sites use it: the LIST handler's
 * count-short-circuit, the LIST handler's static and subscribed fetch
 * paths, and the socket-RPC resync handler.
 *
 * `runQuerySubscription` consumes a prep result, reads the primary-backed
 * cache from `adapter.subscriptions`, and returns its hash with an
 * `answer()` that reads the wire-ready rows.
 * Two call sites use it: the LIST handler (when
 * `req._socketId` is set AND the request didn't opt out via
 * `__subscribe: false`) and the socket-RPC `resync` handler (for
 * dynamic entries).
 *
 * `runQueryStatic` mirrors `runQuerySubscription` for the static
 * path — plain find + sanitise + expand hydrate, no subscription
 * registered. Used by the LIST handler when `__subscribe: false`
 * (set by `useQuery({ subscribe: false })` / `prefetch(...,
 * { subscribe: false })`), the LIST handler's non-socket fallback,
 * and the socket-RPC `resync` handler for static entries on
 * reconnect.
 *
 * Before this consolidation, the LIST handler's non-socket path and
 * the resync handler's pipeline each had their own diverged copies of
 * the subscribe path. The resync copy skipped `parseExpandSpecs`,
 * `validateExpandSpecs`, `stripExpandSteps`, `expand:` on `subscribe`,
 * and `hydrateExpansions` entirely — which meant every WebSocket
 * reconnect served un-expanded rows to clients that had originally
 * requested `.expand("file")`. The editor's `useAssetFile` snapped to
 * `null` on every reconnect until a manual refetch.
 */

import type {
  ModelConstructor,
  QueryChain,
  ScopeContext,
  ScopeResult,
} from "@parcae/model";
import {
  extractExpandFields,
  SESSION_BOUNDARY_ERRORS,
  stripExpandSteps,
  tablesReadBy,
  tenantPinOf,
} from "@parcae/model";
import { BackendAdapter } from "../adapters/model";
import { ClientError } from "../helpers";
import { log } from "../log";
import { deniedFields } from "./field-policy";
import {
  hydrateExpansions,
  parseExpandSpecs,
  projectForWire,
  selectedColumns,
  validateExpandSpecs,
  type ResolvedExpand,
} from "./hydrate-expansions";

// ─── prepareClientQuery ──────────────────────────────────────────────────────

export interface PrepareClientQueryOptions {
  /** Model whose `scope.read` already gated the caller. */
  ModelClass: ModelConstructor;
  /** Predicate returned by `ModelClass.scope.read(ctx)`. */
  scopeResult: Record<string, any>;
  /** Raw `__query` payload from the client — array or JSON string. */
  rawSteps: unknown;
  /**
   * Type → constructor index built once per route registration / app
   * boot. `validateExpandSpecs` needs it to resolve a ref target
   * without coupling to BackendAdapter internals.
   */
  modelByType: Map<string, ModelConstructor>;
  adapter: BackendAdapter;
  /** Forwarded to `queryFromClient` for the `scope.fields` policy. */
  ctx?: ScopeContext;
}

export interface PreparedClientQuery {
  /** SQL-replayable chain — expand steps stripped. */
  query: QueryChain<any>;
  /** Count chain: expand and limit/offset steps stripped. */
  countQuery: QueryChain<any>;
  /** Resolved expand projections, frozen by `validateExpandSpecs`. */
  expandResolved: readonly ResolvedExpand[];
  /** Normalised, expand-stripped step array — exposed for callers
   *  that want to introspect the SQL-side step list. */
  steps: any[];
  /**
   * Columns `scope.fields` withholds from this caller. The step replay
   * already enforces it; exposed so aggregate routes (`__sum`), which
   * take a column outside the step list, gate on the same set instead
   * of validating independently.
   */
  denied: ReadonlySet<string>;
  /** The tenant the read scope pinned the query to (`pinTenant`), else null. */
  tenant: string | null;
  /** The other tables the read scope declared it reads (`readsTables`). */
  reads: readonly string[];
  /** The columns the read's `select` named, with `id`; null for every column. */
  columns: ReadonlySet<string> | null;
  /** The row cap the client did not choose (`unchosenRowCap`), else null. */
  rowCap: { model: string; rows: number; cap: "default" | "ceiling" } | null;
}

/**
 * Normalise the wire shape. `__query` arrives either as an Array (the
 * socket-RPC path) or as a JSON-encoded string (HTTP query string).
 */
function normaliseSteps(rawSteps: unknown): any[] {
  if (Array.isArray(rawSteps)) return rawSteps;
  if (typeof rawSteps !== "string") return [];
  try {
    const parsed = JSON.parse(rawSteps);
    return Array.isArray(parsed) ? parsed : [];
  } catch {
    return [];
  }
}

/**
 * Force `id` into every client `.select(...)` projection. Rows
 * hydrated without their id get a FRESH generated one per read
 * (`Model` constructor falls back to `generateId()`), so clients that
 * later target the row by id (save / remove / patch) hit phantom ids
 * the DB never stored. Selecting one extra column is always cheaper
 * than that failure mode.
 */
function ensureIdSelected(steps: any[]): any[] {
  return steps.map((s) => {
    if (s?.method !== "select") return s;
    const args = Array.isArray(s.args) ? s.args.flat() : [];
    if (args.length === 0 || args.includes("id")) return s;
    return { ...s, args: ["id", ...args] };
  });
}

/**
 * End a sort of plain columns with `id`, in the last key's direction, so
 * rows that tie keep one order and a change to a row that does not touch
 * the sort is placed without re-reading the list (`change-router`). A
 * sort the list plan cannot read (knex's spec list, a search's rank) is
 * left as it is, and so is a list with no sort or one already at the step
 * cap, which one more step would have refused.
 */
function endSortWithId(steps: any[]): any[] {
  if (steps.length >= BackendAdapter.MAX_CLIENT_STEPS) return steps;
  const sorts = steps.filter(
    (s) => s?.method === "orderBy" && s.args?.[0] !== false,
  );
  if (sorts.length === 0 || steps.some((s) => s?.method === "search")) {
    return steps;
  }
  const plain = ([column, order = "asc", ...rest]: unknown[]) =>
    rest.length === 0 &&
    typeof column === "string" &&
    ["asc", "desc"].includes(String(order).toLowerCase());
  if (!sorts.every((s) => Array.isArray(s.args) && plain(s.args))) return steps;
  if (sorts.some((s) => s.args[0] === "id")) return steps;
  const order = sorts[sorts.length - 1].args[1] ?? "asc";
  return [...steps, { method: "orderBy", args: ["id", order] }];
}

export function prepareClientQuery(
  opts: PrepareClientQueryOptions,
): PreparedClientQuery {
  const { ModelClass, scopeResult, rawSteps, modelByType, adapter, ctx } = opts;

  const normalised = normaliseSteps(rawSteps);

  // Peel `.expand(...)` projections off the recorded steps before SQL
  // replay. Expand is a wire-shape directive, not a SQL operation;
  // callers apply it after the row set lands (`hydrateExpansions`, for
  // immediate responses and on every subscription emit), each target
  // under its `scope.read` for this ctx.
  const expandSpecs = parseExpandSpecs(extractExpandFields(normalised));
  const expandResolved = validateExpandSpecs(
    expandSpecs,
    ModelClass,
    modelByType,
    ctx,
  );
  const steps = endSortWithId(
    ensureIdSelected(
      expandResolved.length > 0 ? stripExpandSteps(normalised) : normalised,
    ),
  );

  const denied = deniedFields(ModelClass, ctx);
  const rowCap = adapter.unchosenRowCap(ModelClass, steps);
  const query = adapter.queryFromClient(ModelClass, scopeResult, steps, ctx);

  // Count query, same filters with no limit/offset, so clients can
  // render the full result-set size, not the current page size.
  const stepsWithoutPagination = steps.filter(
    (s: any) => s?.method !== "limit" && s?.method !== "offset",
  );
  const countQuery = adapter.queryFromClient(
    ModelClass,
    scopeResult,
    stepsWithoutPagination,
    ctx,
  );

  return {
    query,
    countQuery,
    expandResolved,
    steps,
    denied,
    tenant: tenantPinOf(scopeResult as ScopeResult),
    reads: tablesReadBy(scopeResult as ScopeResult),
    columns: selectedColumns(steps),
    rowCap: rowCap && { model: ModelClass.type, ...rowCap },
  };
}

/** Share of the ceiling at which a list that asks for everything is reported. */
const NEAR_CEILING = 0.8;

/**
 * Say when a list left rows out that its client did not know to ask for, or
 * is close to it: the client is sent the full count, but a screen that reads
 * only the rows shows a short list as if it were whole.
 */
function reportCutList(rowCap: PreparedClientQuery["rowCap"], total: number) {
  if (!rowCap) return;
  const { model, rows, cap } = rowCap;
  if (total > rows) {
    log.warn("list cut short", { model, total, sent: rows, cap });
  } else if (cap === "ceiling" && total > rows * NEAR_CEILING) {
    log.warn("list near its ceiling", { model, total, ceiling: rows });
  }
}

// ─── runQuerySubscription ────────────────────────────────────────────────────

export interface RunQuerySubscriptionOptions {
  /** Output of `prepareClientQuery` — the chains + resolved expand. */
  prep: PreparedClientQuery;
  /** Socket id the subscription is bound to. */
  socketId: string;
  /** Request user — passed to `hydrateExpansions` for `sanitize()`. */
  user: { id: string } | null;
  adapter: BackendAdapter;
  /**
   * Force the subscription cache to re-execute against the DB. The
   * HTTP LIST handler sets this for `__forceRefresh: true` drift-poll
   * requests; resync leaves it unset so the cached row set serves the
   * first reconnect ack.
   */
  force?: boolean;
  /**
   * Whether the socket session that asked is still the socket's session.
   * Checked just before the subscription registers: one registered after a
   * `hello` boundary would carry the previous owner's scope into the next
   * session, after the boundary's `unsubscribeAll` has already run, so
   * nothing would ever drop it.
   */
  isSessionCurrent: () => boolean;
}

export interface RunQuerySubscriptionResult {
  /** Subscription cache hash — the client subscribes to `query:${hash}`. */
  hash: string;
  /**
   * The sanitised, expand-hydrated rows, read when called, and their
   * filter-matched total (without limit/offset) as counted: call it as the
   * reply goes out, so a frame the socket was sent before is in the rows.
   */
  answer(): { items: any[]; totalCount: number };
}

export async function runQuerySubscription(
  opts: RunQuerySubscriptionOptions,
): Promise<RunQuerySubscriptionResult> {
  const { prep, socketId, user, adapter, force = false } = opts;

  if (!adapter.subscriptions) {
    throw new Error(
      "runQuerySubscription: BackendAdapter has no subscription manager — " +
        "either call the helper from a socket-aware path only, or attach " +
        "QuerySubscriptionManager via adapter.subscriptions.",
    );
  }

  const { query, countQuery, expandResolved, steps, tenant, reads, columns } =
    prep;

  // Synchronous up to `subscribe` reading the socket's generation, so a
  // boundary after this check is still caught by the manager's own fence.
  if (!opts.isSessionCurrent()) {
    throw new ClientError(SESSION_BOUNDARY_ERRORS.changed, 409);
  }
  const { hash, answer } = await adapter.subscriptions.subscribe(
    {
      socketId,
      query,
      expand: expandResolved,
      steps,
      user,
      tenant,
      reads,
      columns,
      count: countQuery,
    },
    { force },
  );

  return {
    hash,
    answer: () => {
      const { items, totalCount } = answer();
      reportCutList(prep.rowCap, totalCount ?? 0);
      return { items, totalCount: totalCount ?? 0 };
    },
  };
}

// ─── runQueryStatic ──────────────────────────────────────────────────────────

export interface RunQueryStaticOptions {
  /** Output of `prepareClientQuery` — the chains + resolved expand. */
  prep: PreparedClientQuery;
  /** Request user — passed to model `sanitize()` and `hydrateExpansions`. */
  user: { id: string } | null;
  adapter: BackendAdapter;
}

export interface RunQueryStaticResult {
  /** Sanitised, expand-hydrated rows ready to ship to the client. */
  items: any[];
  /** Filter-matched row count without limit/offset, for pagination UI. */
  totalCount: number;
}

/**
 * Run the static (no-subscription) pipeline: plain find + sanitise +
 * expand hydrate, no `QuerySubscriptionManager` registration, no
 * `__queryHash` produced. The LIST handler uses this for the
 * non-socket fallback and for `__subscribe: false` requests; the
 * socket-RPC resync handler uses it for entries the client marked
 * static.
 */
export async function runQueryStatic(
  opts: RunQueryStaticOptions,
): Promise<RunQueryStaticResult> {
  const { prep, user } = opts;
  const { query, countQuery, expandResolved, columns } = prep;

  const [rawItems, totalCount] = await Promise.all([
    query.find(),
    countQuery.count(),
  ]);
  reportCutList(prep.rowCap, totalCount);

  // Sanitise to wire shape — mirrors routes.ts's `projectForWire`.
  // Models that ship a `sanitize(user)` method honour their declared
  // privateFields; the fallback covers test fixtures and oddball
  // model implementations that don't define sanitize.
  const items = await Promise.all(
    rawItems.map((model) => projectForWire(model, user, columns)),
  );

  if (expandResolved.length > 0) {
    await hydrateExpansions(
      items,
      expandResolved,
      (type, ids, scope) => opts.adapter.batchFindByType(type, ids, scope),
      user,
    );
  }

  return { items, totalCount };
}
