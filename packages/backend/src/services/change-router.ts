/**
 * What a committed row change does to each open list: skip it, refresh the
 * changed row through the list's own scoped read, or re-run the whole list.
 * Pure: a change and a list's plan in, a route out. The subscription manager
 * finds the lists (by model and tenant) and carries the route out; the order
 * of the checks here is the design, so it lives in one place and is tested
 * without a database.
 */

import type { QueryChain, QueryStep, SchemaDefinition } from "@parcae/model";
import type { Change } from "./change-bus";

/** What a list is, as far as a change is concerned. Built once per cached list. */
export interface ListPlan {
  /**
   * The tenant the read scope holds every row to (`pinTenant`), or null for
   * a list that may hold any tenant's rows (a staff console, a shared
   * template list, a scope that declared nothing).
   */
  tenant: string | null;
  /**
   * The tables the list's scope or its model's `sanitize()` reads besides
   * the row (`readsTables`, `realtime.reads`): a change to one may change
   * what the list's reader sees without touching a row it holds.
   */
  reads: ReadonlySet<string>;
  /**
   * Of `reads`, the tables declared only by column (`"table.column"`): a
   * change there touches the list only when it may change one of them.
   */
  readColumns: ReadonlyMap<string, ReadonlySet<string>>;
  hasLimit: boolean;
  /** The most rows the list reads, when its query names a number; else null. */
  limit: number | null;
  hasOffset: boolean;
  hasOpaqueOrder: boolean;
  hasStableOrder: boolean;
  orderFields: ReadonlySet<string>;
  /** The query's own steps on one stored row; false only when they reject it. */
  admits: (row: Record<string, unknown>) => boolean;
}

/** What the list is doing when the change arrives. */
export interface ListState {
  /** The list's last result holds the changed row. */
  holds: boolean;
  /** A re-run is under way, which may have read the row's old state. */
  rerunning: boolean;
}

/**
 * - `skip`: the change cannot alter the list.
 * - `read`: ask again with the changed row as stored (`StoredRead`).
 * - `rows`: refresh the changed row through the list's scoped read (an
 *   insert asks whether the new row passes the list's filter).
 * - `whole`: re-run the list.
 */
export type Route = "skip" | "read" | "rows" | "whole";

/** The changed row as stored, null once gone, undefined when it cannot be read. */
export interface StoredRead {
  row: Record<string, unknown> | null | undefined;
}

/**
 * The tenants whose lists a change can reach, beside the lists pinned to
 * none: those the row had before or after it. Null when the change names no
 * tenant (a table with no tenant column, a trigger from before tenants),
 * which reaches every list.
 */
export function tenantsReached(change: Change): readonly (string | null)[] | null {
  return change.tenants ? [null, ...change.tenants] : null;
}

export function routeChange(
  change: Change,
  plan: ListPlan,
  list: ListState,
  read?: StoredRead,
): Route {
  if (readChanged(change, plan)) return "whole";
  if (mayRuleOut(change, plan, list)) {
    // A deleted row the list does not hold needs nothing more.
    if (change.op === "delete") return "skip";
    if (!read) return "read";
    const { row } = read;
    if (row === null || (row !== undefined && !plan.admits(row))) return "skip";
  }
  return needsWhole(change, plan) ? "whole" : "rows";
}

/**
 * Whether a change to a table the list reads may change what it shows: any
 * change to a table read whole, and to one read by column, an insert, a
 * delete, or an update that may touch one of those columns.
 */
export function readChanged(change: Change, plan: ListPlan): boolean {
  if (!plan.reads.has(change.table)) return false;
  const columns = plan.readColumns.get(change.table);
  if (!columns || change.op !== "update" || change.changedFields === null) {
    return true;
  }
  return change.changedFields.some(
    (field) => field === "id" || columns.has(field),
  );
}

/**
 * Whether the list can be left alone when its own steps reject the row: its
 * scope declares its tenant, and every other table it reads is declared, so
 * a change there re-runs it; it does not hold the row; no re-run that may
 * have read the row's old state is under way; and a row it never held
 * cannot move its page (only an insert can say that of a page past the
 * first).
 */
function mayRuleOut(change: Change, plan: ListPlan, list: ListState): boolean {
  return (
    plan.tenant !== null &&
    !list.holds &&
    !list.rerunning &&
    (change.op === "insert" || !plan.hasOffset)
  );
}

function needsWhole(change: Change, plan: ListPlan): boolean {
  // A new row changes a list only when it passes the list's scoped filter,
  // which the insert probe asks first, whatever page the list shows. What a
  // reader may see of the rows already there changes with the tables the
  // scope reads, whose own changes re-run the list.
  if (change.op === "insert") return false;
  if (change.op !== "update") return true;
  if (plan.hasOffset || plan.hasOpaqueOrder) return true;
  if (plan.hasLimit && !plan.hasStableOrder) return true;
  if (change.changedFields === null) return true;
  return change.changedFields.some(
    (field) => field === "id" || plan.orderFields.has(field),
  );
}

/** The plan of a list built from its query, the client's steps and its SQL. */
export function listPlan(
  query: QueryChain<any>,
  steps: readonly QueryStep[] | undefined,
  sql: string,
  tenant: string | null,
  reads: Iterable<string>,
): ListPlan {
  const orderFields = new Set<string>();
  const hasLimit = /\blimit\b/i.test(sql);
  // Knex keeps a builder's limit here; a client query always has one.
  const limit = (query.exec?.() as { _single?: { limit?: unknown } } | undefined)
    ?._single?.limit;
  let hasOffset = /\boffset\b/i.test(sql);
  for (const step of steps ?? []) {
    if (step.method === "offset" && Number(step.args[0]) > 0) hasOffset = true;
    if (step.method === "orderBy" && typeof step.args[0] === "string") {
      orderFields.add(step.args[0]);
    }
    if (
      step.method === "search" &&
      typeof step.args[0] === "string" &&
      step.args[0].trim().length > 0
    ) {
      const searchFields = query.__modelClass.searchFields ?? [];
      for (const field of searchFields) orderFields.add(field);
    }
  }
  const orderClause = sql.match(
    /\border\s+by\s+(.+?)(?:\s+limit\b|\s+offset\b|$)/i,
  )?.[1];
  const parsedOrderFields = new Set<string>();
  let hasOpaqueOrder = false;
  if (orderClause) {
    for (const term of orderClause.split(",")) {
      const match = term.trim().match(
        /^(?:(?:"[^"]+"|[a-zA-Z_]\w*)\.)?(?:"([^"]+)"|([a-zA-Z_]\w*))(?:\s+(?:asc|desc))?(?:\s+nulls\s+(?:first|last))?$/i,
      );
      const field = match?.[1] ?? match?.[2];
      if (!field || !orderFields.has(field)) {
        hasOpaqueOrder = true;
        break;
      }
      parsedOrderFields.add(field);
    }
    if (parsedOrderFields.size !== orderFields.size) hasOpaqueOrder = true;
    if (!parsedOrderFields.has("id")) hasOpaqueOrder = true;
  }
  const tables = new Set<string>();
  const readColumns = new Map<string, Set<string>>();
  const whole = new Set<string>();
  for (const entry of reads) {
    const [table, column] = entry.split(".") as [string, string | undefined];
    tables.add(table);
    if (!column) whole.add(table);
    else readColumns.set(table, (readColumns.get(table) ?? new Set()).add(column));
  }
  for (const table of whole) readColumns.delete(table);
  return {
    tenant,
    reads: tables,
    readColumns,
    hasLimit,
    limit: typeof limit === "number" ? limit : null,
    hasOffset,
    hasOpaqueOrder,
    hasStableOrder:
      Boolean(orderClause) &&
      !hasOpaqueOrder &&
      parsedOrderFields.has("id"),
    orderFields,
    admits: filterOf(steps, query.__modelClass?.__schema),
  };
}

// Every table's own columns, which a model's schema leaves out.
const BUILTIN_COLUMNS: SchemaDefinition = {
  id: "string",
  createdAt: "datetime",
  updatedAt: "datetime",
};

/**
 * The query's own steps as a test on one stored row. A client's predicates
 * reach SQL as one AND group beside the scope, so a plain equality, list or
 * null step that rejects a row rejects it for the query; an `orWhere` can
 * admit what the others reject. Only a column the model declares as text, a
 * reference or a number is compared, and only with a value of that type: a
 * json value, a numeric read back as text ("5.00") and an undeclared column
 * compare by Postgres's own rules, so those steps, and the scope, are left
 * to the scoped read. The test only ever rules a query out.
 */
function filterOf(
  steps: readonly QueryStep[] | undefined,
  schema: SchemaDefinition | undefined,
): (row: Record<string, unknown>) => boolean {
  const tests: Array<(row: Record<string, unknown>) => boolean> = [];
  const typeOf = (name: unknown) => {
    if (typeof name !== "string" || !schema) return undefined;
    if (Object.hasOwn(schema, name)) return schema[name];
    return Object.hasOwn(BUILTIN_COLUMNS, name) ? BUILTIN_COLUMNS[name] : undefined;
  };
  const kindOf = (name: unknown): "string" | "number" | null => {
    const type = typeOf(name);
    if (type === "string" || type === "text") return "string";
    if (typeof type === "object" && type?.kind === "ref") return "string";
    if (type === "integer" || type === "number") return "number";
    return null;
  };
  // A stored NULL equals nothing; a stored value of another type is left to SQL.
  const differs = (stored: unknown, value: string | number) =>
    stored === null || (typeof stored === typeof value && stored !== value);
  const isNull = (name: unknown) => {
    if (typeof name === "string" && typeOf(name) !== undefined) {
      tests.push((row) => row[name] === undefined || row[name] === null);
    }
  };
  const equals = (name: unknown, value: unknown) => {
    if (value === null) return isNull(name);
    const kind = kindOf(name);
    if (kind !== null && typeof name === "string" && typeof value === kind) {
      tests.push((row) => !differs(row[name], value as string | number));
    }
  };
  for (const step of steps ?? []) {
    const [name, ...rest] = step.args ?? [];
    switch (step.method) {
      case "where":
      case "andWhere":
        if (name && typeof name === "object" && !("__nested" in name)) {
          for (const [field, value] of Object.entries(name)) {
            equals(field, value);
          }
        } else if (rest.length === 1) equals(name, rest[0]);
        else if (rest.length === 2 && rest[0] === "=") equals(name, rest[1]);
        break;
      case "whereIn": {
        const values = rest[0];
        const kind = kindOf(name);
        if (
          kind === null ||
          typeof name !== "string" ||
          !Array.isArray(values) ||
          !values.every((value) => typeof value === kind)
        ) {
          break;
        }
        tests.push((row) => values.some((value) => !differs(row[name], value)));
        break;
      }
      case "whereNull":
        isNull(name);
        break;
      case "whereNotNull":
        // A json column reads a stored JSON null back as null.
        if (typeOf(name) !== undefined && typeOf(name) !== "json") {
          tests.push((row) => row[name as string] !== null);
        }
        break;
      default:
        if (step.method.startsWith("orWhere")) return () => true;
    }
  }
  return (row) => tests.every((test) => test(row));
}
