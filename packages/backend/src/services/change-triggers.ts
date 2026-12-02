/**
 * Trigger DDL for the LISTEN/NOTIFY change capture path.
 *
 * The `parcae_change_notify()` trigger function emits a JSON payload
 * on the `parcae_change` channel for every INSERT/UPDATE/DELETE that
 * fires the per-table trigger. The payload includes:
 *   - `table` — name of the table being written
 *   - `op` — `"insert" | "update" | "delete"`
 *   - `id` — primary key (always present, NEW.id on insert/update,
 *            OLD.id on delete)
 *   - `changedFields` — top-level columns whose values changed on UPDATE
 *   - `tenant`, `oldTenant` — on a table whose trigger names its tenant
 *     column, that column's value after and before the write (null where
 *     the write has no such side: an insert has no before, a delete no
 *     after). Absent on every other table.
 *
 * Triggers are installed during schema setup and verified before a server
 * starts listening. `CREATE OR REPLACE` keeps schema installation idempotent
 * without opening a drop/recreate gap where committed writes go unseen.
 *
 * Why a STATEMENT-LEVEL trigger isn't enough: it fires once per
 * statement, not once per row. For a multi-row `UPDATE` we want one
 * change notification per affected id so subscribers can prune by
 * id without re-querying for every row. Row-level triggers have a
 * higher per-write cost, but the workload we care about (one-write-
 * per-tick UI gestures, plus job-driven batches) is dominated by
 * single-row writes.
 */

export const TRIGGER_FUNCTION_NAME = "parcae_change_notify";
export const TRIGGER_PREFIX = "parcae_change_";
export const PARCAE_CHANGE_CHANNEL = "parcae_change";
// The release before tenants checks every trigger's function for this exact
// marker at start, so it stays while the payload only gains fields: an old
// task starting after a new release's schema step must still pass.
export const TRIGGER_FUNCTION_VERSION = "parcae_change_notify:v2";

/**
 * SQL for the trigger function. Postgres queues NOTIFY delivery until commit,
 * so rolled-back writes never reach listeners and no application-side
 * transaction tagging or deduplication is needed.
 */
export function triggerFunctionSql(): string {
  return `
CREATE OR REPLACE FUNCTION ${TRIGGER_FUNCTION_NAME}() RETURNS trigger AS $$
DECLARE
  payload json;
  row_id text;
  changed_fields json;
  tenant text;
  old_tenant text;
BEGIN
  -- ${TRIGGER_FUNCTION_VERSION}
  IF TG_OP = 'DELETE' THEN
    row_id := OLD.id;
  ELSE
    row_id := NEW.id;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    SELECT COALESCE(json_agg(field), '[]'::json)
      INTO changed_fields
      FROM (
        SELECT next.key AS field
          FROM jsonb_each(to_jsonb(NEW)) AS next
         WHERE next.value IS DISTINCT FROM (to_jsonb(OLD) -> next.key)
      ) AS changed;
  ELSE
    changed_fields := '[]'::json;
  END IF;
  IF TG_NARGS = 0 THEN
    payload := json_build_object(
      'table', TG_TABLE_NAME,
      'op', lower(TG_OP),
      'id', row_id,
      'changedFields', changed_fields
    );
  ELSE
    -- The trigger's argument names the tenant column. Reading the one column
    -- keeps a wide row from being serialised on every insert and delete.
    IF TG_OP <> 'DELETE' THEN
      EXECUTE format('SELECT ($1).%I::text', TG_ARGV[0]) INTO tenant USING NEW;
    END IF;
    IF TG_OP <> 'INSERT' THEN
      EXECUTE format('SELECT ($1).%I::text', TG_ARGV[0]) INTO old_tenant USING OLD;
    END IF;
    payload := json_build_object(
      'table', TG_TABLE_NAME,
      'op', lower(TG_OP),
      'id', row_id,
      'changedFields', changed_fields,
      'tenant', tenant,
      'oldTenant', old_tenant
    );
  END IF;
  PERFORM pg_notify('${PARCAE_CHANGE_CHANNEL}', payload::text);
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  ELSE
    RETURN NEW;
  END IF;
END;
$$ LANGUAGE plpgsql;
  `.trim();
}

// Hyphens are legal in quoted table names but not in unquoted
// trigger identifiers, so kebab-case tables (`chat-messages`)
// would emit `parcae_change_chat-messages` and Postgres would
// reject the DROP/CREATE with `syntax error at or near "-"`.
// Sanitize once at the boundary so callers can use bare names.
export function triggerName(table: string): string {
  return `${TRIGGER_PREFIX}${table.replaceAll("-", "_")}`.toLowerCase();
}

/**
 * Per-table trigger SQL. AFTER INSERT/UPDATE/DELETE fires after the
 * write is committed inside the trx — the pg_notify is then queued
 * onto the COMMIT boundary by Postgres itself, so listeners only see
 * the event if the trx actually committed (rolled-back trxs leak
 * nothing). Row-level so multi-row UPDATEs surface every affected id.
 * A table with a tenant column passes its name, so its changes say which
 * tenant they touched.
 */
export function createTriggerSql(table: string, tenantColumn?: string): string {
  const name = triggerName(table);
  const args = tenantColumn ? `'${tenantColumn.replaceAll("'", "''")}'` : "";
  return `CREATE OR REPLACE TRIGGER ${name}
    AFTER INSERT OR UPDATE OR DELETE ON "${table}"
    FOR EACH ROW EXECUTE FUNCTION ${TRIGGER_FUNCTION_NAME}(${args})`;
}

interface ChangeTriggerTables {
  knex: any;
  tables: string[];
  /** The tenant column, and the tables among `tables` that have it. */
  tenant?: { column: string; tables: readonly string[] };
}

/**
 * Install the trigger function + per-table trigger via the given
 * knex instance. Idempotent — safe to call multiple times.
 *
 * Trigger installation is part of the realtime contract. Failures propagate
 * so an app cannot start while silently missing its only change source.
 */
export async function ensureChangeTriggers(
  opts: ChangeTriggerTables,
): Promise<void> {
  if (opts.tables.length === 0) return;

  await opts.knex.raw(triggerFunctionSql());

  // CREATE OR REPLACE TRIGGER waits for a lock behind every open write on its
  // table and holds that table's writes behind it, so a release creates only
  // the triggers that are missing, or that do not yet name the tenant column
  // of a table that has one. A trigger naming a column is never stripped: a
  // script built without the tenant setting leaves it as it found it.
  const installed = await installedTriggers(opts.knex, opts.tables);
  const column = opts.tenant?.column;
  const tenantTables = new Set(opts.tenant?.tables ?? []);
  for (const table of opts.tables) {
    const tenant = column && tenantTables.has(table) ? column : undefined;
    const args = installed.get(table);
    if (args && (!tenant || (args.length === 1 && args[0] === tenant))) {
      continue;
    }
    await opts.knex.raw(createTriggerSql(table, tenant));
  }
}

/**
 * Fail startup when migrations have not installed the required triggers.
 * A trigger that does not name a tenant column passes: its changes reach
 * every list of the table, as they did before tenants.
 */
export async function verifyChangeTriggers(opts: {
  knex: any;
  tables: string[];
}): Promise<void> {
  if (opts.tables.length === 0) return;
  const installed = await installedTriggers(opts.knex, opts.tables);
  const missing = opts.tables.filter((table) => !installed.has(table));
  if (missing.length > 0) {
    throw new Error(
      `changeTriggers: missing realtime triggers for ${missing.join(", ")}; run schema migrations with ENSURE_SCHEMA=true`,
    );
  }
}

/**
 * Each table's enabled trigger on the current function, with the arguments
 * it passes. A table whose trigger is absent, disabled or another function's
 * is left out.
 */
async function installedTriggers(
  knex: any,
  tables: string[],
): Promise<Map<string, string[]>> {
  const response = await knex.raw(
    `SELECT c.relname AS "tableName",
            n.nspname AS "tableSchema",
            t.tgname AS "triggerName",
            t.tgenabled AS "triggerEnabled",
            t.tgtype AS "triggerType",
            t.tgqual AS "triggerCondition",
            t.tgnargs AS "argumentCount",
            t.tgargs AS "arguments",
            p.proname AS "functionName",
            pn.nspname AS "functionSchema",
            pg_get_functiondef(p.oid) AS "functionDefinition"
       FROM pg_trigger t
       JOIN pg_class c ON c.oid = t.tgrelid
       JOIN pg_namespace n ON n.oid = c.relnamespace
       JOIN pg_proc p ON p.oid = t.tgfoid
       JOIN pg_namespace pn ON pn.oid = p.pronamespace
      WHERE n.nspname = current_schema()
        AND NOT t.tgisinternal
        AND c.relname = ANY(?)`,
    [tables],
  );
  const installed = new Map<string, string[]>();
  for (const row of (response?.rows ?? response ?? []) as Record<
    string,
    unknown
  >[]) {
    if (
      row.triggerName === triggerName(String(row.tableName)) &&
      row.functionName === TRIGGER_FUNCTION_NAME &&
      row.functionSchema === row.tableSchema &&
      (row.triggerEnabled === "O" || row.triggerEnabled === "A") &&
      Number(row.triggerType) === 29 &&
      row.triggerCondition === null &&
      typeof row.functionDefinition === "string" &&
      row.functionDefinition.includes(TRIGGER_FUNCTION_VERSION) &&
      row.functionDefinition.includes(`pg_notify('${PARCAE_CHANGE_CHANNEL}'`)
    ) {
      installed.set(String(row.tableName), triggerArguments(row));
    }
  }
  return installed;
}

/** `pg_trigger.tgargs` holds each argument followed by a zero byte. */
function triggerArguments(row: Record<string, unknown>): string[] {
  const count = Number(row.argumentCount ?? 0);
  if (count === 0 || !Buffer.isBuffer(row.arguments)) return [];
  return row.arguments.toString("utf8").split("\0").slice(0, count);
}
