import knexFactory from "knex";
import { afterEach, expect } from "vitest";
import { ChangeBus, type Change } from "../services/change-bus";
import {
  PARCAE_CHANGE_CHANNEL,
  TRIGGER_FUNCTION_NAME,
  TRIGGER_FUNCTION_VERSION,
  ensureChangeTriggers,
  verifyChangeTriggers,
} from "../services/change-triggers";
import {
  createPostgresTestDatabase,
  describePostgres,
  itPostgres,
  type PostgresTestDatabase,
} from "./postgres-test";

function waitForChange(
  bus: ChangeBus,
  match: (change: Change) => boolean,
  timeoutMs = 30_000,
): Promise<Change> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      unsubscribe();
      reject(new Error("no change notification arrived"));
    }, timeoutMs);
    const unsubscribe = bus.on((change) => {
      if (!match(change)) return;
      clearTimeout(timer);
      unsubscribe();
      resolve(change);
    });
  });
}

/** Exact shape of the pre-tenant v2 trigger function (no tenant/oldTenant fields). */
const OLD_TRIGGER_FUNCTION_SQL = `
CREATE OR REPLACE FUNCTION ${TRIGGER_FUNCTION_NAME}() RETURNS trigger AS $$
DECLARE
  payload json;
  row_id text;
  changed_fields json;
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
  payload := json_build_object(
    'table', TG_TABLE_NAME,
    'op', lower(TG_OP),
    'id', row_id,
    'changedFields', changed_fields
  );
  PERFORM pg_notify('${PARCAE_CHANGE_CHANNEL}', payload::text);
  IF TG_OP = 'DELETE' THEN RETURN OLD; ELSE RETURN NEW; END IF;
END;
$$ LANGUAGE plpgsql;
`;

describePostgres("change triggers — empty-string moves and rolling trigger upgrade", () => {
  let pg: PostgresTestDatabase;
  let bus: ChangeBus | null = null;

  afterEach(async () => {
    await bus?.stop();
    bus = null;
    await pg?.close();
  });

  itPostgres(
    "preserves empty-string and NULL clinic transitions (inbound-results.org '' -> clinic -> '' and NULL <-> clinic)",
    async () => {
      const table = `inbound_move_${Math.random().toString(36).slice(2, 8)}`;
      pg = await createPostgresTestDatabase();
      await pg.db.schema.createTable(table, (t) => {
        t.string("id").primary();
        t.string("org").nullable();
      });
      await ensureChangeTriggers({
        knex: pg.db,
        tables: [table],
        tenant: { column: "org", tables: [table] },
      });

      bus = new ChangeBus({
        url: process.env.PARCAE_TEST_DATABASE_URL as string,
      });
      await bus.start();

      const seen: Array<[string, string[] | undefined]> = [];
      const unsubscribe = bus.on((c) => {
        if (c.table === table) seen.push([`${c.op}:${c.id}`, c.tenants]);
      });

      // Unassigned fax (org = "") assigned to clinic A, bounced back to "",
      // and NULL -> clinic A -> NULL, whose side with no clinic reads as "".
      await pg.db(table).insert({ id: "r1", org: "" });
      await pg.db(table).where({ id: "r1" }).update({ org: "clinic-a" });
      await pg.db(table).where({ id: "r1" }).update({ org: "" });
      await pg.db(table).insert({ id: "r2", org: null });
      await pg.db(table).where({ id: "r2" }).update({ org: "clinic-a" });
      await pg.db(table).where({ id: "r2" }).update({ org: null });
      for (let i = 0; i < 100 && seen.length < 6; i++) {
        await new Promise((r) => setTimeout(r, 50));
      }
      unsubscribe();

      expect(seen).toEqual([
        ["insert:r1", [""]],
        ["update:r1", ["clinic-a", ""]],
        ["update:r1", ["", "clinic-a"]],
        ["insert:r2", []],
        ["update:r2", ["clinic-a", ""]],
        ["update:r2", ["clinic-a", ""]],
      ]);
    },
  );

  itPostgres(
    "passes verifyChangeTriggers against old pre-tenant triggers and drops zero writes while upgrading a trigger under concurrent writes",
    async () => {
      const table = `rolling_upgrade_${Math.random().toString(36).slice(2, 8)}`;
      pg = await createPostgresTestDatabase();
      await pg.db.schema.createTable(table, (t) => {
        t.string("id").primary();
        t.string("org");
      });

      // Simulate the pre-tenant release: old function body + 0-arg trigger.
      await pg.db.raw(OLD_TRIGGER_FUNCTION_SQL);
      await pg.db.raw(
        `CREATE OR REPLACE TRIGGER parcae_change_${table}
           AFTER INSERT OR UPDATE OR DELETE ON "${table}"
           FOR EACH ROW EXECUTE FUNCTION ${TRIGGER_FUNCTION_NAME}()`,
      );
      await expect(
        verifyChangeTriggers({ knex: pg.db, tables: [table] }),
      ).resolves.toBeUndefined();

      bus = new ChangeBus({
        url: process.env.PARCAE_TEST_DATABASE_URL as string,
      });
      await bus.start();

      // Separate 2-connection pool in the same schema so the held write, the
      // upgrading DDL on pg.db, and the queued write contend on Postgres locks
      // instead of pg.db's 2-slot Knex pool.
      const { rows } = await pg.db.raw("SELECT current_schema() AS schema");
      const extra = knexFactory({
        client: "pg",
        connection: process.env.PARCAE_TEST_DATABASE_URL,
        searchPath: [rows[0].schema],
        pool: { min: 1, max: 2 },
      });

      const ungrantedLocks = async () => {
        const res = await pg.db.raw(
          `SELECT count(*)::int AS n
             FROM pg_locks l
             JOIN pg_class c ON c.oid = l.relation
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = current_schema()
              AND c.relname = ?
              AND NOT l.granted`,
          [table],
        );
        return Number(res.rows[0].n);
      };

      const waitLocks = async (atLeast: number) => {
        const deadline = Date.now() + 3_000;
        while (Date.now() < deadline) {
          if ((await ungrantedLocks()) >= atLeast) return;
          await new Promise((r) => setTimeout(r, 20));
        }
        throw new Error(`expected >= ${atLeast} waiting locks on ${table}`);
      };

      try {
        const beforeArrival = waitForChange(
          bus,
          (c) => c.table === table && c.id === "before-upgrade",
        );
        const afterArrival = waitForChange(
          bus,
          (c) => c.table === table && c.id === "after-upgrade",
        );

        // 1. Open write runs against the old 0-arg trigger and holds ROW EXCLUSIVE.
        const writing = await extra.transaction();
        await writing(table).insert({ id: "before-upgrade", org: "clinic-a" });

        // 2. New release upgrades the function + trigger ('org'); blocks behind `writing`.
        const upgrading = ensureChangeTriggers({
          knex: pg.db,
          tables: [table],
          tenant: { column: "org", tables: [table] },
        });
        await waitLocks(1);

        // 3. Second write queues behind CREATE OR REPLACE TRIGGER.
        const queued = extra(table)
          .insert({ id: "after-upgrade", org: "clinic-a" })
          .then(() => undefined);
        await waitLocks(2);

        // 4. Commit the held write; upgrade finishes, then queued write runs on new trigger.
        await writing.commit();
        await upgrading;
        await queued;

        const [before, after] = await Promise.all([beforeArrival, afterArrival]);
        // Pre-upgrade write fails open (no tenant field); post-upgrade carries clinic-a.
        expect(before.tenants).toBeUndefined();
        expect(after.tenants).toEqual(["clinic-a"]);
      } finally {
        await extra.destroy();
      }
    },

  );
});
