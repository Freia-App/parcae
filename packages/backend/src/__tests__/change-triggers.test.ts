/**
 * Unit tests for the LISTEN/NOTIFY trigger DDL helpers.
 *
 * Most don't touch Postgres: they validate the SQL templates. Real trigger
 * correctness is covered by the integration suite when Postgres is available,
 * and the second-run case below runs against it.
 */

import { afterEach, describe, expect, it, vi } from "vitest";

import {
  TRIGGER_FUNCTION_NAME,
  TRIGGER_FUNCTION_VERSION,
  createTriggerSql,
  ensureChangeTriggers,
  triggerFunctionSql,
  triggerName,
  verifyChangeTriggers,
} from "../services/change-triggers";
import {
  createPostgresTestDatabase,
  describePostgres,
  type PostgresTestDatabase,
} from "./postgres-test";

describe("triggerFunctionSql", () => {
  it("creates the parcae_change_notify function with changed fields", () => {
    const sql = triggerFunctionSql();
    expect(sql).toContain(`CREATE OR REPLACE FUNCTION ${TRIGGER_FUNCTION_NAME}`);
    expect(sql).toContain("pg_notify('parcae_change'");
    expect(sql).toContain("'table'");
    expect(sql).toContain("'op'");
    expect(sql).toContain("'id'");
    expect(sql).toContain("'changedFields'");
    expect(sql).toContain("jsonb_each(to_jsonb(NEW))");
    expect(sql).toContain("IS DISTINCT FROM");
  });

  it("keeps the marker the release before tenants checks at start", () => {
    // An old task starting after a new release's schema step must still find
    // this exact string in the function, or it refuses to start.
    expect(triggerFunctionSql()).toContain("-- parcae_change_notify:v2");
  });

  it("handles DELETE by reading OLD.id, INSERT/UPDATE by NEW.id", () => {
    const sql = triggerFunctionSql();
    expect(sql).toContain("IF TG_OP = 'DELETE' THEN");
    expect(sql).toContain("row_id := OLD.id");
    expect(sql).toContain("row_id := NEW.id");
  });
});

describe("createTriggerSql", () => {
  it("prefixes the trigger name with the table for namespacing", () => {
    expect(triggerName("posts")).toBe("parcae_change_posts");
    expect(triggerName("projectAssets")).toBe(
      "parcae_change_projectassets",
    );
  });

  it("sanitizes hyphens in kebab-case table names", () => {
    expect(triggerName("chat-messages")).toBe("parcae_change_chat_messages");
    expect(triggerName("priority-walkthroughs")).toBe(
      "parcae_change_priority_walkthroughs",
    );
  });

  it("replaces the trigger atomically so installation is idempotent", () => {
    const sql = createTriggerSql("posts");
    expect(sql).toContain('CREATE OR REPLACE TRIGGER parcae_change_posts');
    expect(sql).toContain('AFTER INSERT OR UPDATE OR DELETE ON "posts"');
    expect(sql).toContain('FOR EACH ROW EXECUTE FUNCTION parcae_change_notify()');
  });

  it("passes a table's tenant column to the function", () => {
    expect(createTriggerSql("tasks", "org")).toContain(
      "FOR EACH ROW EXECUTE FUNCTION parcae_change_notify('org')",
    );
  });

  it("quotes only the table name in DDL, not the sanitized trigger name", () => {
    const sql = createTriggerSql("chat-messages");
    expect(sql).toContain(
      "CREATE OR REPLACE TRIGGER parcae_change_chat_messages",
    );
    expect(sql).toContain(
      'AFTER INSERT OR UPDATE OR DELETE ON "chat-messages"',
    );
  });
});

describe("ensureChangeTriggers", () => {
  function makeKnex() {
    const calls: Array<{ sql: string; bindings?: any[] }> = [];
    return {
      raw: vi.fn(async (sql: string, bindings?: any[]) => {
        calls.push({ sql, bindings });
      }),
      _calls: calls,
    };
  }

  it("installs the function once and one trigger per table", async () => {
    const knex = makeKnex();
    await ensureChangeTriggers({
      knex,
      tables: ["posts", "users"],
    });
    expect(knex._calls).toHaveLength(4);
    expect(knex._calls[0]!.sql).toContain(
      `CREATE OR REPLACE FUNCTION ${TRIGGER_FUNCTION_NAME}`,
    );
    expect(knex._calls[1]!.sql).toContain("FROM pg_trigger");
    expect(knex._calls[2]!.sql).toContain(
      "CREATE OR REPLACE TRIGGER parcae_change_posts",
    );
    expect(knex._calls[3]!.sql).toContain(
      "CREATE OR REPLACE TRIGGER parcae_change_users",
    );
  });

  it("skips when tables array is empty (avoids issuing the function DDL pointlessly)", async () => {
    const knex = makeKnex();
    await ensureChangeTriggers({
      knex,
      tables: [],
    });
    expect(knex.raw).not.toHaveBeenCalled();
  });

  it("fails startup if the function DDL fails", async () => {
    const knex = {
      raw: vi.fn(async (sql: string) => {
        if (sql.includes("CREATE OR REPLACE FUNCTION")) {
          throw new Error("permission denied");
        }
      }),
    };
    await expect(
      ensureChangeTriggers({ knex, tables: ["posts"] }),
    ).rejects.toThrow("permission denied");
    const calls = (knex.raw as any).mock.calls as any[];
    expect(calls).toHaveLength(1);
  });

  it("allows the same trigger name on different tables", async () => {
    const knex = makeKnex();
    await ensureChangeTriggers({
      knex,
      tables: ["chat-messages", "chat_messages"],
    });
    expect(knex.raw).toHaveBeenCalledTimes(4);
  });

  it("fails if a table trigger cannot be installed", async () => {
    let attempt = 0;
    const knex = {
      raw: vi.fn(async (sql: string) => {
        if (
          sql.includes("CREATE OR REPLACE TRIGGER parcae_change_posts") &&
          attempt++ === 0
        ) {
          throw new Error("syntax error");
        }
      }),
    };
    await expect(
      ensureChangeTriggers({ knex, tables: ["posts", "users"] }),
    ).rejects.toThrow("syntax error");
    const calls = (knex.raw as any).mock.calls as any[];
    expect(calls).toHaveLength(3);
  });
});

describePostgres("ensureChangeTriggers on Postgres", () => {
  let pg: PostgresTestDatabase;
  afterEach(async () => {
    await pg?.close();
  });

  it("a second schema run issues no trigger DDL, so a write held open on the table does not stop it", async () => {
    pg = await createPostgresTestDatabase();
    await pg.db.schema.createTable("posts", (t) => {
      t.string("id").primary();
    });
    await ensureChangeTriggers({ knex: pg.db, tables: ["posts"] });

    const writing = await pg.db.transaction();
    await writing("posts").insert({ id: "held" });
    const sent: string[] = [];
    const record = (query: { sql: string }) => sent.push(query.sql);
    pg.db.on("query", record);
    try {
      await pg.db.transaction(async (trx) => {
        await trx.raw("set local lock_timeout = '300ms'");
        await ensureChangeTriggers({ knex: trx, tables: ["posts"] });
      });
    } finally {
      pg.db.off("query", record);
      await writing.rollback();
    }
    expect(sent.some((sql) => sql.includes("FROM pg_trigger"))).toBe(true);
    expect(
      sent.filter((sql) => sql.includes("CREATE OR REPLACE TRIGGER")),
    ).toEqual([]);
    await expect(
      verifyChangeTriggers({ knex: pg.db, tables: ["posts"] }),
    ).resolves.toBeUndefined();
  });
});

describePostgres("tenant trigger arguments across a rolling release", () => {
  let pg: PostgresTestDatabase;
  afterEach(async () => {
    await pg?.close();
  });

  const argumentsOf = async (db: PostgresTestDatabase["db"]) => {
    const { rows } = await db.raw(
      `SELECT t.tgnargs AS count, t.tgargs AS args
         FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = current_schema() AND t.tgname = 'parcae_change_tasks'`,
    );
    return rows.map((row: { count: number; args: Buffer }) =>
      row.args.toString("utf8").split("\0").slice(0, row.count),
    );
  };

  it("a trigger from before tenants still starts the app, the next schema run names the column once, and a run without the setting keeps it", async () => {
    pg = await createPostgresTestDatabase();
    await pg.db.schema.createTable("tasks", (t) => {
      t.string("id").primary();
      t.string("org");
    });
    const tenant = { column: "org", tables: ["tasks"] };
    // As the release before tenants left it: the trigger names no column.
    await ensureChangeTriggers({ knex: pg.db, tables: ["tasks"] });
    expect(await argumentsOf(pg.db)).toEqual([[]]);
    await expect(
      verifyChangeTriggers({ knex: pg.db, tables: ["tasks"] }),
    ).resolves.toBeUndefined();

    const created: string[] = [];
    const record = (query: { sql: string }) => {
      if (query.sql.includes("CREATE OR REPLACE TRIGGER")) created.push(query.sql);
    };
    pg.db.on("query", record);
    try {
      await ensureChangeTriggers({ knex: pg.db, tables: ["tasks"], tenant });
      await ensureChangeTriggers({ knex: pg.db, tables: ["tasks"], tenant });
      // A script built without the tenant setting.
      await ensureChangeTriggers({ knex: pg.db, tables: ["tasks"] });
    } finally {
      pg.db.off("query", record);
    }
    expect(created).toHaveLength(1);
    expect(await argumentsOf(pg.db)).toEqual([["org"]]);
    await expect(
      verifyChangeTriggers({ knex: pg.db, tables: ["tasks"] }),
    ).resolves.toBeUndefined();
  });
});

describe("verifyChangeTriggers", () => {
  it("accepts triggers pointing at the expected function", async () => {
    const knex = {
      raw: vi.fn(async () => ({
        rows: [
          {
            tableName: "posts",
            tableSchema: "public",
            triggerName: "parcae_change_posts",
            triggerEnabled: "O",
            triggerType: 29,
            triggerCondition: null,
            functionName: TRIGGER_FUNCTION_NAME,
            functionSchema: "public",
            functionDefinition: `${TRIGGER_FUNCTION_VERSION}; SELECT pg_notify('parcae_change', '{}')`,
          },
        ],
      })),
    };

    await expect(
      verifyChangeTriggers({ knex, tables: ["posts"] }),
    ).resolves.toBeUndefined();
  });

  it("fails with migration guidance when a trigger is missing", async () => {
    const knex = { raw: vi.fn(async () => ({ rows: [] })) };

    await expect(
      verifyChangeTriggers({ knex, tables: ["posts"] }),
    ).rejects.toThrow(
      "missing realtime triggers for posts; run schema migrations with ENSURE_SCHEMA=true",
    );
  });

  it("rejects a disabled or incorrectly shaped trigger", async () => {
    const knex = {
      raw: vi.fn(async () => ({
        rows: [
          {
            tableName: "posts",
            tableSchema: "public",
            triggerName: "parcae_change_posts",
            triggerEnabled: "D",
            triggerType: 1,
            triggerCondition: "false",
            functionName: TRIGGER_FUNCTION_NAME,
            functionSchema: "public",
            functionDefinition: "old body",
          },
        ],
      })),
    };

    await expect(
      verifyChangeTriggers({ knex, tables: ["posts"] }),
    ).rejects.toThrow("missing realtime triggers for posts");
  });
});
