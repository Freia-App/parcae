import { Model } from "@parcae/model";
import knexFactory, { type Knex } from "knex";
import { afterEach, beforeEach, expect, it } from "vitest";
import { BackendAdapter } from "../adapters/model";
import { databaseConfig, databaseTimeouts } from "../database";
import { captureLogs } from "../log";
import { observeQueries } from "../query-timing";
import { itPostgres } from "./postgres-test";

const url = process.env.PARCAE_TEST_DATABASE_URL as string;

let logs: ReturnType<typeof captureLogs>;
const pools: Knex[] = [];
beforeEach(() => {
  logs = captureLogs();
});
afterEach(async () => {
  logs.stop();
  await Promise.all(pools.splice(0).map((db) => db.destroy()));
});

function pool(timeouts: Parameters<typeof databaseConfig>[2]): Knex {
  const db = knexFactory(databaseConfig(url, 2, timeouts));
  pools.push(db);
  observeQueries(db, "write");
  return db;
}

async function setting(db: Knex, name: string): Promise<string> {
  const { rows } = await db.raw(`show ${name}`);
  return rows[0][name];
}

it("gives a serving process 2 min a statement, a job process 5 min, and a release's schema step only a lock wait", () => {
  expect(databaseTimeouts(false, {})).toEqual({
    statementMs: 120_000,
    idleInTransactionMs: 300_000,
  });
  expect(databaseTimeouts(true, {})).toEqual({
    statementMs: 300_000,
    idleInTransactionMs: 300_000,
  });
  expect(databaseTimeouts(true, { ENSURE_SCHEMA: "true" })).toEqual({});
  expect(
    databaseTimeouts(false, { ENSURE_SCHEMA: "true", SCHEMA_ONLY: "true" }),
  ).toEqual({ lockMs: 5_000 });
});

itPostgres("every session of a pool starts with its process's limits", async () => {
  const serving = pool(databaseTimeouts(false, {}));
  const jobs = pool(databaseTimeouts(true, {}));
  expect(await setting(serving, "statement_timeout")).toBe("2min");
  expect(await setting(serving, "idle_in_transaction_session_timeout")).toBe("5min");
  expect(await setting(jobs, "statement_timeout")).toBe("5min");
});

itPostgres("cancels a statement past the limit and logs one line naming it", async () => {
  const db = pool({ statementMs: 200 });
  await expect(db.raw("select pg_sleep(1)")).rejects.toMatchObject({ code: "57014" });

  expect(logs.lines.filter((l) => l.tag === "db")).toEqual([
    expect.objectContaining({
      level: "error",
      msg: "query cancelled by statement timeout",
      method: "raw",
      pool: "write",
      errorCode: "57014",
    }),
  ]);
  expect(logs.lines[0]?.durationMs).toBeGreaterThanOrEqual(200);
});

itPostgres("leaves a migration's statement to run as long as it needs", async () => {
  const db = pool(databaseTimeouts(true, { ENSURE_SCHEMA: "true", SCHEMA_ONLY: "true" }));
  expect(await setting(db, "statement_timeout")).toBe("0");
  await db.transaction(async (trx) => {
    await trx.raw("select pg_sleep(1)");
  });
  expect(logs.lines.filter((l) => l.level === "error")).toEqual([]);
});

itPostgres("a schema change behind a long read gives up past the lock limit, naming the table, while others read and write it", async () => {
  const holder = pool({});
  const other = pool({});
  const schema = pool({ lockMs: 300 });
  const table = `lock_probe_${Date.now().toString(36)}`;
  await holder.raw("create table ?? (id int)", [table]);
  const reading = await holder.transaction();
  try {
    await reading.raw("select * from ??", [table]);

    const change = schema.raw("alter table ?? add column extra int", [table]);
    await new Promise((resolve) => setTimeout(resolve, 50));
    const others = other
      .raw("insert into ?? values (1)", [table])
      .then(() => other.raw("select count(*)::int as n from ??", [table]));

    await expect(change).rejects.toMatchObject({
      code: "55P03",
      message: expect.stringContaining(`"${table}"`),
    });
    expect((await others).rows[0].n).toBe(1);
  } finally {
    await reading.rollback();
    await holder.raw("drop table ??", [table]);
  }
});

itPostgres("a migration's own lock limit holds over the schema step's", async () => {
  const schema = pool(databaseTimeouts(true, { ENSURE_SCHEMA: "true", SCHEMA_ONLY: "true" }));
  expect(await setting(schema, "lock_timeout")).toBe("5s");
  await schema.transaction(async (trx) => {
    await trx.raw("set local lock_timeout = '30s'");
    expect(await setting(trx, "lock_timeout")).toBe("30s");
  });
});

// A table with search indexes, as a release re-ensures it. A field spelled
// with its own quotes reaches only the tsvector.
class Before extends Model {
  static type = "lockprobe" as const;
  static searchFields = ["title", '"body"'];
  title = "";
  body = "";
}
Before.__schema = { title: "string", body: "string" };
class After extends Model {
  static type = "lockprobe" as const;
  static searchFields = ["title", '"body"', "body"];
  title = "";
  body = "";
}
After.__schema = { title: "string", body: "string" };

// pg_trgm lives in public, so dropping a test schema cannot take it along.
async function inSchema(
  name: string,
  timeouts: Parameters<typeof databaseConfig>[2],
): Promise<Knex> {
  const db = knexFactory({
    ...databaseConfig(url, 2, timeouts),
    searchPath: [name, "public"],
  });
  pools.push(db);
  await db.raw("create extension if not exists pg_trgm schema public");
  return db;
}

itPostgres("a schema run behind a held write skips search indexes that exist and fails on a new one", async () => {
  const schemaName = `lock_idx_${Date.now().toString(36)}`;
  const holder = pool({});
  await holder.raw("create schema ??", [schemaName]);
  const owner = await inSchema(schemaName, {});
  const schema = await inSchema(schemaName, { lockMs: 300 });
  await new BackendAdapter({ read: owner, write: owner }).ensureTable(Before);
  const writing = await owner.transaction();
  try {
    await writing("lockprobes").insert({ id: "held", title: "t", body: "b" });
    const sent: string[] = [];
    schema.on("query", (query: { sql: string }) => sent.push(query.sql));
    const adapter = new BackendAdapter({ read: schema, write: schema });

    await adapter.ensureTable(Before);
    expect(sent.filter((sql) => sql.includes("CREATE INDEX"))).toEqual([]);

    await expect(adapter.ensureTable(After)).rejects.toMatchObject({
      code: "55P03",
      message: expect.stringContaining('"lockprobes"'),
    });
  } finally {
    await writing.rollback();
    await holder.raw("drop schema ?? cascade", [schemaName]);
  }
});

itPostgres("a schema run builds the search indexes its own schema lacks when another schema has them", async () => {
  const stamp = Date.now().toString(36);
  const [first, second] = [`lock_idx_a_${stamp}`, `lock_idx_b_${stamp}`];
  const schemas = [first, second];
  const holder = pool({});
  try {
    for (const name of schemas) {
      await holder.raw("create schema ??", [name]);
      const db = await inSchema(name, {});
      await new BackendAdapter({ read: db, write: db }).ensureTable(Before);
    }
    const { rows } = await holder.raw(
      "select indexname from pg_indexes where schemaname = ? and indexname like '%\\_trgm' order by 1",
      [second],
    );
    expect(rows.map((row: { indexname: string }) => row.indexname)).toEqual([
      "lockprobes_title_trgm",
    ]);
  } finally {
    for (const name of schemas) {
      await holder.raw("drop schema if exists ?? cascade", [name]);
    }
  }
});

itPostgres("logs a transaction left idle past the limit when the server ends it", async () => {
  const db = pool({ idleInTransactionMs: 200 });
  const trx = await db.transaction();
  await trx.raw("select 1");
  await new Promise((resolve) => setTimeout(resolve, 600));
  await expect(trx.raw("select 1")).rejects.toThrow();
  await trx.rollback().catch(() => {});

  expect(
    logs.lines.find((l) => l.msg === "connection ended by idle-in-transaction timeout"),
  ).toMatchObject({ level: "error", tag: "db", idleInTransactionMs: 200, user: null });
});
