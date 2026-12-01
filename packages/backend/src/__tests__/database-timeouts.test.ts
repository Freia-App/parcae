import knexFactory, { type Knex } from "knex";
import { afterEach, beforeEach, expect, it } from "vitest";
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

it("gives a serving process 2 min a statement, a job process 5 min, and the schema step only a lock wait", () => {
  expect(databaseTimeouts(false, {})).toEqual({
    statementMs: 120_000,
    idleInTransactionMs: 300_000,
  });
  expect(databaseTimeouts(true, {})).toEqual({
    statementMs: 300_000,
    idleInTransactionMs: 300_000,
  });
  expect(databaseTimeouts(true, { ENSURE_SCHEMA: "true" })).toEqual({
    lockMs: 5_000,
  });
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
  const db = pool(databaseTimeouts(true, { ENSURE_SCHEMA: "true" }));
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
  const schema = pool(databaseTimeouts(true, { ENSURE_SCHEMA: "true" }));
  expect(await setting(schema, "lock_timeout")).toBe("5s");
  await schema.transaction(async (trx) => {
    await trx.raw("set local lock_timeout = '30s'");
    const { rows } = await trx.raw("show lock_timeout");
    expect(rows[0].lock_timeout).toBe("30s");
  });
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
