/**
 * findData: a server query's rows as the data hydrate builds their models
 * from, with no model built.
 */
import { Model } from "@parcae/model";
import type { Knex } from "knex";
import { afterEach, beforeEach, expect, it } from "vitest";
import { BackendAdapter } from "../adapters/model";
import {
  createPostgresTestDatabase,
  describePostgres,
  type PostgresTestDatabase,
} from "./postgres-test";

class OwnerM extends Model {
  static override type = "owner";
  static override __schema = { name: "string" } as any;
  name: string = "";
}

class ReadingM extends Model {
  static override type = "reading";
  static override __schema = {
    org: "string",
    takenAt: "datetime",
    value: "json",
    detail: "json",
    owner: { kind: "ref", target: OwnerM },
  } as any;
  org: string = "";
  takenAt: Date | null = null;
  value: unknown = null;
  detail: Record<string, unknown> = {};
  owner: string | null = null;
}

describePostgres("findData", () => {
  let database: PostgresTestDatabase;
  let db: Knex;
  let adapter: BackendAdapter;

  beforeEach(async () => {
    database = await createPostgresTestDatabase();
    db = database.db;
    adapter = new (BackendAdapter as any)({ read: db, write: db });
    await adapter.detectEngine();
    (adapter as any).registerModels([OwnerM, ReadingM]);
    await adapter.ensureAllTables([OwnerM, ReadingM]);
  });

  afterEach(async () => {
    await database.close();
  });

  it("gives each row's data exactly as its model holds it", async () => {
    const at = { createdAt: new Date("2026-01-01T00:00:00Z"), updatedAt: new Date("2026-01-01T00:00:00Z") };
    await db("readings").insert([
      // A number, a date, an object and a ref.
      { id: "r1", org: "o1", takenAt: new Date("2026-01-02T03:04:05Z"), value: JSON.stringify(5.2), detail: JSON.stringify({ sourceName: "Watch" }), owner: "w1", data: JSON.stringify({}), ...at },
      // No date, a string value, and an undeclared key in the overflow.
      { id: "r2", org: "o1", takenAt: null, value: JSON.stringify("Positive"), detail: JSON.stringify({}), owner: null, data: JSON.stringify({ note: "kept" }), ...at },
      // Another clinic's row stays out of the query.
      { id: "r3", org: "o2", takenAt: null, value: JSON.stringify(1), detail: JSON.stringify({}), owner: null, data: JSON.stringify({}) },
    ]);
    const query = () =>
      adapter.query(ReadingM as any).where("org", "o1").orderBy("id", "asc");

    const models = await query().find();
    const rows = await query().findData();

    expect(rows.some((row) => row instanceof Model)).toBe(false);
    expect(rows.map((row) => row.id)).toEqual(["r1", "r2"]);
    // Every field each model holds, the overflow key and the raw ref id
    // among them.
    expect(rows).toEqual(models.map((m: any) => m.__data));
    expect(rows[0]?.takenAt).toBeInstanceOf(Date);
    expect(rows[1]?.note).toBe("kept");
  });

  it("reads the same rows through a model's own where(), as app code calls it", async () => {
    await db("readings").insert([
      { id: "r1", org: "o1", takenAt: null, value: JSON.stringify(1), detail: JSON.stringify({}), owner: "w1", data: JSON.stringify({}) },
    ]);
    const Bound = ReadingM.bind(adapter as any);
    const rows = await Bound.where("org", "o1").findData();
    expect(rows.map((row) => [row.id, row.owner])).toEqual([["r1", "w1"]]);
  });
});
