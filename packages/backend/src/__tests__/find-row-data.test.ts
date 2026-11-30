/**
 * findRowData: a server query's rows as the data hydrate builds their models
 * from, with no model built.
 */
import { Model } from "@parcae/model";
import type { Knex } from "knex";
import { afterEach, beforeEach, expect, it } from "vitest";
import { BackendAdapter, findRowData } from "../adapters/model";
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

describePostgres("findRowData", () => {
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
    await db("readings").insert([
      // A number, a date, an object and a ref.
      { id: "r1", org: "o1", takenAt: new Date("2026-01-02T03:04:05Z"), value: JSON.stringify(5.2), detail: JSON.stringify({ sourceName: "Watch" }), owner: "w1", data: JSON.stringify({}) },
      // No date, a string value, and an undeclared key in the overflow.
      { id: "r2", org: "o1", takenAt: null, value: JSON.stringify("Positive"), detail: JSON.stringify({}), owner: null, data: JSON.stringify({ note: "kept" }) },
      // Another clinic's row stays out of the query.
      { id: "r3", org: "o2", takenAt: null, value: JSON.stringify(1), detail: JSON.stringify({}), owner: null, data: JSON.stringify({}) },
    ]);
    const query = () =>
      adapter.query(ReadingM as any).where("org", "o1").orderBy("id", "asc");

    const models = await query().find();
    const rows = await findRowData(query());

    expect(rows.some((row) => row instanceof Model)).toBe(false);
    expect(rows.map((row) => row.id)).toEqual(["r1", "r2"]);
    const asModel = (m: any) => ({
      id: m.id,
      org: m.org,
      takenAt: m.takenAt,
      value: m.value,
      detail: m.detail,
      owner: m.$owner,
      note: m.note,
    });
    const asRow = (r: Record<string, any>) => ({
      id: r.id,
      org: r.org,
      takenAt: r.takenAt,
      value: r.value,
      detail: r.detail,
      owner: r.owner,
      note: r.note,
    });
    expect(rows.map(asRow)).toEqual(models.map(asModel));
    expect(rows[0]?.takenAt).toBeInstanceOf(Date);
    expect(rows[1]?.note).toBe("kept");
  });

  it("reads the same rows through a model's own where(), as app code calls it", async () => {
    await db("readings").insert([
      { id: "r1", org: "o1", takenAt: null, value: JSON.stringify(1), detail: JSON.stringify({}), owner: "w1", data: JSON.stringify({}) },
    ]);
    const Bound = ReadingM.bind(adapter as any);
    const rows = await findRowData(Bound.where("org", "o1"));
    expect(rows.map((row) => [row.id, row.owner])).toEqual([["r1", "w1"]]);
  });
});
