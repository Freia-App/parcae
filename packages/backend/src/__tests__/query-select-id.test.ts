/**
 * `prepareClientQuery` must force `id` into client select projections.
 *
 * Rows hydrated without their id get a FRESH generated one per read
 * (the Model constructor falls back to `generateId()`), so a client
 * that fetched `select("project", "user")` and later calls
 * `row.remove()` targets a phantom id the DB never stored — a 404 that
 * looks like data corruption. Cost a full on-device debugging session
 * in the Lynx app before it was traced here.
 */

import { describe, expect, it } from "vitest";
import { prepareClientQuery } from "../services/query-subscription";
import { createTestAdapter } from "./adapter-test";

const ListModel = {
  type: "list",
  __schema: { user: "string", project: "string" },
} as any;

function prepare(steps: unknown) {
  const { adapter, calls } = createTestAdapter();
  prepareClientQuery({
    ModelClass: ListModel,
    scopeResult: { user: "u1" },
    rawSteps: steps,
    modelByType: new Map([["list", ListModel]]),
    adapter,
  });
  return calls;
}

describe("prepareClientQuery select-id projection", () => {
  it("prepends id to a select that omits it", () => {
    const calls = prepare([{ method: "select", args: ["project", "user"] }]);
    const select = calls.find((c) => c.method === "select");
    expect(select?.args).toEqual(["id", "project", "user"]);
  });

  it("leaves a select that already includes id untouched", () => {
    const calls = prepare([{ method: "select", args: ["id", "project"] }]);
    const select = calls.find((c) => c.method === "select");
    expect(select?.args).toEqual(["id", "project"]);
  });

  it("handles array-form select args", () => {
    const calls = prepare([{ method: "select", args: [["project", "user"]] }]);
    const select = calls.find((c) => c.method === "select");
    expect(select?.args).toEqual(["id", "project", "user"]);
  });

  it("does not fabricate a select step when the client sent none", () => {
    const calls = prepare([{ method: "where", args: [{ project: "p1" }] }]);
    expect(calls.find((c) => c.method === "select")).toBeUndefined();
  });
});

function prepared(steps: unknown) {
  const { adapter } = createTestAdapter();
  return prepareClientQuery({
    ModelClass: ListModel,
    scopeResult: { user: "u1" },
    rawSteps: steps,
    modelByType: new Map([["list", ListModel]]),
    adapter,
  });
}

describe("prepareClientQuery sort tie-break", () => {
  const orders = (steps: unknown) =>
    prepared(steps)
      .steps.filter((s: { method: string }) => s.method === "orderBy")
      .map((s: { args: unknown[] }) => s.args);

  it("ends a sort of plain columns with id, in the last key's direction", () => {
    expect(
      orders([
        { method: "orderBy", args: ["project", "asc"] },
        { method: "orderBy", args: ["user", "desc"] },
      ]),
    ).toEqual([["project", "asc"], ["user", "desc"], ["id", "desc"]]);
    expect(orders([{ method: "orderBy", args: ["user"] }])).toEqual([
      ["user"],
      ["id", "asc"],
    ]);
  });

  it("leaves a sort it cannot read, one already ending on id, and no sort alone", () => {
    expect(orders([{ method: "orderBy", args: [[{ column: "user" }]] }])).toEqual([
      [[{ column: "user" }]],
    ]);
    expect(
      orders([
        { method: "search", args: ["ann"] },
        { method: "orderBy", args: ["user", "asc"] },
      ]),
    ).toEqual([["user", "asc"]]);
    expect(
      orders([
        { method: "orderBy", args: ["id", "desc"] },
        { method: "orderBy", args: ["user", "asc"] },
      ]),
    ).toEqual([["id", "desc"], ["user", "asc"]]);
    expect(orders([{ method: "where", args: [{ project: "p1" }] }])).toEqual([]);
  });

  it("leaves a query already at the step cap as it is, so it is not refused", () => {
    const steps = [
      ...Array.from({ length: 99 }, (_, i) => ({
        method: "where",
        args: [{ project: `p${i}` }],
      })),
      { method: "orderBy", args: ["user", "desc"] },
    ];
    expect(prepared(steps).steps).toHaveLength(100);
  });
});

describe("prepareClientQuery selected columns", () => {
  const columns = (steps: unknown) => prepared(steps).columns;

  it("names the columns a select asks for, with id, and every column otherwise", () => {
    expect(columns([{ method: "select", args: ["project"] }])).toEqual(
      new Set(["id", "project"]),
    );
    expect(columns([{ method: "select", args: [["project", "user"]] }])).toEqual(
      new Set(["id", "project", "user"]),
    );
    expect(columns([{ method: "select", args: ["*"] }])).toBeNull();
    expect(columns([{ method: "where", args: [{ project: "p1" }] }])).toBeNull();
  });
});
