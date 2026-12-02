import { describe, expect, it } from "vitest";
import type { Change } from "../services/change-bus";
import {
  listPlan,
  readChanged,
  routeChange,
  tenantsReached,
  type ListPlan,
  type ListState,
} from "../services/change-router";

const SCHEMA = { org: "string", patient: "string", status: "string" };

function plan(
  options: {
    steps?: Array<{ method: string; args: unknown[] }>;
    sql?: string;
    tenant?: string | null;
    reads?: string[];
  } = {},
): ListPlan {
  const query = { __modelClass: { __schema: SCHEMA } } as any;
  return listPlan(
    query,
    options.steps as any,
    options.sql ?? "select * from tasks",
    options.tenant === undefined ? "a" : options.tenant,
    options.reads ?? [],
  );
}

const idle: ListState = { holds: false, rerunning: false };

function change(op: Change["op"], changedFields: string[] | null = []): Change {
  return { table: "tasks", op, id: "t1", changedFields, tenants: ["a"] };
}

describe("change router", () => {
  it("reaches the lists pinned to the row's tenants and to none, or every list when it names none", () => {
    expect(tenantsReached(change("update"))).toEqual([null, "a"]);
    expect(tenantsReached({ ...change("update"), tenants: undefined })).toBe(null);
  });

  it("asks for the row before ruling a declared list out, and skips it when its own steps reject the row", () => {
    const forP1 = plan({ steps: [{ method: "where", args: ["patient", "p1"] }] });
    expect(routeChange(change("update", ["status"]), forP1, idle)).toBe("read");
    expect(
      routeChange(change("update", ["status"]), forP1, idle, {
        row: { id: "t1", patient: "p2" },
      }),
    ).toBe("skip");
    expect(
      routeChange(change("update", ["status"]), forP1, idle, {
        row: { id: "t1", patient: "p1" },
      }),
    ).toBe("rows");
    // Unreadable: the scoped read decides.
    expect(
      routeChange(change("update", ["status"]), forP1, idle, { row: undefined }),
    ).toBe("rows");
    expect(routeChange(change("delete"), forP1, idle)).toBe("skip");
  });

  it("never rules out a list with no tenant, one holding the row or one mid re-run", () => {
    const steps = [{ method: "where", args: ["patient", "p1"] }];
    const update = change("update", ["status"]);
    expect(routeChange(update, plan({ steps, tenant: null }), idle)).toBe("rows");
    expect(routeChange(update, plan({ steps }), { holds: true, rerunning: false })).toBe(
      "rows",
    );
    expect(routeChange(update, plan({ steps }), { holds: false, rerunning: true })).toBe(
      "rows",
    );
  });

  it("re-runs for what a one-row refresh cannot place", () => {
    const sorted = plan({
      tenant: null,
      steps: [{ method: "orderBy", args: ["status"] }],
      sql: 'select * from tasks order by "status" asc',
    });
    expect(routeChange(change("update", ["status"]), sorted, idle)).toBe("whole");
    expect(routeChange(change("update", null), plan({ tenant: null }), idle)).toBe(
      "whole",
    );
    expect(routeChange(change("delete"), plan({ tenant: null }), idle)).toBe("whole");
    const paged = plan({ tenant: null, sql: "select * from tasks limit 10" });
    expect(routeChange(change("update", ["status"]), paged, idle)).toBe("whole");
  });

  it("probes an insert on any list, and re-runs a list for a change to a table its scope reads", () => {
    expect(routeChange(change("insert"), plan({ tenant: null }), idle)).toBe("rows");
    const reader = plan({ reads: ["teams"] });
    const teams: Change = { ...change("update", ["members"]), table: "teams" };
    expect(routeChange(teams, reader, idle)).toBe("whole");
  });

  it("reaches a list that reads a table by column only for a change that may touch one", () => {
    // The scope reads `patients."userId"` alone.
    const byColumn = plan({ reads: ["patients.userId"] });
    const patients = (op: Change["op"], fields: string[] | null): Change => ({
      ...change(op, fields),
      table: "patients",
    });
    expect(byColumn.reads).toEqual(new Set(["patients"]));
    expect(readChanged(patients("update", ["name", "updatedAt"]), byColumn)).toBe(false);
    expect(readChanged(patients("update", ["userId"]), byColumn)).toBe(true);
    expect(readChanged(patients("update", ["id"]), byColumn)).toBe(true);
    // A new or gone row, or an update naming no columns, may change it.
    expect(readChanged(patients("insert", []), byColumn)).toBe(true);
    expect(readChanged(patients("delete", []), byColumn)).toBe(true);
    expect(readChanged(patients("update", null), byColumn)).toBe(true);
    // A table also read whole is read whole.
    const both = plan({ reads: ["patients.userId", "patients"] });
    expect(readChanged(patients("update", ["name"]), both)).toBe(true);
    expect(readChanged(patients("update", ["name"]), plan({ reads: ["teams"] }))).toBe(false);
  });
});
