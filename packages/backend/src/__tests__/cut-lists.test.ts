import type { QueryStep } from "@parcae/model";
import { afterEach, describe, expect, it, vi } from "vitest";
import { log } from "../log";
import { prepareClientQuery, runQueryStatic } from "../services/query-subscription";
import { createMockModel, createTestAdapter } from "./adapter-test";

// A list that left rows out looks whole on a screen that reads only the
// rows, so the server is the one that has to say it.

const Medicine = createMockModel("medicine", { name: "string" });

async function answered(steps: QueryStep[], total: number) {
  const warn = vi.spyOn(log, "warn").mockImplementation(() => {});
  warn.mockClear();
  const { adapter } = createTestAdapter({ maxClientQueryLimit: 1_000 });
  const prep = prepareClientQuery({
    ModelClass: Medicine,
    scopeResult: { org: "o1" },
    rawSteps: steps,
    modelByType: new Map([["medicine", Medicine]]),
    adapter,
  });
  await runQueryStatic({
    prep: {
      ...prep,
      query: { find: async () => [] } as any,
      countQuery: { count: async () => total } as any,
    },
    user: null,
    adapter,
  });
  return warn.mock.calls;
}

const everything: QueryStep[] = [{ method: "clearLimit", args: [] }];
const page: QueryStep[] = [
  { method: "limit", args: [100] },
  { method: "offset", args: [100] },
];

describe("a list cut short", () => {
  afterEach(() => vi.restoreAllMocks());

  it("is reported when the client named no size", async () => {
    expect(await answered([], 26)).toEqual([
      ["list cut short", { model: "medicine", total: 26, sent: 25, cap: "default" }],
    ]);
    expect(await answered([], 25)).toEqual([]);
  });

  it("is reported when the client asked for everything and passed the ceiling", async () => {
    const line = [
      "list cut short",
      { model: "medicine", total: 1_001, sent: 1_000, cap: "ceiling" },
    ];
    expect(await answered(everything, 1_001)).toEqual([line]);
    expect(
      await answered([{ method: "limit", args: [5_000] }], 1_001),
    ).toEqual([line]);
  });

  it("is reported before it happens, near the ceiling", async () => {
    expect(await answered(everything, 801)).toEqual([
      ["list near its ceiling", { model: "medicine", total: 801, ceiling: 1_000 }],
    ]);
    expect(await answered(everything, 800)).toEqual([]);
  });

  it("is not reported for a page the client asked for", async () => {
    expect(await answered(page, 50_000)).toEqual([]);
  });
});
