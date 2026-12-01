import { beforeEach, describe, expect, it, vi } from "vitest";
import type { AddressInfo } from "node:net";
import {
  captureLogs,
  createServer_,
  judgeToken,
  log,
  withLogContext,
  type AuthSetupContext,
  type Config,
} from "@parcae/backend";

const mocks = vi.hoisted(() => ({
  getUser: vi.fn(),
  memberships: vi.fn().mockResolvedValue({ data: [] }),
  verifyToken: vi.fn(),
  verifyWebhook: vi.fn(),
}));

vi.mock("@clerk/backend", () => ({
  createClerkClient: () => ({
    users: {
      getUser: mocks.getUser,
      getOrganizationMembershipList: mocks.memberships,
    },
  }),
  verifyToken: mocks.verifyToken,
}));

vi.mock("svix", () => ({
  Webhook: class {
    verify = mocks.verifyWebhook;
  },
}));

import { clerk } from "../index.js";

const config = {
  secretKey: "sk_test",
  publishableKey: "pk_test",
};

beforeEach(() => {
  vi.clearAllMocks();
  mocks.memberships.mockResolvedValue({ data: [] });
  mocks.verifyToken.mockResolvedValue({ sub: "user_1" });
});

describe("clerk server adapter", () => {
  it("passes authorized parties to Clerk token verification", async () => {
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    const authorizedParties = ["https://app.example.com"];
    const auth = clerk({ ...config, authorizedParties });
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toEqual({
      user: { id: "user_1" },
    });
    expect(mocks.verifyToken).toHaveBeenCalledWith("token", {
      secretKey: "sk_test",
      authorizedParties,
    });
  });

  it("carries the token's expiry onto the session so a socket session ends with it", async () => {
    mocks.verifyToken.mockResolvedValue({ sub: "user_1", exp: 1_900_000_060 });
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    const auth = clerk(config);
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toEqual({
      user: { id: "user_1" },
      expiresAt: 1_900_000_060_000,
    });
  });

  it("logs why it refused a token, once a minute per user and reason", async () => {
    const now = vi.spyOn(Date, "now").mockReturnValue(1_900_000_090_000);
    const logs = captureLogs();
    mocks.verifyToken.mockRejectedValue(
      Object.assign(new Error("JWT is expired"), { reason: "token-expired" }),
    );
    const claims = Buffer.from(
      JSON.stringify({ sub: "user_9", exp: 1_900_000_060 }),
    ).toString("base64url");
    const token = `header.${claims}.signature`;
    const auth = clerk(config);
    await auth.setup(setupContext());

    // Inside a socket hello's frame, as the server resolves it.
    await withLogContext(
      { ip: "203.0.113.9", app: "mobile", appVersion: "2.47.0", trigger: "socket" },
      async () => {
        await expect(auth.resolveToken(token)).resolves.toBeNull();
        await expect(auth.resolveToken(token)).resolves.toBeNull();
      },
    );
    expect(logs.lines).toHaveLength(1);
    expect(logs.lines[0]).toMatchObject({
      level: "warn",
      tag: "parcae/auth-clerk",
      msg: "token refused",
      reason: "token-expired",
      user: "user_9",
      expiredAgoMs: 30_000,
      ip: "203.0.113.9",
      app: "mobile",
      appVersion: "2.47.0",
    });

    now.mockReturnValue(1_900_000_150_001);
    await auth.resolveToken(token);
    expect(logs.lines).toHaveLength(2);
    logs.stop();
    now.mockRestore();
  });

  it("names Clerk's reason, or a failed provision, to the hello judging the token", async () => {
    mocks.verifyToken.mockRejectedValueOnce(
      Object.assign(new Error("JWT is expired"), { reason: "token-expired" }),
    );
    const auth = clerk(config);
    await auth.setup(setupContext());
    const expired = await judgeToken(() => auth.resolveToken("header.e30.sig"));
    expect(expired.refusal).toEqual({ reason: "token-expired" });

    mocks.getUser.mockRejectedValueOnce(new Error("Clerk unavailable"));
    const unprovisioned = await judgeToken(() =>
      auth.resolveToken("header.e30.sig"),
    );
    expect(unprovisioned.refusal).toEqual({
      reason: "provision-failed",
      errorName: "Error",
    });
  });

  it("names why a verified token gave no session", async () => {
    const logs = captureLogs();
    mocks.verifyToken.mockResolvedValue({});
    const auth = clerk(config);
    await auth.setup(setupContext());
    await expect(auth.resolveToken("header.e30.sig")).resolves.toBeNull();
    expect(logs.lines.map((l) => l.reason)).toEqual(["token-without-sub"]);
    logs.stop();
  });

  it("caps a minute's refusal lines however many user ids the tokens claim", async () => {
    const now = vi.spyOn(Date, "now").mockReturnValue(1_900_000_000_000);
    const logs = captureLogs();
    mocks.verifyToken.mockRejectedValue(
      Object.assign(new Error("bad signature"), {
        reason: "token-invalid-signature",
      }),
    );
    const auth = clerk(config);
    await auth.setup(setupContext());
    for (let i = 0; i < 60; i++) {
      const claims = Buffer.from(
        JSON.stringify({ sub: `user_${i}`, exp: 1_900_000_060 }),
      ).toString("base64url");
      await auth.resolveToken(`header.${claims}.signature`);
    }
    expect(logs.lines).toHaveLength(50);
    expect(logs.lines[0]).toMatchObject({
      msg: "token refused",
      reason: "token-invalid-signature",
      user: "user_0",
    });
    logs.stop();
    now.mockRestore();
  });

  it("reads the org role from the v2 JWT claim without calling the Clerk API", async () => {
    mocks.verifyToken.mockResolvedValue({
      sub: "user_1",
      o: { id: "org_1", rol: "admin", slg: "acme" },
    });
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    const auth = clerk(config);
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toEqual({
      user: {
        id: "user_1",
        orgId: "org_1",
        orgRole: "org:admin",
        orgSlug: "acme",
      },
    });
    expect(mocks.memberships).not.toHaveBeenCalled();
  });

  it("passes an already-prefixed v1 org_role claim through unchanged", async () => {
    mocks.verifyToken.mockResolvedValue({
      sub: "user_1",
      org_id: "org_1",
      org_role: "org:freia_staff",
    });
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    const auth = clerk(config);
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toMatchObject({
      user: { orgId: "org_1", orgRole: "org:freia_staff" },
    });
    expect(mocks.memberships).not.toHaveBeenCalled();
  });

  it("falls back to the Clerk API at max page size when the JWT lacks a role claim", async () => {
    mocks.verifyToken.mockResolvedValue({
      sub: "user_1",
      o: { id: "org_1" },
    });
    mocks.memberships.mockResolvedValue({
      data: [{ organization: { id: "org_1" }, role: "org:clinician" }],
    });
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    const auth = clerk(config);
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toMatchObject({
      user: { orgId: "org_1", orgRole: "org:clinician" },
    });
    expect(mocks.memberships).toHaveBeenCalledWith({
      userId: "user_1",
      limit: 500,
    });
  });

  it("denies a session when local provisioning fails", async () => {
    mocks.getUser.mockRejectedValue(new Error("Clerk unavailable"));
    // The adapter is SUPPOSED to log here — provisioning failing is a
    // real incident in production. Own the log rather than letting it
    // leak to stderr, where a deliberate error path reads as a broken
    // build for every workspace that merely has this package in it.
    const logged = vi.spyOn(log, "error").mockImplementation(() => {});
    const auth = clerk(config);
    await auth.setup(setupContext());

    await expect(auth.resolveToken("token")).resolves.toBeNull();
    expect(logged).toHaveBeenCalledOnce();
  });

  it("deduplicates concurrent local provisioning", async () => {
    let release!: (value: object) => void;
    mocks.getUser.mockReturnValue(new Promise((resolve) => {
      release = resolve;
    }));
    const ctx = setupContext();
    const auth = clerk(config);
    await auth.setup(ctx);

    const first = auth.resolveToken("one");
    const second = auth.resolveToken("two");
    release({
      firstName: "Ada",
      lastName: "Lovelace",
      emailAddresses: [],
    });

    await expect(Promise.all([first, second])).resolves.toEqual([
      { user: { id: "user_1" } },
      { user: { id: "user_1" } },
    ]);
    expect(mocks.getUser).toHaveBeenCalledTimes(1);
    expect(ctx.adapter.save).toHaveBeenCalledTimes(1);
  });

  it("checks an existing user's account without a transaction or lock", async () => {
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    const auth = clerk({ ...config, webhookSecret: "whsec_test" });
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toEqual({
      user: { id: "user_1" },
    });
    expect(ctx.adapter.runInTransaction).not.toHaveBeenCalled();
    expect(mocks.getUser).not.toHaveBeenCalled();
  });

  it("refuses a user whose deletion tombstone is there while their row still is", async () => {
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    ctx.tombstones.set("user_1", new Date());
    const auth = clerk({ ...config, webhookSecret: "whsec_test" });
    await auth.setup(ctx);

    await expect(auth.resolveToken("token")).resolves.toBeNull();
  });

  it("refuses an existing user whose deletion lands while their account is read", async () => {
    const ctx = setupContext();
    ctx.rows.set("user_1", { id: "user_1" });
    let release!: () => void;
    ctx.tombstoneReads.held = new Promise((resolve) => { release = resolve; });
    mocks.verifyWebhook.mockReturnValue({
      type: "user.deleted",
      data: { id: "user_1" },
    });
    const auth = clerk({ ...config, webhookSecret: "whsec_test" });
    await auth.setup(ctx);

    const request = auth.resolveToken("token");
    await vi.waitFor(() => expect(ctx.tombstoneReads.count).toBe(1));
    // The webhook has arrived and its transaction has not committed, so the
    // row is still there and no tombstone has been written.
    vi.mocked(ctx.adapter.runInTransaction).mockImplementationOnce(
      () => new Promise<never>(() => {}),
    );
    void auth.routes?.handler({
      rawBody: Buffer.from("{}"),
      headers: {
        "svix-id": "id",
        "svix-timestamp": "time",
        "svix-signature": "signature",
      },
    }, createResponse().res);
    release();

    await expect(request).resolves.toBeNull();
    expect(ctx.tombstones.has("user_1")).toBe(false);
  });

  it("verifies webhooks against req.rawBody", async () => {
    const rawBody = Buffer.from('{"type":"user.deleted"}');
    mocks.verifyWebhook.mockReturnValue({
      type: "user.deleted",
      data: { id: "missing" },
    });
    const auth = clerk({ ...config, webhookSecret: "whsec_test" });
    await auth.setup(setupContext());
    const response = createResponse();

    await auth.routes?.handler({
      body: { changed: true },
      rawBody,
      headers: {
        "svix-id": "id",
        "svix-timestamp": "time",
        "svix-signature": "signature",
      },
    }, response.res);

    expect(mocks.verifyWebhook).toHaveBeenCalledWith(rawBody, expect.any(Object));
    expect(response.status()).toBe(200);
  });

  it("does not authenticate or recreate a user deleted during provisioning", async () => {
    let release!: (value: object) => void;
    mocks.getUser.mockReturnValue(new Promise((resolve) => {
      release = resolve;
    }));
    mocks.verifyWebhook.mockReturnValue({
      type: "user.deleted",
      data: { id: "user_1" },
    });
    const ctx = setupContext();
    const auth = clerk({ ...config, webhookSecret: "whsec_test" });
    await auth.setup(ctx);

    const provision = auth.resolveToken("token");
    await vi.waitFor(() => expect(mocks.getUser).toHaveBeenCalledTimes(1));
    const deletion = auth.routes?.handler({
      rawBody: Buffer.from("{}"),
      headers: {
        "svix-id": "id",
        "svix-timestamp": "time",
        "svix-signature": "signature",
      },
    }, createResponse().res);
    release({ firstName: "Deleted", emailAddresses: [] });

    await expect(provision).resolves.toBeNull();
    await deletion;
    expect(ctx.rows.has("user_1")).toBe(false);
    expect(ctx.adapter.save).not.toHaveBeenCalled();
    expect(ctx.tombstones.has("user_1")).toBe(true);
  });

  it("receives the exact raw body through the backend JSON middleware", async () => {
    const rawBody = '{\n  "type": "user.deleted",\n  "data": { "id": "missing" }\n}';
    mocks.verifyWebhook.mockReturnValue({
      type: "user.deleted",
      data: { id: "missing" },
    });
    const auth = clerk({ ...config, webhookSecret: "whsec_test" });
    await auth.setup(setupContext());
    const server = createServer_({ config: {} as Config, version: "test" });
    server.polka.all(
      `${auth.routes!.basePath}/*`,
      auth.routes!.handler,
    );

    await new Promise<void>((resolve, reject) => {
      server.httpServer.once("error", reject);
      server.httpServer.listen(0, "127.0.0.1", resolve);
    });
    try {
      const address = server.httpServer.address() as AddressInfo;
      const response = await fetch(
        `http://127.0.0.1:${address.port}/webhooks/clerk/events`,
        {
          method: "POST",
          headers: {
            "content-type": "application/json",
            "svix-id": "id",
            "svix-timestamp": "time",
            "svix-signature": "signature",
          },
          body: rawBody,
        },
      );

      expect(response.status).toBe(200);
      expect(mocks.verifyWebhook).toHaveBeenCalledWith(
        Buffer.from(rawBody),
        expect.any(Object),
      );
    } finally {
      await new Promise<void>((resolve) => server.io.close(() => resolve()));
      if (server.httpServer.listening) {
        await new Promise<void>((resolve, reject) => {
          server.httpServer.close((error) => error ? reject(error) : resolve());
        });
      }
    }
  });
});

function setupContext() {
  const rows = new Map<string, Record<string, any>>();
  const tombstones = new Map<string, Date>();
  // A test can hold a tombstone read after it has looked, to land a
  // deletion between the read and its answer.
  const tombstoneReads = { count: 0, held: null as Promise<void> | null };
  const db = Object.assign(
    (table: string) => {
      let userId = "";
      return {
        where(_field: string, value: string) {
          userId = value;
          return this;
        },
        async first() {
          if (table === "users") {
            return rows.has(userId) ? { id: userId } : undefined;
          }
          tombstoneReads.count++;
          const deletedAt = tombstones.get(userId);
          await tombstoneReads.held;
          return deletedAt ? { userId, deletedAt } : undefined;
        },
        insert(row: { userId: string; deletedAt: Date }) {
          return {
            onConflict() {
              return {
                async merge() {
                  tombstones.set(row.userId, row.deletedAt);
                },
              };
            },
          };
        },
      };
    },
    {
      raw: vi.fn().mockResolvedValue(undefined),
      client: { config: { client: "pg" } },
    },
  );
  const userModel = {
    type: "user",
    hydrate: vi.fn((_adapter, data) => ({ ...data })),
  };
  const adapter = {
    findById: vi.fn(async (_model, id: string) => rows.get(id) ?? null),
    save: vi.fn(async (user: Record<string, any>) => {
      rows.set(user.id, user);
    }),
    remove: vi.fn(async (user: Record<string, any>) => {
      rows.delete(user.id);
    }),
    runInTransaction: vi.fn(async (run: (trx: typeof db) => Promise<unknown>) =>
      run(db),
    ),
  };
  return {
    userModel,
    adapter,
    config: {},
    db,
    rows,
    tombstones,
    tombstoneReads,
  } as unknown as AuthSetupContext & {
    rows: typeof rows;
    tombstones: typeof tombstones;
    tombstoneReads: typeof tombstoneReads;
  };
}

function createResponse() {
  let status = 0;
  return {
    res: {
      writeHead(nextStatus: number) {
        status = nextStatus;
      },
      end() {},
    },
    status: () => status,
  };
}
