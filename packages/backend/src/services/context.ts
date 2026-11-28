import type { Job } from "bullmq";
import {
  currentFrame,
  type LogApp,
  type LogTrigger,
  log,
  requestIdentity,
  runInFrame,
} from "../log";
/**
 * @parcae/backend — Global service context
 *
 * Populated by createApp() at startup. Provides access to queue, pubsub,
 * and lock from anywhere in the application.
 *
 * @example
 * ```typescript
 * import { enqueue, lock } from "@parcae/backend";
 *
 * // Enqueue a job (deduped by jobId)
 * await enqueue("post:index", { postId: "abc" }, { jobId: "post:index:abc" });
 *
 * // Distributed lock
 * const unlock = await lock("resource:abc");
 * try { ... } finally { await unlock(); }
 * ```
 */

import type { QueueService } from "./queue";
import { addJobIfNotExists } from "./queue";
import type { PubSub } from "./pubsub";
import type { RefLoader } from "./ref-loader";
import type { RuntimeFlags } from "../config";

// ─── Request context (per-request user via AsyncLocalStorage) ────────────────

interface RequestContext {
  user: { id: string; [key: string]: any } | null;
  /**
   * Per-request batcher for `BackendAdapter.findById`. Created in
   * `app.ts`'s per-request middleware so every `post.user` /
   * `comment.author` ref access on the backend coalesces into a
   * single `WHERE id IN (...)` lookup per type per microtask. Absent
   * when no `app.start()`-installed middleware ran (background jobs,
   * tests instantiating BackendAdapter directly) — `findById` then
   * falls back to its direct per-id query. See `./ref-loader.ts`.
   */
  refLoader?: RefLoader | null;
}

// The request context rides the log frame (`../log.ts`), one async store
// for who is acting. Only this function sets `requestUser`. A job's frame
// names its parent's user for the log and sets no request user: from the
// worker it has none, and run inline it keeps its caller's, as it did
// before the two stores were one.

/** Run a callback with request context (user) available to all downstream code. */
export function runWithRequestContext<T>(
  ctx: RequestContext,
  fn: () => T,
): T {
  return runInFrame(
    { requestUser: ctx.user, refLoader: ctx.refLoader ?? null },
    fn,
  );
}

/** Get the current request's user, if available. */
export function getRequestUser(): {
  id: string;
  [key: string]: any;
} | null {
  return currentFrame()?.requestUser ?? null;
}

/**
 * Get the request-scoped `RefLoader`, if any. Returns `null` when the
 * call is outside an `app.start()`-installed request scope (jobs,
 * tests). Consumers should fall through to direct queries on null —
 * the loader exists for batching, not correctness.
 */
export function getRefLoader(): RefLoader | null {
  return (currentFrame()?.refLoader as RefLoader | null | undefined) ?? null;
}

// ─── Global context (set by createApp at startup) ────────────────────────────

let _queue: QueueService | null = null;
let _pubsub: PubSub | null = null;
let _io: any = null;
// Default: hooks run, server runs, jobs and crons do not. Mirrors
// `resolveRuntimeFlags` defaults so adapter callers see sensible behaviour
// if startup never ran (mainly: unit tests that instantiate BackendAdapter
// directly).
let _flags: RuntimeFlags = {
  server: true,
  hooks: true,
  jobs: false,
  crons: false,
};

/**
 * Install the service registry. createApp() calls this during start();
 * test harnesses that invoke controllers or jobs without an app install
 * in-process services here (`new QueueService()` + `new PubSub()`, no
 * Redis) so lock() has real single-process semantics instead of
 * throwing.
 */
export function _setServices(queue: QueueService, pubsub: PubSub): void {
  _queue = queue;
  _pubsub = pubsub;
}

/** @internal — called by createApp() after server creation */
export function _setIo(io: any): void {
  _io = io;
}

/** @internal — called by createApp() once flags are resolved. */
export function _setRuntimeFlags(flags: RuntimeFlags): void {
  _flags = flags;
}

/** Clears app-owned globals after failed startup, shutdown, or a test. */
export function _clearServices(): void {
  _queue = null;
  _pubsub = null;
  _io = null;
  _flags = {
    server: true,
    hooks: true,
    jobs: false,
    crons: false,
  };
}

/**
 * Read the resolved per-process runtime flags.
 *
 * Returns the same object the framework consulted during startup. Useful
 * for code that needs to branch on `RUN_SERVER` / `RUN_HOOKS` / `RUN_JOBS`
 * outside of `app.ts` (e.g. the model adapter's hook dispatch).
 *
 * Defaults to `{ server: true, hooks: true, jobs: false }` if `createApp()`
 * hasn't run yet — keeps direct `BackendAdapter` instantiation in tests sane.
 */
export function getRuntimeFlags(): RuntimeFlags {
  return _flags;
}

// ─── enqueue() ───────────────────────────────────────────────────────────────

export interface EnqueueOptions {
  /** Unique job ID for deduplication. If a job with this ID is already queued/active, skip. */
  jobId?: string;
  /** Max completed jobs to keep. Default: 100 */
  removeOnComplete?: number | boolean;
  /** Max failed jobs to keep. Default: 50 */
  removeOnFail?: number | boolean;
  /**
   * BullMQ priority: 1 runs first, up to 2,097,151, first come first served
   * within a number. A job without one runs ahead of every prioritised job,
   * so a caller ordering its jobs sets it here, where the job is added,
   * rather than changing it after: in between, a free worker takes the job
   * ahead of the order.
   */
  priority?: number;
}

/**
 * Enqueue a background job. Deduplicates by jobId if provided.
 *
 * Each job name maps to its own BullMQ queue (`${defaultName}:${name}`), so
 * workers can subscribe selectively (`RUN_JOBS=panel,image`) and external
 * consumers can pick up specific jobs without seeing unrelated work.
 *
 * Inside a log frame, `data._ctx` is set to the frame's ids (request,
 * operation, user, org, app) so the job's lines name what queued it; the
 * key is Parcae's, and a caller's own `_ctx` is replaced.
 *
 * ```typescript
 * import { enqueue } from "@parcae/backend";
 *
 * await enqueue("post:index", { postId: model.id });
 * await enqueue("post:index", { postId: model.id }, { jobId: `post:index:${model.id}` });
 * ```
 */
export async function enqueue(
  name: string,
  data: any,
  options: EnqueueOptions = {},
): Promise<Job | false | null> {
  if (!_queue) {
    log.warn("[parcae] enqueue: no queue configured (REDIS_URL not set)", {
      job: name,
    });
    return false;
  }

  // Route by job name into a dedicated queue. The bare `defaultName` queue
  // is reserved for transitional legacy traffic — never enqueue there.
  const queueName = _queue.queueNameFor(name);
  const queue = _queue.get(queueName);
  if (!queue) {
    log.warn("[parcae] enqueue: queue not available", { job: name });
    return false;
  }

  data = stampJobContext(data);
  const priority =
    options.priority === undefined ? {} : { priority: options.priority };
  if (options.jobId) {
    return await addJobIfNotExists(queue, name, data, {
      jobId: options.jobId.replace(/:/g, "."),
      removeOnComplete: options.removeOnComplete,
      removeOnFail: options.removeOnFail,
      ...priority,
    });
  }

  return await queue.add(name, data, {
    removeOnComplete: options.removeOnComplete ?? 100,
    removeOnFail: options.removeOnFail ?? 50,
    ...priority,
  });
}

/**
 * The enqueuing frame, carried on the job's data as `_ctx` so the job's
 * lines name the request (or cron, or job) that caused them. Ids only.
 */
export interface JobLogContext {
  requestId: string | null;
  operationId: string | null;
  trigger: LogTrigger | null;
  user: string | null;
  org: string | null;
  app: LogApp | null;
}

function stampJobContext(data: any): any {
  if (!data || typeof data !== "object" || Array.isArray(data)) return data;
  const ctx = jobLogContext();
  return ctx ? { ...data, _ctx: ctx } : data;
}

/** The current frame as a job's `_ctx`, or null outside any frame. */
export function jobLogContext(): JobLogContext | null {
  const frame = currentFrame();
  if (!frame) return null;
  const who = requestIdentity(frame.req);
  return {
    requestId: frame.requestId ?? null,
    operationId: frame.operationId ?? null,
    trigger: frame.trigger ?? null,
    user: who.user ?? frame.user ?? null,
    org: who.org ?? frame.org ?? null,
    app: frame.app ?? null,
  };
}

// ─── lock() ──────────────────────────────────────────────────────────────────

/**
 * Acquire a distributed lock. Returns an unlock function.
 *
 * Uses Redis (Redlock) if available, falls back to in-process AsyncLock.
 *
 * ```typescript
 * import { lock } from "@parcae/backend";
 *
 * const unlock = await lock("resource:abc", 120000);
 * try {
 *   // exclusive access
 * } finally {
 *   await unlock();
 * }
 * ```
 */
export async function lock(
  key: string,
  ttl: number = 120000,
): Promise<() => Promise<void>> {
  if (!_pubsub) {
    throw new Error(
      `[parcae] lock("${key}"): services are not initialized; call app.start() first`,
    );
  }

  return _pubsub.lock(key, ttl);
}

// ─── getQueue() / getPubSub() — escape hatches ──────────────────────────────

/** Get the raw QueueService instance. */
export function getQueue(): QueueService | null {
  return _queue;
}

/** Get the raw PubSub instance. */
export function getPubSub(): PubSub | null {
  return _pubsub;
}

/** Get the Socket.IO server instance. */
export function getIo(): any {
  return _io;
}
