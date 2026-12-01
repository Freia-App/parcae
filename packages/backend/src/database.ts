/**
 * @parcae/backend: the Postgres pools a process opens.
 *
 * A database without a pooler in front (Aurora, RDS) counts every pooled
 * connection of every process against one max_connections, so each pool's
 * ceiling is part of a budget the deployment sums. Exported so an app can
 * hold that budget in a test.
 */

import type { Knex } from "knex";
import { log, runWithFrame } from "./log";

// Migrations run one at a time, each in one transaction, beside the adapter's
// own queries; a schema run needs a handful of connections, not a server's.
const SCHEMA_ONLY_POOL_MAX = 4;

/**
 * The most connections each of this process's pools may hold. DB_POOL_MAX
 * sets it (default 25: a job-running daemon exhausted the old hardcoded 10
 * when many scheduled jobs fired in the same minute).
 */
export function databasePoolMax(env: NodeJS.ProcessEnv = process.env): number {
  if (env.SCHEMA_ONLY === "true") return SCHEMA_ONLY_POOL_MAX;
  return Math.max(2, Number(env.DB_POOL_MAX) || 25);
}

/** Server-side limits every session of a pool starts with, in ms; absent is none. */
export interface DatabaseTimeouts {
  statementMs?: number;
  idleInTransactionMs?: number;
  lockMs?: number;
}

// Production is one database with no standby, so one runaway statement or
// forgotten open transaction holds it for every clinic. Sized from 30 days of
// production's slow-query lines (to 30 Nov 2026): a request's query passed
// 15 s only in one 19 s event-loop stall and the 27 Nov pile-up behind a
// 266 s clinic-wide results read, and a job's passed 55 s nowhere (analytics,
// growing). The API also runs that analytics pipeline when a clinic presses
// Refresh, so a request gets twice the job's slowest statement. Idle in
// transaction is what Neon ran every session with until the move to Aurora.
const REQUEST_STATEMENT_MS = 2 * 60_000;
const JOB_STATEMENT_MS = 5 * 60_000;
const IDLE_IN_TRANSACTION_MS = 5 * 60_000;
// A table change queues behind every open transaction on its table, and every
// clinic's query on that table then queues behind the change. Past this wait
// the change fails, naming its statement, and the release is pressed again.
const SCHEMA_LOCK_MS = 5_000;

/**
 * The limits for this process's pools. A process that runs the schema step
 * has no statement or idle limit: a migration's backfill or index build may
 * take as long as the table needs. One that runs only the schema step and
 * exits (SCHEMA_ONLY, a release's step) waits at most SCHEMA_LOCK_MS for a
 * lock, unless a migration sets its own lock_timeout; one that goes on to
 * serve gets no lock limit, which would stay on every row lock its requests
 * and jobs wait on. One that runs jobs gets the job limit even when it also
 * serves.
 */
export function databaseTimeouts(
  runsJobs: boolean,
  env: NodeJS.ProcessEnv = process.env,
): DatabaseTimeouts {
  if (env.SCHEMA_ONLY === "true") return { lockMs: SCHEMA_LOCK_MS };
  if (env.ENSURE_SCHEMA === "true") return {};
  return {
    statementMs: runsJobs ? JOB_STATEMENT_MS : REQUEST_STATEMENT_MS,
    idleInTransactionMs: IDLE_IN_TRANSACTION_MS,
  };
}

const IDLE_IN_TRANSACTION_TIMEOUT = "25P03";

/**
 * The Knex config of one pool. The URL goes to pg as it is, so its sslmode
 * decides TLS, and pg verifies the certificate and host name for every mode
 * that asks for TLS against Node's trust store (plus NODE_EXTRA_CA_CERTS).
 * The limits travel as startup parameters, so no statement runs before them
 * and a SET LOCAL inside a transaction can still lower or lift one. Neon's
 * proxy drops them, so a Neon database keeps its own settings.
 */
export function databaseConfig(
  url: string,
  poolMax: number,
  timeouts: DatabaseTimeouts = {},
): Knex.Config {
  // pg sends a limit only when it is set. Knex's type leaves out
  // lock_timeout, which pg sends the same way.
  const connection: Knex.PgConnectionConfig & { lock_timeout?: number } = {
    connectionString: url,
    statement_timeout: timeouts.statementMs,
    idle_in_transaction_session_timeout: timeouts.idleInTransactionMs,
    lock_timeout: timeouts.lockMs,
  };
  return {
    client: "pg",
    connection,
    pool: {
      min: 2,
      max: poolMax,
      // The server ends the session between statements, so no query fails
      // with the reason: the transaction's next one reads only "not
      // queryable". The socket's callback carries whichever request opened
      // the connection, so the line is written outside any frame.
      afterCreate(
        connection: NodeJS.EventEmitter,
        done: (err: Error | null, connection: unknown) => void,
      ) {
        connection.on("error", (err: { code?: string }) => {
          if (err?.code === IDLE_IN_TRANSACTION_TIMEOUT) {
            runWithFrame(undefined, () =>
              log.error("[db] connection ended by idle-in-transaction timeout", {
                idleInTransactionMs: timeouts.idleInTransactionMs ?? null,
              }),
            );
          }
        });
        done(null, connection);
      },
    },
    // A failed query's error is logged whole, and Knex would otherwise write
    // its bound values (tokens, secrets, a row's fields) into the message.
    compileSqlOnError: false,
  };
}
