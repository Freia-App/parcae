/**
 * @parcae/backend: the Postgres pools a process opens.
 *
 * A database without a pooler in front (Aurora, RDS) counts every pooled
 * connection of every process against one max_connections, so each pool's
 * ceiling is part of a budget the deployment sums. Exported so an app can
 * hold that budget in a test.
 */

import type { Knex } from "knex";

// Migrations run one at a time, each in one transaction, beside the adapter's
// own queries; a schema run needs a handful of connections, not a server's.
const SCHEMA_ONLY_POOL_MAX = 4;

/**
 * The most connections each of this process's pools may hold. DB_POOL_MAX
 * sets it (default 25: a job-running daemon exhausted the old hardcoded 10
 * when many scheduled jobs fired in the same minute). A SCHEMA_ONLY run opens
 * one pool of SCHEMA_ONLY_POOL_MAX, whatever DB_POOL_MAX says.
 */
export function databasePoolMax(env: NodeJS.ProcessEnv = process.env): number {
  if (env.SCHEMA_ONLY === "true") return SCHEMA_ONLY_POOL_MAX;
  return Math.max(2, Number(env.DB_POOL_MAX) || 25);
}

/**
 * The Knex config of one pool. The URL goes to pg as it is, so its sslmode
 * decides TLS, and pg verifies the certificate and host name for every mode
 * that asks for TLS against Node's trust store (plus NODE_EXTRA_CA_CERTS).
 */
export function databaseConfig(url: string, poolMax: number): Knex.Config {
  return {
    client: "pg",
    connection: url,
    pool: { min: 2, max: poolMax },
    // A failed query's error is logged whole, and Knex would otherwise write
    // its bound values (tokens, secrets, a row's fields) into the message.
    compileSqlOnError: false,
  };
}
