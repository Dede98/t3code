import * as Effect from "effect/Effect";
import * as Migrator from "effect/sql/Migrator";

import { forkMigrationEntries, migrationEntries } from "./Migrations.ts";

// Official upstream's ledger: a fresh fork ledger without the Claude store it records at 57.
const upstreamMigrationEntries = migrationEntries
  .filter(([, name]) => name !== "ClaudeSessionStore")
  .map(([id, name, load]) => [id > 57 ? id - 1 : id, name, load] as const);

/** Loads the entries of one ledger lineage up to `through`, as `runMigrations` does. */
export const migrationLoaderThrough = (
  entries: ReadonlyArray<readonly [number, string, () => Promise<unknown>]>,
  through: number,
): Migrator.Loader<never> =>
  Effect.succeed(
    entries
      .filter(([id]) => id <= through)
      .map(([id, name, load]) => [id, name, Effect.promise(load)] as const),
  );

/** Migrates a test database as an official upstream build would, with upstream's ids. */
export const seedUpstreamMigrations = (through: number) =>
  Migrator.make({})({ loader: migrationLoaderThrough(upstreamMigrationEntries, through) });

/**
 * Migrates a test database along the fork ledger lineage, which records
 * `ClaudeSessionStore` at 33 and every later legacy migration one id higher.
 * `runMigrations` follows that lineage only once 33 is recorded, so a test
 * that uses fork numbering seeds its starting point here.
 */
export const seedForkMigrations = (through: number) =>
  Migrator.make({})({ loader: migrationLoaderThrough(forkMigrationEntries, through) });
