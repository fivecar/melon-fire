import { ColumnName, Database, DirtyRaw, Q } from "@nozbe/watermelondb";
import { MigrationSyncChanges } from "@nozbe/watermelondb/Schema/migrations/getSyncChanges";
import {
  SyncDatabaseChangeSet,
  SyncRejectedIds,
} from "@nozbe/watermelondb/sync";
import {
  getLastPulledAt,
  getLastPulledSchemaVersion,
  setLastPulledSchemaVersion,
} from "@nozbe/watermelondb/sync/impl";

// Keys in WatermelonDB's local storage, where it also keeps its position (the
// revision to pull from next).
const FULL_READ_COMPLETED_KEY = "melonfire_full_read_completed";
const LAST_PUSHED_REVISION_KEY = "melonfire_last_pushed_revision";

/**
 * Local rows in these states survive a pulled deletion. "created" means that
 * the row was added (again) on this phone and isn't in the backup yet, so the
 * deletion is about an earlier row with the same id.
 */
const PROTECTED_STATUSES = ["created"];

export interface TableRows {
  [tableName: string]: DirtyRaw[];
}

export interface WriteHooks {
  beforeApply: () => Promise<void>;
  afterApply: () => Promise<void>;
  beforeMark: () => Promise<void>;
}

interface WriteHook {
  before?: () => Promise<void>;
  after?: () => Promise<void>;
}

/**
 * - complete: everything in the backup was read once by a version that notices
 *   when a read fails.
 * - unverified: there's a saved position, but rows may have been missed.
 * - never: nothing was ever pulled.
 */
export type ReadState = "complete" | "unverified" | "never";

export async function getReadState(database: Database): Promise<ReadState> {
  if ((await getLastPulledAt(database)) === null) {
    return "never";
  }
  return (await database.adapter.getLocal(FULL_READ_COMPLETED_KEY))
    ? "complete"
    : "unverified";
}

export const markFullReadCompleted = (database: Database) =>
  database.adapter.setLocal(FULL_READ_COMPLETED_KEY, "true");

export async function getLastPushedRevision(
  database: Database,
): Promise<number | null> {
  const revision = await database.adapter.getLocal(LAST_PUSHED_REVISION_KEY);
  return parseInt(revision, 10) || null;
}

export const setLastPushedRevision = (database: Database, revision: number) =>
  database.adapter.setLocal(LAST_PUSHED_REVISION_KEY, String(revision));

/**
 * From which schema version on WatermelonDB can tell what has changed since the
 * last pull. Undefined if the app has no migrations: then a new schema empties
 * the database, and everything is pulled again anyway.
 */
export async function oldestKnownSchemaVersion(
  database: Database,
): Promise<number | undefined> {
  const oldest = database.adapter.migrations?.minVersion;
  const lastPulled = await getLastPulledSchemaVersion(database);

  // The app may have dropped its oldest migrations, which synchronize() refuses.
  // Versions before 5.1 only saved the schema version of the very first pull.
  if (oldest && lastPulled && lastPulled < oldest) {
    await setLastPulledSchemaVersion(database, oldest);
  }
  return oldest;
}

/** What a device's schema had no place for when it pulled. */
export interface NewInSchema {
  newRows: TableRows; // Of new tables
  newValues: TableRows; // Rows with only their id and their new columns
}

/** Picks from `olderRows` what `migration` has made a place for. */
export function selectNewInSchema(
  olderRows: TableRows,
  migration?: MigrationSyncChanges,
): NewInSchema {
  const { tables, columns } = migration ?? { tables: [], columns: [] };

  return {
    newRows: Object.fromEntries(
      tables.map(table => [table, olderRows[table] ?? []]),
    ),
    newValues: Object.fromEntries(
      columns.map(({ table, columns: names }) => [
        table,
        withColumns(olderRows[table] ?? [], (_, column) =>
          names.includes(column as ColumnName),
        ),
      ]),
    ),
  };
}

/**
 * The database to pass to synchronize() so that `hooks` run in its writes.
 *
 * synchronize() pulls, then queues a database.write() in which it applies the
 * changes and saves its position. It pushes, then queues another one in which it
 * marks what was pushed as synced. The app may change rows until each of them
 * starts, so only a check inside the same write sees their final state. There's
 * no option for that, hence this stand-in: it's the same database, except that
 * its first two writes are wrapped.
 */
export function withWriteHooks(
  database: Database,
  { beforeApply, afterApply, beforeMark }: WriteHooks,
): Database {
  const hooks = [
    { before: beforeApply, after: afterApply },
    { before: beforeMark },
  ];

  const write: Database["write"] = (work, description) => {
    const { before, after }: WriteHook = hooks.shift() ?? {};

    return database.write(async writer => {
      await before?.();
      const result = await work(writer);
      await after?.();
      return result;
    }, description);
  };

  return Object.create(database, { write: { value: write } });
}

/** Changes `changes` to what may be applied to the rows as they are now. */
export async function adaptToLocalRows(
  database: Database,
  changes: SyncDatabaseChangeSet,
  additions: TableRows,
  { newRows, newValues }: NewInSchema,
) {
  await dropDeletionsOfProtectedRows(database, changes);

  const extras = [
    await selectMissing(database, additions),
    await selectUnsynced(database, newRows),
    await selectMissingValues(database, newValues),
  ];
  extras.forEach(rows =>
    Object.keys(rows).forEach(table => {
      changes[table].updated = changes[table].updated.concat(rows[table]);
    }),
  );
}

/**
 * Those of `newRows` that this device hasn't synced in the meantime. One that was
 * added here, too, is merged with the backup's, as in any other pull.
 */
async function selectUnsynced(
  database: Database,
  newRows: TableRows,
): Promise<TableRows> {
  const unsynced: TableRows = {};

  for (const table of Object.keys(newRows)) {
    const syncedIds = new Set(
      await database
        .get(table)
        .query(Q.where("_status", Q.notEq("created")))
        .fetchIds(),
    );
    unsynced[table] = newRows[table].filter(({ id }) => !syncedIds.has(id));
  }
  return unsynced;
}

/**
 * Those of `newValues` whose rows are here without one. WatermelonDB would make a
 * new row of the others. It keeps the columns that a pulled row doesn't have, as
 * well as those that were changed here. A value that's here already stays:
 * versions before 5.1 may have synced it, and lost it in the backup.
 */
async function selectMissingValues(
  database: Database,
  newValues: TableRows,
): Promise<TableRows> {
  const missing: TableRows = {};

  for (const table of Object.keys(newValues)) {
    if (newValues[table].length) {
      const rows: DirtyRaw[] = await database
        .get(table)
        .query()
        .unsafeFetchRaw();
      const held = new Map(rows.map(row => [row.id, row]));

      missing[table] = withColumns(
        newValues[table].filter(({ id }) => held.has(id)),
        // null, "", 0 and false are what a migration puts into a new column
        (row, column) => !held.get(row.id)![column],
      );
    }
  }
  return missing;
}

/** Copies of `rows` with only the columns wanted, if that leaves any. */
const withColumns = (
  rows: DirtyRaw[],
  isWanted: (row: DirtyRaw, column: string) => boolean,
): DirtyRaw[] =>
  rows
    .map(row => {
      const columns = Object.keys(row).filter(
        column => column !== "id" && isWanted(row, column),
      );
      return Object.fromEntries(
        ["id", ...columns].map(column => [column, row[column]]),
      );
    })
    .filter(row => Object.keys(row).length > 1);

async function dropDeletionsOfProtectedRows(
  database: Database,
  changes: SyncDatabaseChangeSet,
) {
  for (const table of Object.keys(changes)) {
    if (changes[table].deleted.length) {
      const protectedIds = new Set(
        await database
          .get(table)
          .query(Q.where("_status", Q.oneOf(PROTECTED_STATUSES)))
          .fetchIds(),
      );
      changes[table].deleted = changes[table].deleted.filter(
        id => !protectedIds.has(id),
      );
    }
  }
}

/**
 * Adds to `rejectedIds` the pushed deletions of rows that exist again. To mark a
 * deletion as synced, WatermelonDB removes whatever has its id, so a row that was
 * added again during the upload would be gone before it was ever pushed.
 */
export async function rejectDeletionsOfReaddedRows(
  database: Database,
  pushed: SyncDatabaseChangeSet,
  rejectedIds: SyncRejectedIds,
) {
  for (const table of Object.keys(pushed)) {
    if (pushed[table].deleted.length) {
      const liveIds = new Set(await liveIdsIn(database, table));
      rejectedIds[table] = (rejectedIds[table] ?? []).concat(
        pushed[table].deleted.filter(id => liveIds.has(id)),
      );
    }
  }
}

/** The rows this phone doesn't hold in any state, without empty tables. */
export async function selectMissing(
  database: Database,
  rows: TableRows,
): Promise<TableRows> {
  const missing: TableRows = {};

  for (const table of Object.keys(rows)) {
    if (rows[table].length) {
      const held = await heldIds(database, table);
      const missingHere = rows[table].filter(row => !held.has(row.id));
      if (missingHere.length) {
        missing[table] = missingHere;
      }
    }
  }
  return missing;
}

// Includes rows that were deleted here but not in the backup yet: they'd come
// back to life if they counted as missing.
const heldIds = async (database: Database, table: string) =>
  new Set([
    ...(await liveIdsIn(database, table)),
    ...(await database.adapter.getDeletedRecords(table)),
  ]);

const liveIdsIn = (database: Database, table: string) =>
  database.get(table).query().fetchIds();
