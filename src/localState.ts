import { Database, DirtyRaw, Q } from "@nozbe/watermelondb";
import {
  SyncDatabaseChangeSet,
  SyncRejectedIds,
} from "@nozbe/watermelondb/sync";
import { getLastPulledAt } from "@nozbe/watermelondb/sync/impl";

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
) {
  await dropDeletionsOfProtectedRows(database, changes);

  const missing = await selectMissing(database, additions);
  Object.keys(missing).forEach(table => {
    changes[table].updated = changes[table].updated.concat(missing[table]);
  });
}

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
