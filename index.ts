import { Database } from "@nozbe/watermelondb";
import {
  SyncDatabaseChangeSet,
  synchronize,
  SyncPushArgs,
  SyncRejectedIds,
} from "@nozbe/watermelondb/sync";
import { DocumentReference } from "@react-native-firebase/firestore";
import { OutdatedSchemaError, ServerBehindError } from "./src/errors";
import { isOutdated, MelonSchema, MIN_REVISION } from "./src/format";
import {
  adaptToLocalRows,
  getLastPushedRevision,
  markFullReadCompleted,
  NewInSchema,
  oldestKnownSchemaVersion,
  rejectDeletionsOfReaddedRows,
  selectMissing,
  selectNewInSchema,
  setLastPushedRevision,
  TableRows,
  withWriteHooks,
} from "./src/localState";
import { pullChanges, SavedState } from "./src/pull";
import {
  pushChanges,
  PushDeferred,
  PushLimits,
  PushSummary,
  SyncOptions,
} from "./src/push";

export {
  BackupDamagedError,
  OutdatedSchemaError,
  RevisionMovedError,
  ServerBehindError,
} from "./src/errors";
export { getReadState } from "./src/localState";
export type { ReadState, TableRows } from "./src/localState";
export type { PushAttempt, PushSummary, SyncOptions } from "./src/push";

export interface SyncSummary {
  fullRead: boolean; // Everything from the first revision on was read
  pulledRows: number; // Rows and deletions the server sent
  push: PushSummary;
  // The backup has a newer schema than this device, which therefore can't push
  // until its app is updated. If there was something to push, syncMelonFire throws
  // an OutdatedSchemaError instead.
  isSchemaOutdated: boolean;
  retriedAfter?: unknown; // The first try's error, if the second one worked
}

export interface RestoreMissingRowsOptions {
  /**
   * Gets the rows that are in the backup but not on this phone. Not called if
   * there are none. It may take as long as asking a person takes.
   */
  shouldAdd: (missing: TableRows) => boolean | Promise<boolean>;
}

export interface RestoreSummary {
  added: boolean; // There were missing rows, and shouldAdd said yes
  missingRows: number; // As passed to shouldAdd
  pulledRows: number; // Rows and deletions of the normal pull
}

/** What one pull is about to do to the database. */
interface PullToApply {
  changes: SyncDatabaseChangeSet;
  timestamp: number;
  additions: TableRows; // Only for rows that the phone doesn't hold
  newInSchema: NewInSchema; // Since the last pull
  completesFullRead: boolean;
  pulledRows: number; // Rows and deletions, without the additions
}

/** Pulls, then pushes. Throws what the second try threw. */
export const syncMelonFire = (
  database: Database,
  baseDoc: DocumentReference,
  options: SyncOptions = {},
): Promise<SyncSummary> => syncWithLimits(database, baseDoc, options);

async function syncWithLimits(
  database: Database,
  baseDoc: DocumentReference,
  options: SyncOptions,
  limits?: Partial<PushLimits>, // For tests
): Promise<SyncSummary> {
  // Both tries add to it: if only the first one's push failed, what it had
  // pulled is in the database.
  const summary: SyncSummary = {
    fullRead: false,
    pulledRows: 0,
    push: {
      path: "none",
      deferred: false,
      rows: 0,
      bytes: 0,
      deletionsLeft: 0,
    },
    isSchemaOutdated: false,
  };

  // WatermelonDB docs say to attempt sync twice, because a failure the first
  // time can be resolved by re-pulling and reattempting again.
  try {
    await sync(database, baseDoc, options, limits, summary);
  } catch (err) {
    if (
      err instanceof ServerBehindError ||
      err instanceof OutdatedSchemaError
    ) {
      throw err;
    }
    // Deliberately not catch errors on this one so that caller can know.
    await sync(database, baseDoc, options, limits, summary);
    summary.retriedAfter = err;
  }
  return summary;
}

/**
 * Reads the whole backup once, and offers the rows this phone should have but
 * doesn't: versions before 5 could skip rows when the connection was lost. Never
 * pushes, and never changes or deletes a row because of an old revision. What's
 * new since the last pull is applied as usual, whatever shouldAdd says.
 */
export async function restoreMissingRows(
  database: Database,
  baseDoc: DocumentReference,
  { shouldAdd }: RestoreMissingRowsOptions,
): Promise<RestoreSummary> {
  const summary = { added: false, missingRows: 0, pulledRows: 0 };

  await synchronizeOnce(database, async saved => {
    const { changes, olderRows, timestamp } = await pullChanges(
      tablesOf(database),
      baseDoc,
      saved,
      MIN_REVISION,
    );
    const newInSchema = selectNewInSchema(olderRows, saved.migration);
    // Rows of new tables aren't missing because something went wrong
    Object.keys(newInSchema.newRows).forEach(table => delete olderRows[table]);
    const missing = await selectMissing(database, olderRows);
    const pulledRows = countSyncChanges(changes);

    summary.pulledRows = pulledRows;
    summary.missingRows = countRows(missing);
    summary.added = summary.missingRows > 0 && (await shouldAdd(missing));

    return {
      changes,
      timestamp,
      additions: summary.added ? missing : {},
      newInSchema,
      completesFullRead: summary.added || summary.missingRows === 0,
      pulledRows,
    };
  });

  return summary;
}

async function sync(
  database: Database,
  baseDoc: DocumentReference,
  options: SyncOptions,
  limits: Partial<PushLimits> | undefined,
  summary: SyncSummary,
) {
  let backupSchema: MelonSchema | undefined;

  const push = async (params: SyncPushArgs) => {
    const pushed = await pushChanges(
      baseDoc,
      { ...params, schema: schemaOf(database), backupSchema },
      options,
      limits,
    );
    await setLastPushedRevision(database, params.lastPulledAt);
    summary.push = pushed.summary;
    return pushed.rejectedIds;
  };

  await synchronizeOnce(
    database,
    async saved => {
      const pulled = await pullChanges(tablesOf(database), baseDoc, saved);
      backupSchema = pulled.schema;
      summary.isSchemaOutdated = isOutdated(schemaOf(database), backupSchema);
      return {
        changes: pulled.changes,
        timestamp: pulled.timestamp,
        additions: {},
        newInSchema: selectNewInSchema(pulled.olderRows, saved.migration),
        completesFullRead: pulled.isFullRead,
        pulledRows: countSyncChanges(pulled.changes),
      };
    },
    push,
    ({ completesFullRead, pulledRows }) => {
      summary.fullRead = summary.fullRead || completesFullRead;
      summary.pulledRows += pulledRows;
    },
  ).catch(err => {
    if (!(err instanceof PushDeferred)) {
      throw err;
    }
    summary.push = err.summary;
  });
}

/** WatermelonDB's synchronize() with our own checks when it applies the pull. */
async function synchronizeOnce(
  database: Database,
  pull: (saved: SavedState) => Promise<PullToApply>,
  push?: (params: SyncPushArgs) => Promise<SyncRejectedIds>,
  onApplied?: (applied: PullToApply) => void,
) {
  let pulled: PullToApply;
  let pushed: SyncDatabaseChangeSet;
  let rejectedIds: SyncRejectedIds;

  await synchronize({
    database: withWriteHooks(database, {
      beforeApply: () =>
        adaptToLocalRows(
          database,
          pulled.changes,
          pulled.additions,
          pulled.newInSchema,
        ),
      afterApply: async () => {
        if (pulled.completesFullRead) {
          await markFullReadCompleted(database);
        }
        onApplied?.(pulled);
      },
      beforeMark: () =>
        rejectDeletionsOfReaddedRows(database, pushed, rejectedIds),
    }),
    pullChanges: async ({ lastPulledAt, migration }) => {
      pulled = await pull({
        lastPulledAt,
        lastPushedRevision: await getLastPushedRevision(database),
        migration,
      });
      return { changes: pulled.changes, timestamp: pulled.timestamp };
    },
    pushChanges:
      push &&
      (async params => {
        pushed = params.changes;
        rejectedIds = await push(params);
        return { experimentalRejectedIds: rejectedIds };
      }),
    // The docs worringly say that "some edge cases may not be handled as well."
    // I don't even know what that really means, but we need this flag to be
    // true because we only keep the most recent record/version of each record.
    sendCreatedAsUpdated: true,
    // A row that was added here, too, is in the backup once the one from there was
    // merged into it. So if it's deleted elsewhere from now on, this one is meant.
    conflictResolver: (_table, local, _remote, resolved) =>
      local._status === "created"
        ? { ...resolved, _status: "updated" }
        : resolved,
    migrationsEnabledAtVersion: await oldestKnownSchemaVersion(database),
  });
}

// Tables without a model class can't be read or written through WatermelonDB.
const tablesOf = (database: Database) => Object.keys(database.collections.map);

const schemaOf = ({ schema, adapter }: Database): MelonSchema => ({
  version: schema.version,
  migratesFrom: adapter.migrations?.minVersion ?? schema.version,
});

const countRows = (rows: TableRows) =>
  Object.values(rows).reduce((count, { length }) => count + length, 0);

const countSyncChanges = (changes: SyncDatabaseChangeSet) =>
  Object.values(changes).reduce(
    (count, { created, updated, deleted }) =>
      count + created.length + updated.length + deleted.length,
    0,
  );

export const exportsForTesting = {
  pullChanges,
  pushChanges,
  syncWithLimits,
};
