import { Database } from "@nozbe/watermelondb";
import {
  SyncDatabaseChangeSet,
  synchronize,
  SyncPushArgs,
} from "@nozbe/watermelondb/sync";
import { DocumentReference } from "@react-native-firebase/firestore";
import { ServerBehindError } from "./src/errors";
import { MIN_REVISION } from "./src/format";
import {
  adaptToLocalRows,
  getLastPushedRevision,
  markFullReadCompleted,
  selectMissing,
  TableRows,
  withApplyHooks,
} from "./src/localState";
import { pullChanges, SavedState } from "./src/pull";
import { countChanges, pushChanges } from "./src/push";

export { RevisionMovedError, ServerBehindError } from "./src/errors";
export { getReadState } from "./src/localState";
export type { ReadState, TableRows } from "./src/localState";

export interface PushAttempt {
  path: "transaction" | "staged";
  rows: number; // Deletions included
  bytes: number; // Estimated
}

export interface SyncOptions {
  /**
   * Asked right before every upload: on the first try, on the second, and when a
   * refused transaction falls back to staging. Return false to put the upload
   * off: nothing is sent, the rows stay unsent, the pull that came before is
   * kept, and syncMelonFire resolves.
   */
  shouldPush?: (push: PushAttempt) => boolean | Promise<boolean>;
  /**
   * Staged uploads only, after each group of rows. When stagedRows equals
   * totalRows, they're about to be published.
   */
  onStaged?: (stagedRows: number, totalRows: number) => void;
  /** Tables whose deletions go first when one push can't hold all of them. */
  deletionOrder?: string[];
}

export interface PushSummary {
  path: "none" | "transaction" | "staged"; // none: there was nothing to send
  deferred: boolean; // shouldPush said no
  rows: number; // Deletions included
  bytes: number; // Estimated
  revision?: number; // Set if pushed
  deletionsLeft: number; // Didn't fit, go with the next push
}

export interface SyncSummary {
  fullRead: boolean; // Everything from the first revision on was read
  pulledRows: number; // Rows and deletions the server sent
  push: PushSummary;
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
  completesFullRead: boolean;
  pulledRows: number; // Rows and deletions, without the additions
}

/** Pulls, then pushes. Throws what the second try threw. */
export async function syncMelonFire(
  database: Database,
  baseDoc: DocumentReference,
  options: SyncOptions = {},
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
  };

  // WatermelonDB docs say to attempt sync twice, because a failure the first
  // time can be resolved by re-pulling and reattempting again.
  try {
    await sync(database, baseDoc, options, summary);
  } catch (err) {
    if (err instanceof ServerBehindError) {
      throw err;
    }
    // Deliberately not catch errors on this one so that caller can know.
    await sync(database, baseDoc, options, summary);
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
    const missing = await selectMissing(database, olderRows);
    const pulledRows = countSyncChanges(changes);

    summary.pulledRows = pulledRows;
    summary.missingRows = countRows(missing);
    summary.added = summary.missingRows > 0 && (await shouldAdd(missing));

    return {
      changes,
      timestamp,
      additions: summary.added ? missing : {},
      completesFullRead: summary.added || summary.missingRows === 0,
      pulledRows,
    };
  });

  return summary;
}

// TODO(step 3): honor the options, and fill in bytes, deferred, deletionsLeft.
async function sync(
  database: Database,
  baseDoc: DocumentReference,
  _options: SyncOptions,
  summary: SyncSummary,
) {
  const push = async (params: SyncPushArgs) => {
    const rows = countSyncChanges(params.changes);
    const path = await pushChanges(baseDoc, params);
    summary.push = {
      ...summary.push,
      path,
      rows,
      revision: params.lastPulledAt,
    };
  };

  await synchronizeOnce(
    database,
    async saved => {
      const { changes, timestamp, isFullRead } = await pullChanges(
        tablesOf(database),
        baseDoc,
        saved,
      );
      return {
        changes,
        timestamp,
        additions: {},
        completesFullRead: isFullRead,
        pulledRows: countSyncChanges(changes),
      };
    },
    push,
    ({ completesFullRead, pulledRows }) => {
      summary.fullRead = summary.fullRead || completesFullRead;
      summary.pulledRows += pulledRows;
    },
  );
}

/** WatermelonDB's synchronize() with our own checks when it applies the pull. */
async function synchronizeOnce(
  database: Database,
  pull: (saved: SavedState) => Promise<PullToApply>,
  push?: (params: SyncPushArgs) => Promise<void>,
  onApplied?: (applied: PullToApply) => void,
) {
  let pulled: PullToApply;

  await synchronize({
    database: withApplyHooks(database, {
      beforeApply: () =>
        adaptToLocalRows(database, pulled.changes, pulled.additions),
      afterApply: async () => {
        if (pulled.completesFullRead) {
          await markFullReadCompleted(database);
        }
        onApplied?.(pulled);
      },
    }),
    pullChanges: async ({ lastPulledAt }) => {
      pulled = await pull({
        lastPulledAt,
        lastPushedRevision: await getLastPushedRevision(database),
      });
      return { changes: pulled.changes, timestamp: pulled.timestamp };
    },
    pushChanges: push,
    // The docs worringly say that "some edge cases may not be handled as well."
    // I don't even know what that really means, but we need this flag to be
    // true because we only keep the most recent record/version of each record.
    sendCreatedAsUpdated: true,
  });
}

// Tables without a model class can't be read or written through WatermelonDB.
const tablesOf = (database: Database) => Object.keys(database.collections.map);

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
  countChanges,
};
