import { DirtyRaw } from "@nozbe/watermelondb";
import {
  SyncDatabaseChangeSet,
  SyncPushArgs,
  SyncRejectedIds,
} from "@nozbe/watermelondb/sync";
import {
  collection,
  doc,
  DocumentReference,
  runTransaction,
  Transaction,
} from "@react-native-firebase/firestore";
import { OutdatedSchemaError, RevisionMovedError } from "./errors";
import {
  BATCH_COLLECTION,
  DELETE_COLLECTION,
  DeleteRecord,
  documentBytes,
  isOutdated,
  MelonBatchDoc,
  MelonFireBaseDoc,
  MelonSchema,
  ServerState,
  serverStateFrom,
  StoredSchema,
  stringBytes,
  TableDeletes,
  toStoredRow,
} from "./format";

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
   * totalRows, they're about to be published. Deletions don't count here: they
   * are sent when publishing.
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

export interface PushLimits {
  transactionRows: number; // Deletions included
  transactionBytes: number;
  stagingGroupRows: number;
  stagingGroupBytes: number;
  deletionsDocBytes: number;
  deletionsDocIds: number;
}

const KIB = 1024;
const MIB = 1024 * KIB;

// Firestore refuses requests above 10 MiB, and also those with too many index
// entries: of rows with about 20 fields of 4 KiB in total, 2,350 (9.1 MiB) went
// and 2,500 (9.6 MiB) didn't. With hardly any text, 2,700 rows went and 3,000
// (2.3 MiB) didn't.
const MAX_TRANSACTION_ROWS = 2000;
const MAX_TRANSACTION_BYTES = 8 * MIB;

// The server takes about 5 ms per row, whether rows come in groups of 250 or
// 2,000, and several groups at once aren't faster. So groups are small enough
// that little is lost when one has to be sent again.
const STAGING_GROUP_ROWS = 500;
const STAGING_GROUP_BYTES = 2 * MIB;

// Documents can have 1 MiB. A list of 8,500 ids of 120 characters (1,004 KiB)
// went, 8,900 didn't.
const MAX_DELETIONS_DOC_BYTES = 900 * KIB;

// The number of index entries per document is limited too, which short ids reach
// first: of 16 characters, 19,000 went and 30,000 were refused.
const MAX_DELETIONS_DOC_IDS = 15000;

// Any write to the profile document, which may hold the app's own fields too,
// makes the SDK send the whole transaction again. For a large one, staging is
// the better way out, because it only publishes in a transaction on the profile.
// Small ones keep the SDK's default of 5 attempts.
const LARGE_TRANSACTION_ATTEMPTS = 2;

// Everything is uploaded by then, so it's worth more than one try. Each has the
// SDK's own attempts on top.
const PUBLISH_ATTEMPTS = 3;

const DEFAULT_LIMITS: PushLimits = {
  transactionRows: MAX_TRANSACTION_ROWS,
  transactionBytes: MAX_TRANSACTION_BYTES,
  stagingGroupRows: STAGING_GROUP_ROWS,
  stagingGroupBytes: STAGING_GROUP_BYTES,
  deletionsDocBytes: MAX_DELETIONS_DOC_BYTES,
  deletionsDocIds: MAX_DELETIONS_DOC_IDS,
};

// How a transaction fails that staging can still get through
const REFUSAL_CODES = [
  "firestore/invalid-argument", // Too big
  "firestore/resource-exhausted", // Too big
  "firestore/aborted", // Lost every attempt to other writes on the profile
  "firestore/failed-precondition", // The same
  "firestore/deadline-exceeded",
];

/** Thrown to stop synchronize() before it marks anything as synced. */
export class PushDeferred extends Error {
  readonly name = "MelonFirePushDeferred";

  constructor(readonly summary: PushSummary) {
    super("shouldPush put the upload off");
  }
}

export interface PushArgs extends SyncPushArgs {
  schema: MelonSchema; // This device's
  backupSchema?: MelonSchema; // As of the pull, which is when `changes` were new
}

interface PushResult {
  summary: PushSummary;
  rejectedIds: SyncRejectedIds; // Not sent: they have to stay unsynced
}

/** A changed row as WatermelonDB passed it. It must not be changed. */
interface RowToPush {
  table: string;
  row: Readonly<DirtyRaw>;
  bytes: number;
}

/** The deletions that go into one document. */
interface DeletionList {
  deletes: TableDeletes;
  count: number;
  bytes: number;
}

interface Upload {
  path: "transaction" | "staged";
  baseDoc: DocumentReference;
  revision: number;
  schema: MelonSchema;
  backupSchema?: MelonSchema;
  rows: RowToPush[];
  deletions: DeletionList[];
  leftOver: DeletionList[]; // Deletions that this push can't hold
}

/*
The trick here is atomicity. You want to make sure the backup moves forward one
entire quanta at a time -- you don't want just some changes with the new
revision: you want either all changes from a revision, or none of them.

A Firestore transaction guarantees that, but it can hold only so much: requests
are limited to about 10 MiB, and to a number of index entries that a few thousand
rows reach (there's no limit of 500 writes anymore). Nor is there a way to know
for sure beforehand. So what surely fits goes into one transaction, since that
saves space; anything else, and what Firestore refuses, is staged first and then
published at once, to preserve atomicity.

Either way, the revision is the one that the pull right before has returned, and
a transaction checks that it's still the next one. If another device pushed
meanwhile, pushing would hide its changes or ours.

Old copies of deleted or changed rows stay where they are, in baseDoc's
collections or in earlier batches. Readers take the latest change of each row, so
a deletion that's listed is enough. Finding all the copies would take a look-up
per row and batch, and deleting them could make a push too big.

WatermelonDB later compares the rows it passed in with the database, to mark only
those as synced that haven't changed meanwhile. So they're copied before anything
is taken out of them, or none would ever be marked.
*/
export async function pushChanges(
  baseDoc: DocumentReference,
  { changes, lastPulledAt, schema, backupSchema }: PushArgs,
  options: SyncOptions = {},
  customLimits: Partial<PushLimits> = {}, // For tests
): Promise<PushResult> {
  const limits = { ...DEFAULT_LIMITS, ...customLimits };
  const deletions = listDeletions(changes, options.deletionOrder, limits);
  const upload: Upload = {
    path: "transaction",
    baseDoc,
    revision: lastPulledAt,
    schema,
    backupSchema,
    rows: listRows(baseDoc, changes),
    deletions,
    leftOver: [],
  };

  if (fitsTransaction(upload, limits)) {
    await assertShouldPush(upload, options);
    try {
      await pushInTransaction(upload, limits);
      return resultOf(upload);
    } catch (err) {
      if (!isWorthStaging(err, upload, limits)) {
        throw err;
      }
    }
  }

  // A batch has a single list of deletions. The rest goes with the next push.
  const staged: Upload = {
    ...upload,
    path: "staged",
    deletions: deletions.slice(0, 1),
    leftOver: deletions.slice(1),
  };
  await assertShouldPush(staged, options);
  await pushStaged(staged, limits, options.onStaged);
  return resultOf(staged);
}

/** Only points to the rows: a second copy of a large library may not fit. */
function listRows(
  baseDoc: DocumentReference,
  changes: SyncDatabaseChangeSet,
): RowToPush[] {
  const rows: RowToPush[] = [];

  Object.keys(changes).forEach(table => {
    const { created, updated } = changes[table];

    [created, updated].forEach(raws =>
      raws.forEach(row => {
        const path = `${baseDoc.path}/${table}/${encodeURIComponent(row.id)}`;
        const bytes = documentBytes(path, toStoredRow(row, 0));
        rows.push({ table, row, bytes });
      }),
    );
  });
  return rows;
}

/** Fills one document after the other, in the order given. */
function listDeletions(
  changes: SyncDatabaseChangeSet,
  deletionOrder: string[] = [],
  { deletionsDocBytes, deletionsDocIds }: PushLimits,
): DeletionList[] {
  const lists: DeletionList[] = [];
  const tables = new Set(deletionOrder.concat(Object.keys(changes)));

  tables.forEach(table =>
    changes[table]?.deleted.forEach(rawId => {
      const id = encodeURIComponent(rawId);
      const bytes = stringBytes(id);
      let list = lists[lists.length - 1];

      if (
        !list ||
        list.count >= deletionsDocIds ||
        list.bytes + bytes > deletionsDocBytes
      ) {
        list = {
          deletes: {},
          count: 0,
          bytes: documentBytes(DELETE_COLLECTION, {
            revision: 0,
            deletes: null,
          }),
        };
        lists.push(list);
      }
      if (!list.deletes[table]) {
        list.deletes[table] = [];
        list.bytes += stringBytes(table);
      }
      list.deletes[table].push(id);
      list.count++;
      list.bytes += bytes;
    }),
  );
  return lists;
}

const sum = (numbers: number[]) =>
  numbers.reduce((total, number) => total + number, 0);

const countDeletions = (lists: DeletionList[]) =>
  sum(lists.map(({ count }) => count));

const countBytes = (parts: Array<{ bytes: number }>) =>
  sum(parts.map(({ bytes }) => bytes));

const attemptOf = ({ path, rows, deletions }: Upload): PushAttempt => ({
  path,
  rows: rows.length + countDeletions(deletions),
  bytes: countBytes(rows) + countBytes(deletions),
});

const summaryOf = (upload: Upload) => ({
  ...attemptOf(upload),
  deletionsLeft: countDeletions(upload.leftOver),
});

function resultOf(upload: Upload): PushResult {
  const rejectedIds: SyncRejectedIds = {};

  upload.leftOver.forEach(({ deletes }) =>
    Object.keys(deletes).forEach(table => {
      rejectedIds[table] = (rejectedIds[table] ?? []).concat(
        deletes[table].map(decodeURIComponent),
      );
    }),
  );
  return {
    summary: {
      ...summaryOf(upload),
      deferred: false,
      revision: upload.revision,
    },
    rejectedIds,
  };
}

async function assertShouldPush(upload: Upload, { shouldPush }: SyncOptions) {
  if (shouldPush && !(await shouldPush(attemptOf(upload)))) {
    throw new PushDeferred({ ...summaryOf(upload), deferred: true });
  }
  // Checking it as of the pull is enough: another device can only change it along
  // with the revision, which our transaction notices.
  if (isOutdated(upload.schema, upload.backupSchema)) {
    throw new OutdatedSchemaError(
      upload.backupSchema!.version,
      upload.schema.version,
    );
  }
}

/** What to store with a push. It never goes back to an older version. */
const schemaToStore = ({
  schema,
  backupSchema,
  revision,
}: Upload): StoredSchema => ({
  ...(backupSchema && backupSchema.version > schema.version
    ? backupSchema
    : schema),
  revision,
});

function fitsTransaction(upload: Upload, limits: PushLimits) {
  const { rows, bytes } = attemptOf(upload);
  return rows <= limits.transactionRows && bytes <= limits.transactionBytes;
}

/** Whether staging would send it in several requests. */
const isLarge = ({ rows }: Upload, limits: PushLimits) =>
  rows.length > limits.stagingGroupRows ||
  countBytes(rows) > limits.stagingGroupBytes;

/**
 * Whether staging can get through where a transaction failed with `err`. It can
 * for a large one whatever the reason, unless another device was faster: on a bad
 * connection, one long request may fail every time.
 *
 * It's safe even if the transaction has landed after all, or still does. Whichever
 * of the two comes first, the other finds that the revision has moved.
 */
const isWorthStaging = (err: any, upload: Upload, limits: PushLimits) =>
  REFUSAL_CODES.includes(err?.code) ||
  (isLarge(upload, limits) && !(err instanceof RevisionMovedError));

/** Requires that the upload fits, see fitsTransaction(). */
async function pushInTransaction(upload: Upload, limits: PushLimits) {
  const { baseDoc, revision, rows, deletions } = upload;

  await runTransaction(
    baseDoc.firestore,
    async trans => {
      assertNotMoved(await getServerState(trans, baseDoc), revision);

      setRows(trans, baseDoc, revision, rows);
      deletions.forEach(({ deletes }) => {
        const record: DeleteRecord = { revision, deletes };
        trans.set(doc(collection(baseDoc, DELETE_COLLECTION)), record);
      });

      const updatedBase: Omit<MelonFireBaseDoc, "melonBatchTokens"> = {
        melonLatestRevision: revision,
        melonLatestDate: new Date().toISOString(),
        melonSchema: schemaToStore(upload),
      };
      // Merging to not overwrite any batch tokens.
      trans.set(baseDoc, updatedBase, { merge: true });
    },
    isLarge(upload, limits)
      ? { maxAttempts: LARGE_TRANSACTION_ATTEMPTS }
      : undefined,
  );
}

/*
When we have more changes than can fit in a transaction, we can't just start
bulk-overwriting existing docs/rows in our baseDoc's table collections (because
if we fail to complete 100% of the writes, we'll leave those tables in an
inconsistent state). Instead, we need to write all the docs/rows in a place
where no one else is impacted, and only make an atomic update to
melonLatestRevision once 100% of docs/rows have been written.

To do this, we write all our changes in a fresh doc under baseDoc/melonBatches.
This doc then contains collections for all the tables we need to write. We can
fail without impacting DB integrity because no one knows about this subdoc until
we succeed with 100% of our doc/row writes, at which point we populate the
"tokens" object in baseDoc with our revision number and batch token atomically.

There are two consequences to this approach:

1. Changed rows in the DB are duplicated for every create/update that happens
in a staged push. Instead of just overwriting existing rows, we need to instead
copy them into a melonBatch doc. Without larger transactions, I do not believe
there is an alternative to this (that doesn't involve wholesale copying of the
entire database into atomically-switchable a/b copies).
2. It complicates pullChanges, which must now merge these batches intelligently.

If we fail, what we've staged stays. All we know then is that we got no answer:
the batch may have been published, and cleaning up would delete a live one.
*/
async function pushStaged(
  upload: Upload,
  limits: PushLimits,
  onStaged?: SyncOptions["onStaged"],
) {
  const { baseDoc, revision, rows, deletions } = upload;
  const batchDoc = doc(collection(baseDoc, BATCH_COLLECTION));
  let stagedRows = 0;

  for (const group of groupRows(rows, limits)) {
    // Nothing is read, but a writeBatch would wait for a connection forever,
    // and a transaction fails.
    await runTransaction(baseDoc.firestore, async trans =>
      setRows(trans, batchDoc, revision, group),
    );
    stagedRows += group.length;
    onStaged?.(stagedRows, rows.length);
  }

  await publish(
    baseDoc,
    batchDoc,
    schemaToStore(upload),
    deletions[0]?.deletes ?? {},
  );
}

function groupRows(
  rows: RowToPush[],
  { stagingGroupRows, stagingGroupBytes }: PushLimits,
): RowToPush[][] {
  const groups: RowToPush[][] = [];
  let group: RowToPush[];
  let groupBytes = 0;

  rows.forEach(row => {
    if (
      !group ||
      group.length >= stagingGroupRows ||
      groupBytes + row.bytes > stagingGroupBytes
    ) {
      group = [];
      groupBytes = 0;
      groups.push(group);
    }
    group.push(row);
    groupBytes += row.bytes;
  });
  return groups;
}

/** Integrates a batch that's completely written into the main backup. */
async function publish(
  baseDoc: DocumentReference,
  batchDoc: DocumentReference,
  schema: StoredSchema,
  deletes: TableDeletes,
) {
  const { revision } = schema;

  for (let attempt = 1; ; attempt++) {
    try {
      return await runTransaction(baseDoc.firestore, async trans => {
        const server = await getServerState(trans, baseDoc);

        // An earlier attempt has landed, and only its answer was lost
        if (server.batchTokens[revision] === batchDoc.id) {
          return;
        }
        assertNotMoved(server, revision);

        const root: MelonBatchDoc = {
          melonLatestRevision: revision,
          melonLatestDate: new Date().toISOString(),
          deletes,
        };
        const updatedBase: MelonFireBaseDoc = {
          melonLatestRevision: root.melonLatestRevision,
          melonLatestDate: root.melonLatestDate,
          melonBatchTokens: { ...server.batchTokens, [revision]: batchDoc.id },
          melonSchema: schema,
        };
        trans.set(batchDoc, root);
        // We merge when writing baseDoc so that we don't overwrite other things.
        trans.set(baseDoc, updatedBase, { merge: true });
      });
    } catch (err) {
      if (err instanceof RevisionMovedError || attempt >= PUBLISH_ATTEMPTS) {
        throw err;
      }
    }
  }
}

const getServerState = async (trans: Transaction, baseDoc: DocumentReference) =>
  serverStateFrom(await trans.get(baseDoc));

function assertNotMoved({ nextRevision }: ServerState, revision: number) {
  if (nextRevision !== revision) {
    throw new RevisionMovedError(revision, nextRevision);
  }
}

/** `root` is the baseDoc or a batchDoc. */
function setRows(
  trans: Transaction,
  root: DocumentReference,
  revision: number,
  rows: RowToPush[],
) {
  rows.forEach(({ table, row }) => {
    // Ok - this needs to be explained a bit. We "set" instead of "update" (even
    // for update changes) because this row is written in a collection where the
    // record might not exist: it might be in an earlier batch, or this one is new.
    // This will continue to work as long as WatermelonDB sends complete rows for
    // each update.
    trans.set(
      doc(collection(root, table), encodeURIComponent(row.id)),
      toStoredRow(row, revision),
    );
  });
}
