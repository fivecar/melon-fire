import { DirtyRaw } from "@nozbe/watermelondb";
import { MigrationSyncChanges } from "@nozbe/watermelondb/Schema/migrations/getSyncChanges";
import { SyncDatabaseChangeSet } from "@nozbe/watermelondb/sync";
import {
  collection,
  doc,
  DocumentReference,
  getDocFromServer,
  getDocsFromServer,
  limit,
  orderBy,
  query,
  Query,
  QueryDocumentSnapshot,
  runTransaction,
  startAfter,
  where,
} from "@react-native-firebase/firestore";
import { BackupDamagedError, ServerBehindError } from "./errors";
import {
  BATCH_COLLECTION,
  ChangeRecordWithWatermelonInternals,
  DELETE_COLLECTION,
  DeleteRecord,
  MelonBatchDoc,
  MelonSchema,
  MIN_REVISION,
  removeMelonFields,
  removeWatermelonInternals,
  ServerState,
  serverStateFrom,
  stringBytes,
  TableDeletes,
} from "./format";
import { TableRows } from "./localState";

// Giving up a transaction looks to the SDK like a reason to run it again
const READ_ONLY = { maxAttempts: 1 };

// A batch can be as large as the database, so it's read in pages: the SDK holds a
// query's whole answer in memory, on Android at about three times its size, where
// many phones give an app 192 MB. Smaller pages would be slower, because before
// each one, the SDK searches all rows of the collection that are in its cache.
const PAGE_BYTES = 32 * 1024 * 1024;
const MAX_PAGE_ROWS = 10_000; // Small rows take far more memory than their size
const FIRST_PAGE_ROWS = 16; // Their size isn't known yet, and one can have 1 MiB
const MAX_PAGE_GROWTH = 10; // In case the next rows are much larger
const SAMPLE_ROWS = 100;

interface Change {
  revision: number;
  row?: DirtyRaw; // Missing if it's a deletion
}

interface Page {
  table: string;
  rows: Query; // All of the table's rows in the batch
  pageQuery: Query; // Those from this page on
}

// How many rows of each table to ask for next, as far as we know their size
type PageSizes = Map<string, number>;

// The latest change of every row that was read. Ids are the rows' own, not
// url-encoded.
type LatestChanges = Map<string, Map<string, Change>>; // by table, then id

export interface SavedState {
  lastPulledAt?: number | null; // The position: the revision to pull from next
  lastPushedRevision?: number | null;
  // What the app's database schema has got since the last pull, if anything
  migration?: MigrationSyncChanges;
}

export interface PulledChanges {
  // What a normal pull brings: everything from the saved position on. Note we
  // only ever have updates (and no creates) because we use sendCreatedAsUpdated:
  // true in the sync config.
  changes: SyncDatabaseChangeSet;
  // Rows whose latest change is below the saved position. None unless
  // `fromRevision` is, or the schema has changed.
  olderRows: TableRows;
  timestamp: number;
  isFullRead: boolean;
  schema?: MelonSchema; // The latest that the backup was pushed with
}

/*
Pull is more complicated that it sounds because of batching limits in Firestore.
Tables of records (rows in the DB == docs in our backup) are kept as collections
under baseDoc when possible (i.e. when firestore batches allow atomic commits),
but larger changes are atomically added as subDocs in the baseDoc/melonBatches
collection.

This means, whenever pulling a set of revisions, we need to look for each of them
in baseDoc or melonBatches as appropriate, and keep the latest change per row.

Everything is read from the server. The SDK's cache would answer when there's no
connection, and an empty cache looks like an empty backup: the position would
move past rows that were never read. So any failed read has to throw.

A note on "timestamps": we don't use them, so that we avoid tricky sync issues
where timestamps might be different on different machines (though I'm told large
scale cloud systems like Firestore might guarantee that timestamps are the same
across all machines). Instead, we use a revision number that's incremented each
time you write. So when you pull, the returned timestamp will be one revision
beyond the last written revision (i.e. it's exclusive); when you push, you'll
push at the same timestamp as when you last pulled.
*/
export async function pullChanges(
  tables: string[],
  baseDoc: DocumentReference,
  saved: SavedState,
  fromRevision = saved.lastPulledAt ?? MIN_REVISION,
): Promise<PulledChanges> {
  const { migration } = saved;
  const server = await readServerState(baseDoc, nextRevisionKnownTo(saved));

  const { latest, nextRevision, schema } = await readChanges(
    tables,
    baseDoc,
    migration && mayHoldMoreThan(migration, server)
      ? MIN_REVISION
      : fromRevision,
    server,
  );

  return {
    ...splitAtPosition(latest, saved.lastPulledAt ?? MIN_REVISION),
    timestamp: nextRevision,
    isFullRead: fromRevision === MIN_REVISION,
    schema,
  };
}

/**
 * Whether what this device has pulled so far may have had tables or columns that
 * its schema didn't have then. They were dropped, so it has to be read again.
 * `server` may be outdated, but not older than what was pulled.
 */
const mayHoldMoreThan = (
  { from }: NonNullable<MigrationSyncChanges>,
  { schema }: ServerState,
) => !schema || schema.version > from;

/**
 * Reads the backup's state for the start of a pull: `minNextRevision` or beyond.
 *
 * getDocFromServer comes first because without a connection it fails soon, and
 * with a clear error. But if the app listens to the same document, the SDK can
 * answer from that listener, which may not have caught up yet, for example right
 * after the app was suspended. So it proves neither that the backup was set back
 * nor that there's nothing new, which readChanges() confirms at the end.
 */
async function readServerState(
  baseDoc: DocumentReference,
  minNextRevision: number,
): Promise<ServerState> {
  const server = serverStateFrom(await getDocFromServer(baseDoc));

  return server.nextRevision >= minNextRevision
    ? server
    : confirmServerState(baseDoc, minNextRevision);
}

/**
 * Like readServerState(), but in a transaction, which always asks the server.
 * @throws ServerBehindError if the backup is behind `minNextRevision`.
 */
async function confirmServerState(
  baseDoc: DocumentReference,
  minNextRevision: number,
): Promise<ServerState> {
  let server: ServerState | undefined;

  try {
    await runTransaction(
      baseDoc.firestore,
      async trans => {
        server = serverStateFrom(await trans.get(baseDoc));
        // There's nothing to commit, and Firestore refuses to commit a read of a
        // document that has been deleted.
        throw Error("Only the read was needed");
      },
      READ_ONLY,
    );
  } catch (err) {
    if (!server) {
      throw err;
    }
  }

  if (server!.nextRevision < minNextRevision) {
    throw new ServerBehindError(minNextRevision, server!.nextRevision);
  }
  return server!;
}

/** The lowest next revision that the backup can have, going by this device. */
function nextRevisionKnownTo({
  lastPulledAt,
  lastPushedRevision,
}: SavedState): number {
  if (!lastPulledAt) {
    return MIN_REVISION;
  }
  // The position stays at the revision this phone pushed until the next pull, so
  // on its own it wouldn't show that exactly that push is gone.
  return Math.max(lastPulledAt, (lastPushedRevision ?? 0) + 1);
}

/**
 * Reads from `fromRevision` until there's nothing newer. A push that lands while
 * we read moves rows to its own revision, out of the range that's being read.
 * They'd be missed if we didn't look again and go on from where we stopped.
 */
async function readChanges(
  tables: string[],
  baseDoc: DocumentReference,
  fromRevision: number,
  server: ServerState,
): Promise<{
  latest: LatestChanges;
  nextRevision: number;
  schema?: MelonSchema;
}> {
  const latest: LatestChanges = new Map(
    tables.map(table => [table, new Map()]),
  );
  const pageSizes: PageSizes = new Map();
  let start = fromRevision;
  let current = server;

  // At least once: `server` may be outdated, and only what the server confirms
  // proves that there's nothing newer. Apps delete rows because of that.
  do {
    await readRevisions(baseDoc, start, current, latest, pageSizes);
    start = current.nextRevision;
    current = await confirmServerState(baseDoc, start);
  } while (start < current.nextRevision);

  return { latest, nextRevision: start, schema: current.schema };
}

// It's much faster to pull changes over multiple revisions when they're
// contiguous in baseDoc -- so we go through revisions here in baseDoc clumps
// until they're interrupted by a melonBatch.
async function readRevisions(
  baseDoc: DocumentReference,
  fromRevision: number,
  { nextRevision, batchTokens }: ServerState,
  latest: LatestChanges,
  pageSizes: PageSizes,
) {
  let start = fromRevision;

  while (start < nextRevision) {
    let end = start + 1; // Exclusive

    if (start in batchTokens) {
      await readBatch(baseDoc, batchTokens[start], start, latest, pageSizes);
    } else {
      while (end < nextRevision && !(end in batchTokens)) {
        end++;
      }
      await Promise.all([
        readRows(baseDoc, start, end, latest),
        readDeletions(baseDoc, start, end, latest),
      ]);
    }
    start = end;
  }
}

async function readBatch(
  baseDoc: DocumentReference,
  token: string,
  revision: number,
  latest: LatestChanges,
  pageSizes: PageSizes,
) {
  const batchDoc = doc(collection(baseDoc, BATCH_COLLECTION), token);
  const tables = Array.from(latest.keys());

  // The first pages are read together, so they share what one page may have
  const firstPages = tables.map(table => {
    const rows = rowsOf(batchDoc, table, revision, revision + 1);
    const knownSize = pageSizes.get(table);
    const size = knownSize
      ? Math.ceil(knownSize / tables.length)
      : FIRST_PAGE_ROWS;
    return readPage({ table, rows, pageQuery: rows }, size, latest, pageSizes);
  });
  const [batchSnap, nextPages] = await Promise.all([
    getDocFromServer(batchDoc),
    Promise.all(firstPages),
  ]);

  // It's published together with its token, so this backup is damaged. Going on
  // would skip the batch's deletions for good.
  if (!batchSnap.exists()) {
    throw new BackupDamagedError(revision, token);
  }
  keepDeletions(latest, revision, (batchSnap.data() as MelonBatchDoc).deletes);

  // One after the other, so that only one large page is in memory
  for (let page of nextPages) {
    while (page) {
      const size = pageSizes.get(page.table)!;
      page = await readPage(page, size, latest, pageSizes);
    }
  }
}

/** Returns the page after this one, or undefined if it was the last. */
async function readPage(
  { table, rows, pageQuery }: Page,
  size: number,
  latest: LatestChanges,
  pageSizes: PageSizes,
): Promise<Page | undefined> {
  const { docs } = await getDocsFromServer(query(pageQuery, limit(size)));

  if (docs.length) {
    pageSizes.set(table, nextPageSize(docs));
  }
  // Made before keepRows(), which removes the revision that it goes by
  const nextPage =
    docs.length < size
      ? undefined
      : { table, rows, pageQuery: query(rows, startAfter(docs[size - 1])) };

  keepRows(docs, table, latest);
  return nextPage;
}

/** How many rows make up PAGE_BYTES, going by a sample of the page before. */
function nextPageSize(docs: QueryDocumentSnapshot[]): number {
  const step = Math.ceil(docs.length / SAMPLE_ROWS);
  const sample = docs.filter((_, index) => index % step === 0);
  const bytes = stringBytes(JSON.stringify(sample.map(snap => snap.data()))); // Roughly

  return Math.min(
    Math.ceil(PAGE_BYTES / (bytes / sample.length)),
    docs.length * MAX_PAGE_GROWTH,
    MAX_PAGE_ROWS,
  );
}

/**
 * Reads what was pushed outside of batches. Not in pages: a query with a limit gets
 * very slow if rows in the SDK's cache were changed elsewhere, since the SDK fills
 * the page up again for each of them. Since v5, the rows of a batch never change.
 */
async function readRows(
  baseDoc: DocumentReference,
  startRevision: number,
  endRevision: number, // exclusive!
  latest: LatestChanges,
) {
  await Promise.all(
    Array.from(latest.keys()).map(async table => {
      const { docs } = await getDocsFromServer(
        rowsOf(baseDoc, table, startRevision, endRevision),
      );
      keepRows(docs, table, latest);
    }),
  );
}

/** `root` is the baseDoc or a batchDoc. */
const rowsOf = (
  root: DocumentReference,
  table: string,
  startRevision: number,
  endRevision: number, // exclusive!
) =>
  query(
    collection(root, table),
    where("melonFireRevision", ">=", startRevision),
    where("melonFireRevision", "<", endRevision),
    orderBy("melonFireRevision"),
  );

function keepRows(
  docs: QueryDocumentSnapshot[],
  table: string,
  latest: LatestChanges,
) {
  docs.forEach(snap => {
    // We shouldn't have uploaded those internals... but now we have to
    // accept that our type, coming out of the cloud, will always have the
    // possibility of having internals.
    const stored = snap.data() as ChangeRecordWithWatermelonInternals;
    const revision = stored.melonFireRevision;
    const row = removeMelonFields(removeWatermelonInternals(stored));

    keepLatest(latest, table, row.id, { revision, row });
  });
}

async function readDeletions(
  baseDoc: DocumentReference,
  startRevision: number,
  endRevision: number, // exclusive!
  latest: LatestChanges,
) {
  const snaps = await getDocsFromServer(
    query(
      collection(baseDoc, DELETE_COLLECTION),
      where("revision", ">=", startRevision),
      where("revision", "<", endRevision),
    ),
  );

  snaps.docs.forEach(snap => {
    const { revision, deletes } = snap.data() as DeleteRecord;
    keepDeletions(latest, revision, deletes);
  });
}

function keepDeletions(
  latest: LatestChanges,
  revision: number,
  deletes: TableDeletes,
) {
  Object.keys(deletes).forEach(table =>
    deletes[table].forEach(id =>
      keepLatest(latest, table, decodeURIComponent(id), { revision }),
    ),
  );
}

/** A deletion wins over a row of the same revision. */
function keepLatest(
  latest: LatestChanges,
  table: string,
  id: string,
  change: Change,
) {
  const changes = latest.get(table);
  if (!changes) {
    return; // Written by an app version that has more tables than this one
  }

  const known = changes.get(id);
  if (
    !known ||
    change.revision > known.revision ||
    (change.revision === known.revision && !change.row)
  ) {
    changes.set(id, change);
  }
}

function splitAtPosition(
  latest: LatestChanges,
  position: number,
): Pick<PulledChanges, "changes" | "olderRows"> {
  const changes: SyncDatabaseChangeSet = {};
  const olderRows: TableRows = {};

  latest.forEach((tableChanges, table) => {
    changes[table] = { created: [], updated: [], deleted: [] };
    olderRows[table] = [];

    tableChanges.forEach(({ revision, row }, id) => {
      if (revision < position) {
        // Older deletions have done their part: they've replaced older rows.
        if (row) {
          olderRows[table].push(row);
        }
      } else if (row) {
        changes[table].updated.push(row);
      } else {
        changes[table].deleted.push(id);
      }
    });
  });

  return { changes, olderRows };
}
