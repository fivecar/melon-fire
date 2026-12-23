import { DirtyRaw } from "@nozbe/watermelondb";
import { SyncDatabaseChangeSet, SyncPushArgs } from "@nozbe/watermelondb/sync";
import {
  collection,
  doc,
  DocumentData,
  DocumentReference,
  DocumentSnapshot,
  getDoc,
  getDocs,
  runTransaction,
  writeBatch,
  WriteBatch,
} from "@react-native-firebase/firestore";
import {
  BATCH_COLLECTION,
  ChangeRecord,
  ChangeRecordWithWatermelonInternals,
  DELETE_COLLECTION,
  DeleteRecord,
  MelonBatchDoc,
  MelonFireBaseDoc,
  removeWatermelonInternals,
  serverStateFrom,
  TableDeletes,
} from "./format";

interface DeleteRef {
  ref: DocumentReference;
  id: string;
}

interface AllDeleteRefs {
  [tableName: string]: DeleteRef[];
}

const MAX_TRANSACTION_WRITES = 500; // From firebase docs

/*
The trick here is atomicity. You want to make sure the backup moves forward one
entire quanta at a time -- you don't want just some changes with the new
timestamp: you want either all changes from a timestamp, or none of them.

But the problem is that Firestore transactions can at most have 500 writes. If
you have more than 500 changes that need to be atomic, you'll need something
else to guarantee that. We prefer pushAllChanges when things fit into one
transaction, since its saves space; but we pushBatchedChanges otherwise, to
preserve atomicity.
*/
export async function pushChanges(
  baseDoc: DocumentReference,
  params: SyncPushArgs,
): Promise<"transaction" | "staged"> {
  const delRefs = await findDeleteRefs(baseDoc, params);
  let delChanges = 0;

  Object.keys(delRefs).forEach(table => (delChanges += delRefs[table].length));

  if (countChanges(params.changes, delChanges) < MAX_TRANSACTION_WRITES) {
    await pushAllChanges(baseDoc, params, delRefs);
    return "transaction";
  } else {
    await pushBatchedChanges(baseDoc, params, delRefs);
    return "staged";
  }
}

/**
 * returns refs with url-encoded ids!
 */
async function findDeleteRefs(
  baseDoc: DocumentReference,
  params: SyncPushArgs,
): Promise<AllDeleteRefs> {
  const delRefs: AllDeleteRefs = {};

  for (const table of Object.keys(params.changes)) {
    const deletedIds = params.changes[table].deleted;
    const baseSnaps = await Promise.all(
      deletedIds.map(id => getDoc(doc(collection(baseDoc, table), encodeURIComponent(id)))),
    );
    const baseExists = baseSnaps.filter(snap => snap.exists());

    if (baseExists.length > 0) {
      delRefs[table] = baseExists.map(snap => ({
        ref: snap.ref,
        id: encodeURIComponent(snap.data().id),
      }));
    }

    // We need to search through all past batches, even though we know
    // params.lastPulledAt, because the record could have been created from
    // anytime back. This isn't awesome.
    const batchSnaps = await getDocs(collection(baseDoc, BATCH_COLLECTION));

    // Next, check for deleted rows in all relevant batches. Remember that the
    // same row can occur in multiple batches (e.g. multiple updates).
    const delInBatchPromises: Promise<
      DocumentSnapshot<DocumentData>
    >[] = [];
    deletedIds.forEach(id =>
      delInBatchPromises.push(
        ...batchSnaps.docs.map(batch =>
          getDoc(doc(collection(batch.ref, table), encodeURIComponent(id))),
        ),
      ),
    );
    const delInBatchSnaps = await Promise.all(delInBatchPromises);
    const delInBatchExists = delInBatchSnaps.filter(snap => snap.exists());

    if (delInBatchExists.length > 0) {
      const refs = delInBatchExists.map(snap => ({
        ref: snap.ref,
        id: encodeURIComponent(snap.data().id),
      }));
      if (table in delRefs) {
        delRefs[table].push(...refs);
      } else {
        delRefs[table] = refs;
      }
    }
  }

  return delRefs;
}

/*
Writes every set/update as a doc, augmenting it with a change marker and
a revision number so that we can pull them efficiently later.
Requires that params.changes contains less than MAX_TRANSACTION_WRITES!
 */
async function pushAllChanges(
  baseDoc: DocumentReference,
  params: SyncPushArgs,
  delRefs: AllDeleteRefs,
): Promise<void> {
  const { lastPulledAt, changes } = params;

  return await runTransaction(baseDoc.firestore, async trans => {
    const baseSnap = await trans.get(baseDoc);
    const { nextRevision: revision } = serverStateFrom(baseSnap);
    const tableDeletes: TableDeletes = {};

    if (revision !== lastPulledAt) {
      throw Error(
        `Local DB out of sync. Last pulled changes up to ${
          lastPulledAt - 1
        }, but now attempting to push revision ${revision}`,
      );
    }

    Object.keys(changes).forEach(table => {
      function storeRawInTrans(raw: DirtyRaw) {
        const rawRec: ChangeRecordWithWatermelonInternals = {
          ...(raw as ChangeRecordWithWatermelonInternals),
          melonFireRevision: revision,
        };
        const rec = removeWatermelonInternals(rawRec);

        // This is a set, not an update, for reasons outlined in
        // pushBatchedChanges. TL;DR is that you can't be guaranteed any
        // particular row/doc exists; they might be sequestered in a tokened
        // batch.
        trans.set(
          doc(collection(baseDoc, table), encodeURIComponent(rec.id)),
          rec,
        );
      }

      changes[table].created.forEach(storeRawInTrans);
      changes[table].updated.forEach(storeRawInTrans);

      if (table in delRefs) {
        // delRef ids are already url-encoded
        tableDeletes[table] = delRefs[table].map(ref => ref.id);
        delRefs[table].forEach(delRef => {
          trans.delete(delRef.ref);
        });
      }
    });

    if (Object.keys(tableDeletes).length) {
      const record: DeleteRecord = {
        revision,
        deletes: tableDeletes,
      };
      trans.set(doc(collection(baseDoc, DELETE_COLLECTION)), record);
    }

    const updatedBase: Omit<MelonFireBaseDoc, "melonBatchTokens"> = {
      melonLatestRevision: revision,
      melonLatestDate: new Date().toISOString(),
    };

    // This is why you need less than MAX_TRANSACTION_WRITES of changes: you
    // need this one more write in order to update the baseDoc. Merging to not
    // overwrite any batch tokens.
    trans.set(baseDoc, updatedBase, { merge: true });
  });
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
in a batch larger than 500 writes. Instead of just overwriting exitsing rows,
we need to instead copy them into a melonBatch doc. Without larger transactions,
I do not believe there is an alternative to this (that doesn't involve
wholesale copying of the entire database into atomically-switchable a/b
copies).
2. It complicates pullChanges, which must now merge these batches intelligently.
*/
async function pushBatchedChanges(
  baseDoc: DocumentReference,
  params: SyncPushArgs,
  delRefs: AllDeleteRefs,
): Promise<void> {
  const { lastPulledAt, changes } = params;
  const batchDoc = doc(collection(baseDoc, BATCH_COLLECTION));
  const baseSnap = await getDoc(baseDoc);
  const { nextRevision: revision, batchTokens } = serverStateFrom(baseSnap);

  let batch = new BatchWriter(batchDoc, revision);
  const deletes: TableDeletes = {};

  if (revision !== lastPulledAt) {
    throw Error(
      `Local DB out of sync. Last pulled changes up to ${
        lastPulledAt - 1
      }, but now attempting to push revision ${revision}`,
    );
  }

  // This is deliberately written to serially await through these iterables
  // so that BatchWriter can actually work reliably.
  for (const table of Object.keys(changes)) {
    for (const raw of Object.values(changes[table].created)) {
      await batch.created(
        table,
        removeWatermelonInternals(raw as ChangeRecordWithWatermelonInternals),
      );
    }

    for (const raw of Object.values(changes[table].updated)) {
      await batch.updated(
        table,
        removeWatermelonInternals(raw as ChangeRecordWithWatermelonInternals),
      );
    }

    if (table in delRefs) {
      // Note that delRef ids are already url-encoded
      deletes[table] = delRefs[table].map(ref => ref.id);
      await batch.deleted(delRefs[table].map(dr => dr.ref));
    }
  }

  await batch.flush();

  // If we haven't thrown by now, we're 100% successful writing all rows. Now
  // we attempt an atomic write that will integrate us into the main backup.
  try {
    await runTransaction(baseDoc.firestore, async trans => {
      const date = new Date().toISOString();
      const baseUpdate: Omit<MelonFireBaseDoc, "melonDeletes"> = {
        melonBatchTokens: {
          ...batchTokens,
          [revision]: batchDoc.id,
        },
        melonLatestDate: date,
        melonLatestRevision: revision,
      };
      const root: MelonBatchDoc = {
        melonLatestRevision: revision,
        melonLatestDate: date,
        deletes,
      };

      if (revision !== lastPulledAt) {
        throw Error(
          `Local DB out of sync. Last pulled changes up to ${
            lastPulledAt - 1
          }, but now attempting to push revision ${revision}`,
        );
      }

      trans.set(batchDoc, root);

      // We merge when writing baseDoc so that we don't overwrite other things.
      trans.set(baseDoc, baseUpdate, { merge: true });
    });
  } catch (err) {
    // If we fail to atomically integrate, attempt to roll back our changes.
    const rollbackRefs = [];

    for (const table of Object.keys(changes)) {
      const writtenDocs = await getDocs(collection(batchDoc, table));

      rollbackRefs.push(writtenDocs.docs.map(snap => snap.ref));
    }
    for (
      let iBlock = 0;
      iBlock < rollbackRefs.length / MAX_TRANSACTION_WRITES + 1;
      iBlock++
    ) {
      const block = rollbackRefs.slice(
        iBlock * MAX_TRANSACTION_WRITES,
        (iBlock + 1) * MAX_TRANSACTION_WRITES,
      );
      const batch = writeBatch(baseDoc.firestore);

      for (const ref of block) {
        batch.delete(ref);
      }
      await batch.commit();
    }

    // Now rethrow so that synchronize know we failed, and will reattempt.
    throw err;
  }
}

export function countChanges(
  changes: SyncDatabaseChangeSet,
  deleteCount: number,
): number {
  // You can't just assume changes[table].deleted.length is the number of
  // deletes, because it's possible that a row occurs in multiple batches and
  // thus requires multiple deletes. Use the result findDeleteRefs instead.
  const tableCounts = Object.keys(changes).map(table => {
    return changes[table].created.length + changes[table].updated.length;
  });

  // If we have any deletions at all, we need to account for the extra
  // DeleteRecord doc that we'll write. So we +1 when we have any deletions.
  return (
    tableCounts.reduce((prev, cur) => prev + cur, 0) +
    (deleteCount > 0 ? deleteCount + 1 : 0)
  );
}

// Collects writes until the batch count is hit, at which point it commits
// the batch and begins collecting more. Note that deletions are complicated --
// since the existence of the doc can't be guaranteed within the batch itself,
// deletions need to be explicitly tracked and later reconciled during
// pullChanges.
//
// Usage: You create one of these, call a bunch of set/delete, and then flush()
// when you're done. You must flush, because there might be an unwritten partial
// batch.
class BatchWriter {
  private batch: WriteBatch;
  private count: number;
  private doc: DocumentReference;
  private revision: number;

  constructor(doc: DocumentReference, revision: number) {
    this.doc = doc;
    this.batch = writeBatch(this.doc.firestore);
    this.count = 0;
    this.revision = revision;
  }

  private async flushBatch() {
    await this.batch.commit();
    this.batch = writeBatch(this.doc.firestore);
    this.count = 0;
  }

  private async bumpCount() {
    this.count++;
    if (this.count === MAX_TRANSACTION_WRITES) {
      return await this.flushBatch();
    }
  }

  public async flush() {
    await this.flushBatch();
    return this;
  }

  public async created(table: string, rec: ChangeRecord) {
    await this.write(table, rec);
    return this;
  }

  public async updated(table: string, rec: ChangeRecord) {
    await this.write(table, rec);
    return this;
  }

  public async deleted(refs: DocumentReference[]) {
    const headCount = Math.min(
      refs.length,
      MAX_TRANSACTION_WRITES - this.count,
    );

    // Fill the rest of the batch and flush
    refs.slice(0, headCount).forEach(ref => this.batch.delete(ref));
    this.count += headCount;

    const restRefs = refs.slice(headCount);

    if (this.count === MAX_TRANSACTION_WRITES) {
      await this.flushBatch();

      // Now do whole blocks at a time, including the final partial block
      for (
        let iBlock = 0;
        iBlock < restRefs.length / MAX_TRANSACTION_WRITES + 1;
        iBlock++
      ) {
        const block = restRefs.slice(
          iBlock * MAX_TRANSACTION_WRITES,
          (iBlock + 1) * MAX_TRANSACTION_WRITES,
        );

        for (const ref of block) {
          this.batch.delete(ref);
        }
        this.count += block.length;

        // The final block might be partial, in which case don't flush yet
        if (this.count === MAX_TRANSACTION_WRITES) {
          this.flushBatch();
        }
      }
    }

    return this;
  }

  /**
   * By the time you call this, you should be sure that
   * removeWatermelonInternals has already been called so that the record
   * doesn't contain those internals.
   */
  private async write(table: string, rec: ChangeRecord) {
    const ref = doc(collection(this.doc, table), encodeURIComponent(rec.id));
    const data: ChangeRecord = {
      ...rec,
      melonFireRevision: this.revision,
    };

    // Ok - this needs to be explained a bit. We "set" instead of "update" (even
    // for update changes) because this row is written in a collection where the
    // record might not exist (because we're not overwriting the main table).
    // For instance, a previous pushChanges might have created the row, but this
    // separate pushChanges is updating it. So we always "set", even during an
    // update. This will continue to work as long as WatermelonDB sends complete
    // rows for each update.
    this.batch.set(ref, data);
    await this.bumpCount();

    return this;
  }
}
