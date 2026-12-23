import { DirtyRaw } from "@nozbe/watermelondb";
import {
  SyncDatabaseChangeSet,
  SyncPullArgs,
  SyncPullResult,
} from "@nozbe/watermelondb/sync";
import {
  collection,
  doc,
  DocumentReference,
  getDoc,
  getDocs,
  orderBy,
  query,
  where,
} from "@react-native-firebase/firestore";
import {
  BATCH_COLLECTION,
  ChangeRecordWithWatermelonInternals,
  DELETE_COLLECTION,
  DeleteRecord,
  MelonBatchDoc,
  MIN_REVISION,
  removeMelonFields,
  removeWatermelonInternals,
  revisionFromBaseSnap,
} from "./format";

// We use this when loading changes so that sequential records on the same id
// (e.g. an early create followed by a late update) are merged into one record.
// Note we only ever have updates (and no creates) because we use
// sendCreatedAsUpdated: true in the sync config.
interface ChangeLoadMap {
  [tableName: string]: {
    updated: { [id: string]: DirtyRaw };
    deleted: { [id: string]: true };
  };
}

/*
Pull is more complicated that it sounds because of batching limits in Firestore.
Tables of records (rows in the DB == docs in our backup) are kept as collections
under baseDoc when possible (i.e. when firestore batches allow atomic commits),
but larger changes are atomically added as subDocs in the baseDoc/melonBatches
collection.

This means, whenever pulling a set of revisions, we need to apply each revision
in order, pulling them from baseDoc or melonBatches as appropriate.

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
  params: SyncPullArgs,
): Promise<SyncPullResult> {
  const { lastPulledAt, schemaVersion, migration } = params;
  const startRevision = lastPulledAt === null ? MIN_REVISION : lastPulledAt;
  const baseSnap = await getDoc(baseDoc);
  const [endRevision, batchTokens] = revisionFromBaseSnap(baseSnap);
  // All ids added to changeMap are url-decoded
  const changeMap: ChangeLoadMap = {};

  tables.forEach(table => {
    changeMap[table] = {
      updated: {},
      deleted: {},
    };
  });

  let start = startRevision;
  let end = start;

  // It's much faster to pull forward changes over multiple revisions when
  // they're contiguous in baseDoc -- so we go through revisions here in baseDoc
  // clumps until they're interrupted by a melonBatch. Note that you can't just
  // pull _all_ baseDoc revs first and then sprinkle in the melonBatches,
  // because you can't ignore their ordering (e.g. a melonBatch might create a
  // row that a later baseDoc revision relies on).
  while (start < endRevision) {
    while (!batchTokens?.hasOwnProperty(end.toString()) && end < endRevision) {
      end++;
    }
    if (end === start) {
      const token = batchTokens[end.toString()];
      const root = doc(collection(baseDoc, BATCH_COLLECTION), token);

      end++; // End is exclusive, so you need to bump it before merging below
      const [rootSnap] = await Promise.all([
        getDoc(root),
        mergeCreatesAndUpdates(root, start, end, tables, changeMap),
      ]);

      // Now add deletions from this batch
      const rootDoc = rootSnap.data() as MelonBatchDoc;
      Object.keys(rootDoc.deletes).forEach(table => {
        rootDoc.deletes[table].forEach(
          id => (changeMap[table].deleted[decodeURIComponent(id)] = true),
        );
      });
    } else {
      await mergeCreatesAndUpdates(baseDoc, start, end, tables, changeMap);

      // Now add deletions from all relevant revisions.
      const snaps = await getDocs(
        query(
          collection(baseDoc, DELETE_COLLECTION),
          where("revision", ">=", start),
          where("revision", "<", end),
        ),
      );
      const records = snaps.docs.map(doc => doc.data() as DeleteRecord);

      for (const record of records) {
        Object.keys(record.deletes).forEach(table => {
          record.deletes[table].forEach(
            id => (changeMap[table].deleted[decodeURIComponent(id)] = true),
          );
        });
      }
    }
    start = end;
  }

  const changes: SyncDatabaseChangeSet = {};

  tables.forEach(table => {
    changes[table] = {
      created: [],
      updated: Object.values(changeMap[table].updated).filter(
        row => !(row.id in changeMap[table].deleted),
      ),
      deleted: Object.keys(changeMap[table].deleted),
    };
  });

  return {
    changes,
    timestamp: endRevision,
  };
}

// Adds to changeMap allchanges from a root doc (whether that's baseDoc or a
// batchDoc). All returned ids are already url-decoded.
async function mergeCreatesAndUpdates(
  root: DocumentReference,
  startRevision: number,
  endRevision: number, // exclusive!
  tables: string[],
  changeMap: ChangeLoadMap,
) {
  await Promise.all(
    tables.map(async table => {
      const refs = await getDocs(
        query(
          collection(root, table),
          where("melonFireRevision", ">=", startRevision),
          where("melonFireRevision", "<", endRevision),
          orderBy("melonFireRevision"),
        ),
      );

      refs.docs.forEach(snap => {
        // We shouldn't have uploaded those internals... but now we have to
        // accept that our type, coming out of the cloud, will always have the
        // possibility of having internals.
        const storedData = snap.data() as ChangeRecordWithWatermelonInternals;
        const rec = removeMelonFields(removeWatermelonInternals(storedData));

        changeMap[table].updated[decodeURIComponent(rec.id)] = rec;
      });
    }),
  );
}
