import {
  DocumentData,
  DocumentSnapshot,
} from "@react-native-firebase/firestore";

export interface MelonFireRoot {
  melonLatestRevision?: number;
  melonLatestDate?: string; // ISO
}

export type MelonBatchTokens = { [revision: string]: string };

export interface MelonFireBaseDoc extends MelonFireRoot {
  // For each revision that was a big batch, its firestore docId is mapped in
  // this object. You can then find the batchDoc at baseDoc/melonBatches/[token]
  melonBatchTokens?: MelonBatchTokens;
}

export interface MelonBatchDoc extends MelonFireRoot {
  // We've made a compromise here by storing deleted IDs from a batch all within
  // its main BatchDoc. Firestore's 1MB limit means that you can hit an issue if
  // you store, say, a few tens of thousands of deletes within one sync. If
  // you'd like to overcome that limit, you'd instead have to store each delete
  // in its own document under BatchDoc, which seems over the top. Some of this
  // is about how much storage and $ you're willing to pay on a regular basis.
  deletes: TableDeletes;
}

// You need to delete these before uploading any records. And because we made
// a mistake and let these through in batched writes in the past, we now also
// need to clean these out of past records when pulling changes.
export interface WatermelonClientInternals {
  _status?: string; // Need to delete this from the raw record
  _changed?: string; // same - need to del.
}

export interface ChangeRecord {
  id: string;
  melonFireChange?: never; // Shipped in v1, so must delete from loaded rows
  melonFireRevision: number;
  _status: never; // Guarantees we don't let internals through
  _changed: never;
}

export type ChangeRecordWithWatermelonInternals = ChangeRecord &
  WatermelonClientInternals;

// We store each revision's deletes as its own document. This makes it much less
// likely to run into Firestore's 1MB limit.
export interface DeleteRecord {
  revision: number;
  deletes: TableDeletes;
}

export interface TableDeletes {
  [tableName: string]: string[]; // ids of records to delete
}

export const BATCH_COLLECTION = "melonBatches";
export const DELETE_COLLECTION = "melonDeletes"; // Contains DeleteRecord docs
export const MIN_REVISION = 1;

export function removeWatermelonInternals(
  obj: ChangeRecordWithWatermelonInternals,
): ChangeRecord {
  delete obj._status;
  delete obj._changed;
  return obj;
}

// Prior to fixing a bug, we had pushed up batch records with Watermelon
// internals. So we now need to strip them out here because some folks still
// have those fields in their cloud records.
export function removeMelonFields(record: ChangeRecord): ChangeRecord {
  delete record.melonFireChange;
  delete record.melonFireRevision;
  return record;
}

export interface ServerState {
  nextRevision: number; // The one the next push writes: exclusive when reading
  batchTokens: MelonBatchTokens;
}

export function serverStateFrom(
  profile: DocumentSnapshot<DocumentData>,
): ServerState {
  const stored = profile.data() as MelonFireBaseDoc | undefined;

  return {
    nextRevision: (stored?.melonLatestRevision ?? 0) + 1,
    batchTokens: stored?.melonBatchTokens ?? {},
  };
}
