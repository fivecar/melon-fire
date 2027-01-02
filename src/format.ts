import { DirtyRaw } from "@nozbe/watermelondb";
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
  melonSchema?: StoredSchema; // Since v6. Older versions leave it as it is
}

/** The latest schema of the app's database that the backup was pushed with. */
export interface MelonSchema {
  version: number;
  // The oldest version that the app can migrate to `version`, or `version` if it
  // has no migrations. An update empties the database of a device below that.
  migratesFrom: number;
}

/**
 * Whether a device with this schema has to be updated before it pushes. One whose
 * database that update would empty doesn't: whatever it held back would be gone.
 */
export const isOutdated = (
  { version }: MelonSchema,
  backup: MelonSchema | undefined,
): boolean =>
  !!backup && backup.version > version && backup.migratesFrom <= version;

export interface StoredSchema extends MelonSchema {
  // Equals melonLatestRevision if the latest push came from a version that knows
  // about all this, which security rules can ask for
  revision: number;
}

export interface MelonBatchDoc extends MelonFireRoot {
  // We've made a compromise here by storing deleted IDs from a batch all within
  // its main BatchDoc. Firestore's 1MB limit means that it can't hold more than
  // about ten thousand long ids. If you'd like to overcome that limit, you'd
  // instead have to store each delete in its own document under BatchDoc, which
  // published versions wouldn't read. So what doesn't fit waits for the next push.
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

// We store each revision's deletes as its own document, or as several if they'd
// run into Firestore's 1MB limit.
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

/** What's uploaded for a row. The row itself stays as it is. */
export const toStoredRow = (
  row: Readonly<DirtyRaw>,
  revision: number,
): ChangeRecord =>
  removeWatermelonInternals({
    ...(row as ChangeRecordWithWatermelonInternals),
    melonFireRevision: revision,
  });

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
  schema?: MelonSchema; // Missing if only versions before v6 have pushed
}

export function serverStateFrom(
  profile: DocumentSnapshot<DocumentData>,
): ServerState {
  const stored = profile.data() as MelonFireBaseDoc | undefined;

  return {
    nextRevision: (stored?.melonLatestRevision ?? 0) + 1,
    batchTokens: stored?.melonBatchTokens ?? {},
    schema: stored?.melonSchema,
  };
}

// Firestore's rules for the size of a document:
// https://firebase.google.com/docs/firestore/storage-size
const DOCUMENT_BYTES = 32;
const DOCUMENT_NAME_BYTES = 16; // On top of its collections and ids
const NUMBER_BYTES = 8;
const BOOLEAN_OR_NULL_BYTES = 1;

/** Estimated. Fields may be strings, numbers, booleans and null. */
export function documentBytes(path: string, fields: object): number {
  // Every part of the path counts as a string. The slashes make up for the
  // extra byte of each but one.
  let bytes = DOCUMENT_BYTES + DOCUMENT_NAME_BYTES + stringBytes(path);

  Object.keys(fields).forEach(name => {
    bytes += stringBytes(name) + valueBytes((fields as DirtyRaw)[name]);
  });
  return bytes;
}

export const stringBytes = (text: string) => utf8Length(text) + 1;

function valueBytes(value: unknown): number {
  switch (typeof value) {
    case "string":
      return stringBytes(value);
    case "number":
      return NUMBER_BYTES;
    default:
      return BOOLEAN_OR_NULL_BYTES;
  }
}

// Not every React Native engine has a TextEncoder, and there's no need to build
// the encoded text: a library can have 10 MiB of it.
function utf8Length(text: string): number {
  let bytes = text.length;

  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i);
    if (code > 0x7f) {
      // Characters above 0xffff take four bytes. They consist of two surrogates.
      const isSurrogate = code >= 0xd800 && code <= 0xdfff;
      bytes += code > 0x7ff && !isSurrogate ? 2 : 1;
    }
  }
  return bytes;
}
