/**
 * For tests that run whole backups: a real WatermelonDB on SQLite, synced
 * through melon-fire to the Firestore emulator.
 */
import { afterAll, jest } from "@jest/globals";
import { appSchema, Database, Model, tableSchema } from "@nozbe/watermelondb";
import SQLiteAdapter from "@nozbe/watermelondb/adapters/sqlite";
import DatabaseBridge from "@nozbe/watermelondb/adapters/sqlite/sqlite-node/DatabaseBridge";
import logger from "@nozbe/watermelondb/utils/common/logger";
import { getLastPulledAt } from "@nozbe/watermelondb/sync/impl";
import * as firestore from "@react-native-firebase/firestore";
import * as fs from "fs";
import * as melonFire3 from "melon-fire-3.0.1";
import * as melonFire4 from "melon-fire-4.0.3";
import * as os from "os";
import * as path from "path";
import * as currentSource from "../index";
import type { PushLimits } from "../src/push";

// It logs every database that's set up. Warnings and errors still show.
logger.log = () => undefined;

export type Sync = (database: Database, baseDoc: any) => Promise<unknown>;

/** syncMelonFire() with some of the limits lowered. */
export const syncWith =
  (limits: Partial<PushLimits>) =>
  (database: Database, baseDoc: any, options: currentSource.SyncOptions = {}) =>
    currentSource.exportsForTesting.syncWithLimits(
      database,
      baseDoc,
      options,
      limits,
    );

/** What's in this repo, and the published versions it shares backups with. */
export const SYNC_VERSIONS: Array<[name: string, sync: Sync]> = [
  ["current source", currentSource.syncMelonFire],
  ["melon-fire 3.0.1", melonFire3.syncMelonFire as Sync],
  ["melon-fire 4.0.3", melonFire4.syncMelonFire as Sync],
];

const LISTS = "lists";
const ENTRIES = "entries";

class List extends Model {
  static table = LISTS;
}

class Entry extends Model {
  static table = ENTRIES;
}

const schema = appSchema({
  version: 1,
  tables: [
    tableSchema({
      name: LISTS,
      columns: [{ name: "title", type: "string" }],
    }),
    tableSchema({
      name: ENTRIES,
      columns: [
        { name: "list_id", type: "string", isIndexed: true },
        { name: "title", type: "string" },
        { name: "position", type: "number" },
        { name: "note", type: "string", isOptional: true },
      ],
    }),
  ],
});

/**
 * Opens a fresh database in memory, or the one kept in `file` (see
 * temporaryDatabaseFile), which is created if need be.
 *
 * Jest's React Native preset would pick WatermelonDB's native dispatcher
 * (index.native.js). The moduleNameMapper in package.json picks the one for
 * node, which uses better-sqlite3.
 */
export function openDatabase(file?: string): Database {
  return new Database({
    adapter: new SQLiteAdapter({ dbName: file, schema }),
    modelClasses: [List, Entry],
  });
}

const temporaryDirectories: string[] = [];

afterAll(() => {
  temporaryDirectories.forEach(directory =>
    fs.rmSync(directory, { recursive: true, force: true }),
  );
});

/** A path for a database that a test closes and opens again. */
export function temporaryDatabaseFile(): string {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "melon-fire-test-"));
  temporaryDirectories.push(directory);
  return path.join(directory, "watermelon.db");
}

/**
 * Cuts a database off from its storage, as when the app is killed: whatever
 * still runs on it fails from here on. What was written stays in its file.
 */
export function killDatabase(database: Database) {
  const { _tag: tag } = database.adapter.underlyingAdapter as SQLiteAdapter;
  DatabaseBridge.connections[tag].driver.database.instance.close();
}

// Ids are often URLs, which aren't valid Firestore document ids: they need
// encoding because of the "/". The rest is there to catch encoding mistakes.
export const listId = (name: string | number) =>
  `https://example.com/list ${name}/ä`;
export const entryId = (name: string | number) =>
  `https://example.com/feed ${name}/ä`;

/** entryId() of 0 up to `count`, or of "<prefix>0" etc. */
export const entryIds = (count: number, prefix = "") =>
  Array.from({ length: count }, (_, i) => entryId(`${prefix}${i}`));

export async function createList(database: Database, id: string) {
  await database.write(() =>
    database.get<List>(LISTS).create(list => {
      list._raw.id = id;
      list._setRaw("title", `List ${id}`);
    }),
  );
}

export async function createEntries(
  database: Database,
  ids: string[],
  list = listId(0),
  note: string | null = null,
) {
  await database.write(() =>
    database.batch(
      ids.map((id, i) =>
        database.get<Entry>(ENTRIES).prepareCreate(entry => {
          entry._raw.id = id;
          entry._setRaw("list_id", list);
          entry._setRaw("title", `Entry ${id}`);
          entry._setRaw("position", i / 7);
          entry._setRaw("note", note);
        }),
      ),
    ),
  );
}

export async function setPosition(
  database: Database,
  id: string,
  position: number,
) {
  const entry = await database.get<Entry>(ENTRIES).find(id);
  await database.write(() =>
    entry.update(() => entry._setRaw("position", position)),
  );
}

export async function moveEntries(
  database: Database,
  ids: string[],
  list: string,
) {
  const entries = await Promise.all(
    ids.map(id => database.get<Entry>(ENTRIES).find(id)),
  );
  await database.write(() =>
    database.batch(
      entries.map(entry =>
        entry.prepareUpdate(() => entry._setRaw("list_id", list)),
      ),
    ),
  );
}

/** Marks them as deleted: the next backup sends that. */
export const deleteEntries = (database: Database, ids: string[]) =>
  deleteRows(database, ENTRIES, ids);

export const deleteLists = (database: Database, ids: string[]) =>
  deleteRows(database, LISTS, ids);

async function deleteRows(database: Database, table: string, ids: string[]) {
  const doomed = await Promise.all(ids.map(id => database.get(table).find(id)));
  await database.write(() =>
    database.batch(doomed.map(entry => entry.prepareMarkAsDeleted())),
  );
}

/** Removes rows without a trace, as if they had never been pulled. */
export async function loseEntries(database: Database, ids: string[]) {
  const lost = await Promise.all(
    ids.map(id => database.get<Entry>(ENTRIES).find(id)),
  );
  await database.write(() =>
    database.batch(lost.map(entry => entry.prepareDestroyPermanently())),
  );
}

const fetchRows = (database: Database, table: string) =>
  database.get(table).query().fetch();

/** Every table's rows without WatermelonDB's internals, sorted by id. */
export async function contents(database: Database) {
  const contentsOf = async (table: string) =>
    (await fetchRows(database, table))
      .map(row => {
        const { _status, _changed, ...columns } = row._raw as any;
        return columns;
      })
      .sort((a, b) => (a.id < b.id ? -1 : 1));

  return { lists: await contentsOf(LISTS), entries: await contentsOf(ENTRIES) };
}

/** Ids of rows and deletions, in any table, that the next backup should send. */
export async function unsyncedIds(database: Database): Promise<string[]> {
  const unsyncedIn = async (table: string) => [
    ...(await fetchRows(database, table))
      .filter(row => row.syncStatus !== "synced")
      .map(row => row.id),
    ...(await database.adapter.getDeletedRecords(table)),
  ];

  return [...(await unsyncedIn(LISTS)), ...(await unsyncedIn(ENTRIES))].sort();
}

export const entryIdsIn = async (database: Database) =>
  (await contents(database)).entries.map(entry => entry.id);

/** The revision it pulls from next, or null if it never pulled. */
export const positionOf = getLastPulledAt;

let profileCount = 0;

/**
 * A backup nobody has written to. Tests get their own rather than clear the
 * emulator, which remembers cleared documents: transactions on them fail.
 */
export function newProfile(): any {
  return profileFrom(
    firestore.getFirestore(),
    `backups/backup-${Date.now()}-${++profileCount}`,
  );
}

/** The same backup as seen by another client (see openClient). */
export const profileFrom = (client: any, profilePath: string): any =>
  client.doc(profilePath);

/** What a new install gets from the backup. */
export async function restore(sync: Sync, profile: any) {
  const database = openDatabase();
  await sync(database, profile);
  return contents(database);
}

/** An entry as contents() returns it. */
export const entryRow = (id: string, columns: object = {}) => ({
  id,
  list_id: listId(0),
  title: `Entry ${id}`,
  position: 0,
  note: null,
  ...columns,
});

interface Revision {
  entries?: Array<{ id: string }>;
  lists?: Array<{ id: string }>;
  deletes?: { [table: string]: string[] }; // Ids, not encoded
  staged?: boolean;
}

/**
 * Writes a revision's documents the way every published version does. Returns
 * the document that its rows are under.
 */
export async function writeRevision(
  profile: any,
  revision: number,
  { entries = [], lists = [], deletes = {}, staged = false }: Revision,
) {
  const write = profile.firestore.batch();
  const state = {
    melonLatestRevision: revision,
    melonLatestDate: new Date().toISOString(),
  };
  const encodedDeletes = Object.fromEntries(
    Object.entries(deletes).map(([table, ids]) => [
      table,
      ids.map(encodeURIComponent),
    ]),
  );
  const root = staged ? profile.collection("melonBatches").doc() : profile;

  Object.entries({ entries, lists }).forEach(([table, rows]) =>
    rows.forEach(row =>
      write.set(root.collection(table).doc(encodeURIComponent(row.id)), {
        ...row,
        melonFireRevision: revision,
      }),
    ),
  );
  if (staged) {
    write.set(root, { ...state, deletes: encodedDeletes });
    write.set(
      profile,
      { ...state, melonBatchTokens: { [revision]: root.id } },
      { merge: true },
    );
  } else {
    if (Object.keys(deletes).length) {
      write.set(profile.collection("melonDeletes").doc(), {
        revision,
        deletes: encodedDeletes,
      });
    }
    write.set(profile, state, { merge: true });
  }
  await write.commit();
  return root;
}

const WRITTEN_AT_ONCE = 100;

/** Adds rows to a revision that has more than fit into one commit. */
export async function writeRows(
  root: any,
  revision: number,
  tables: { [table: string]: Array<{ id: string }> },
) {
  for (const [table, rows] of Object.entries(tables)) {
    for (let i = 0; i < rows.length; i += WRITTEN_AT_ONCE) {
      const write = root.firestore.batch();
      rows.slice(i, i + WRITTEN_AT_ONCE).forEach(row =>
        write.set(root.collection(table).doc(encodeURIComponent(row.id)), {
          ...row,
          melonFireRevision: revision,
        }),
      );
      await write.commit();
    }
  }
}

/** Every document of a backup by path, except those in unpublished batches. */
export async function serverDocuments(profile: any) {
  const roots = [
    profile,
    ...(await profile.collection("melonBatches").get()).docs.map(
      (batch: any) => batch.ref,
    ),
  ];
  const documents: { [path: string]: any } = {
    [profile.path]: (await profile.get()).data(),
  };

  for (const root of roots) {
    for (const name of [LISTS, ENTRIES, "melonDeletes", "melonBatches"]) {
      const { docs } = await root.collection(name).get();
      docs.forEach((snap: any) => (documents[snap.ref.path] = snap.data()));
    }
  }
  return documents;
}

const READS = [
  "getDoc",
  "getDocs",
  "getDocFromServer",
  "getDocsFromServer",
] as const;

// How a pull reads the profile: in a transaction that's given up after the read
const isRead = (options?: { maxAttempts?: number }) =>
  options?.maxAttempts === 1;

/**
 * Calls `hook` before every read outside of a push's transactions, with 1 for
 * the first one. If it returns a function, that's called when the read is over.
 * Ends with jest.restoreAllMocks().
 */
export function beforeEachRead(hook: (n: number) => unknown) {
  let reads = 0;

  async function hooked(read: () => Promise<any>) {
    const afterRead = await hook(++reads);
    try {
      return await read();
    } finally {
      if (typeof afterRead === "function") {
        await afterRead();
      }
    }
  }

  READS.forEach(name => {
    const read = firestore[name] as (target: any) => Promise<any>;
    jest
      .spyOn(firestore as any, name)
      .mockImplementation(target => hooked(() => read(target)));
  });

  const { runTransaction } = firestore;
  jest
    .spyOn(firestore, "runTransaction")
    .mockImplementation((client, update, options): Promise<any> => {
      const run = () => runTransaction(client, update, options);
      return isRead(options) ? hooked(run) : run();
    });
}

/** How many reads `work` makes. */
export async function countReads(work: () => Promise<unknown>) {
  let reads = 0;
  beforeEachRead(n => (reads = n));
  await work();
  jest.restoreAllMocks();
  return reads;
}

/**
 * Calls `hook` in place of every transaction of a client that writes, with 1 for
 * the first one and a function that runs it. Ends with jest.restoreAllMocks().
 * Returns a mock that was called with what each of them got.
 */
export function aroundEachTransaction(
  { firestore: client }: any,
  hook: (n: number, run: () => Promise<unknown>) => unknown,
) {
  const runTransaction = client.runTransaction;
  const written = jest.fn(async (update: any, options?: any) =>
    hook(written.mock.calls.length, () => runTransaction(update, options)),
  );

  jest
    .spyOn(client, "runTransaction")
    .mockImplementation((update: any, options: any) =>
      isRead(options)
        ? runTransaction(update, options)
        : written(update, options),
    );
  return written;
}
