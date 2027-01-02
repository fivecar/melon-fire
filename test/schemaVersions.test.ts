/** Devices that share a backup while their apps have different schemas. */
import { loadFirestoreRules } from "@firebase/rules-unit-testing";
import {
  afterAll,
  afterEach,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import { appSchema, Database, Model, tableSchema } from "@nozbe/watermelondb";
import SQLiteAdapter from "@nozbe/watermelondb/adapters/sqlite";
import {
  addColumns,
  createTable,
  schemaMigrations,
} from "@nozbe/watermelondb/Schema/migrations";
import { syncMelonFire as syncMelonFire3 } from "melon-fire-3.0.1";
import { syncMelonFire as syncMelonFire4 } from "melon-fire-4.0.3";
import {
  restoreMissingRows as restoreMissingRows501,
  syncMelonFire as syncMelonFire501,
} from "melon-fire-5.0.1";
import {
  BackupDamagedError,
  getReadState,
  OutdatedSchemaError,
  restoreMissingRows,
  syncMelonFire,
} from "../index";
import {
  aroundEachTransaction,
  beforeEachRead,
  countReads,
  killDatabase,
  newProfile,
  profileFrom,
  Sync,
  syncWith,
  temporaryDatabaseFile,
} from "./helpers";
import { closeClients, openClient, PROJECT_ID } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

afterEach(() => {
  jest.restoreAllMocks();
});
afterAll(closeClients);

const NOTES = "notes";
const TAGS = "tags"; // Since version 2
const DRAFTS = "drafts"; // Only in version 2, but its migrations stay
const title = { name: "title", type: "string" } as const;
const color = { name: "color", type: "string" } as const; // Since version 2
const stars = { name: "stars", type: "number", isOptional: true } as const; // 3

const TABLES: { [version: number]: Array<ReturnType<typeof tableSchema>> } = {
  1: [tableSchema({ name: NOTES, columns: [title] })],
  2: [
    tableSchema({ name: NOTES, columns: [title, color] }),
    tableSchema({ name: TAGS, columns: [title] }),
    tableSchema({ name: DRAFTS, columns: [title] }),
  ],
  3: [
    tableSchema({ name: NOTES, columns: [title, color, stars] }),
    tableSchema({ name: TAGS, columns: [title, stars] }),
  ],
};
const MIGRATIONS = [
  {
    toVersion: 2,
    steps: [
      addColumns({ table: NOTES, columns: [color] }),
      createTable({ name: TAGS, columns: [title] }),
      createTable({ name: DRAFTS, columns: [title] }),
    ],
  },
  {
    toVersion: 3,
    steps: [
      addColumns({ table: NOTES, columns: [stars] }),
      addColumns({ table: TAGS, columns: [stars] }),
      addColumns({ table: DRAFTS, columns: [stars] }),
    ],
  },
];

/** A device whose app can be updated to a later schema version. */
class Device {
  database: Database;

  constructor(
    public version: number,
    private readonly file = temporaryDatabaseFile(),
    private readonly steps: number[] | null = [2, 3], // Its app's migrations
  ) {
    this.database = this.open();
  }

  private open() {
    return new Database({
      adapter: new SQLiteAdapter({
        dbName: this.file,
        schema: appSchema({
          version: this.version,
          tables: TABLES[this.version],
        }),
        migrations: this.steps
          ? schemaMigrations({
              migrations: MIGRATIONS.filter(
                ({ toVersion }) =>
                  toVersion <= this.version && this.steps!.includes(toVersion),
              ),
            })
          : undefined,
      }),
      modelClasses: TABLES[this.version].map(
        ({ name }) =>
          class extends Model {
            static table = name;
          },
      ),
    });
  }

  /** The app's next version starts on the same data. */
  update(version: number) {
    killDatabase(this.database);
    this.version = version;
    this.database = this.open();
  }

  async add(table: string, id: string, columns: object) {
    await this.database.write(() =>
      this.database.get(table).create(row => {
        row._raw.id = id;
        Object.entries(columns).forEach(([name, value]) =>
          row._setRaw(name, value),
        );
      }),
    );
  }

  async edit(table: string, id: string, columns: object) {
    const row = await this.database.get(table).find(id);
    await this.database.write(() =>
      row.update(() =>
        Object.entries(columns).forEach(([name, value]) =>
          row._setRaw(name, value),
        ),
      ),
    );
  }

  async remove(table: string, id: string) {
    const row = await this.database.get(table).find(id);
    await this.database.write(() => row.markAsDeleted());
  }

  /** Removes a row without a trace, as if it had never been pulled. */
  async lose(table: string, id: string) {
    const row = await this.database.get(table).find(id);
    await this.database.write(() => row.destroyPermanently());
  }

  /** A table's rows by id, without WatermelonDB's internals. */
  async rows(table: string) {
    const rows = await this.database.get(table).query().fetch();
    return Object.fromEntries(
      rows.map(row => {
        const { id, _status, _changed, ...columns } = row._raw as any;
        return [id, columns];
      }),
    );
  }

  async unsent(table: string) {
    const rows = await this.database.get(table).query().fetch();
    return rows.filter(row => row.syncStatus !== "synced").map(row => row.id);
  }
}

/** What a new device with the latest schema gets. */
async function restored(profile: any, table: string) {
  const device = new Device(3);
  await syncMelonFire(device.database, profile);
  return device.rows(table);
}

const staged = syncWith({ transactionRows: 0, stagingGroupRows: 2 });
const PATHS: Array<[string, Sync]> = [
  ["in a transaction", syncMelonFire as Sync],
  ["staged", staged as Sync],
];

describe.each(PATHS)("a device with an older schema (%s)", (_, sync) => {
  /** Both have n1 and n2; only the newer one knows their colors, and t1. */
  async function twoDevices() {
    const profile = newProfile();
    const newer = new Device(2);
    const older = new Device(1);
    await newer.add(NOTES, "n1", { title: "one", color: "red" });
    await newer.add(NOTES, "n2", { title: "two", color: "blue" });
    await newer.add(TAGS, "t1", { title: "tag" });
    await sync(newer.database, profile);
    await sync(older.database, profile);
    return { profile, newer, older };
  }

  test("pulls, but doesn't push", async () => {
    const { profile, newer, older } = await twoDevices();
    expect(await older.rows(NOTES)).toEqual({
      n1: { title: "one" },
      n2: { title: "two" },
    });
    await older.edit(NOTES, "n1", { title: "edited" });
    await newer.edit(NOTES, "n2", { title: "two, later" });
    await sync(newer.database, profile);

    await expect(sync(older.database, profile)).rejects.toBeInstanceOf(
      OutdatedSchemaError,
    );
    // Once more with nothing new to pull, and no second try
    expect(
      await countReads(() =>
        expect(sync(older.database, profile)).rejects.toBeInstanceOf(
          OutdatedSchemaError,
        ),
      ),
    ).toBe(2);
    expect(await older.rows(NOTES)).toEqual({
      n1: { title: "edited" },
      n2: { title: "two, later" },
    });
    expect(await older.unsent(NOTES)).toEqual(["n1"]);
    expect((await restored(profile, NOTES)).n1).toEqual({
      title: "one",
      color: "red",
      stars: null,
    });
  });

  test("doesn't push either if the newer one was faster", async () => {
    const profile = newProfile();
    const newer = new Device(1);
    const older = new Device(1);
    await newer.add(NOTES, "n1", { title: "one" });
    await sync(newer.database, profile);
    await sync(older.database, profile);
    newer.update(2);
    await newer.edit(NOTES, "n1", { color: "red" });
    await older.edit(NOTES, "n1", { title: "edited" });
    const ownProfile = profileFrom(openClient(), profile.path);
    aroundEachTransaction(ownProfile, async (n, run) => {
      if (n === 1) {
        await sync(newer.database, profile); // Between the older one's pull and push
      }
      return run();
    });

    await expect(sync(older.database, ownProfile)).rejects.toBeInstanceOf(
      OutdatedSchemaError,
    );
    expect((await restored(profile, NOTES)).n1).toMatchObject({
      title: "one",
      color: "red",
    });
  });

  test("doesn't push either if the schema changes while it pulls", async () => {
    const profile = newProfile();
    const newer = new Device(1);
    const older = new Device(1);
    await newer.add(NOTES, "n1", { title: "one" });
    await sync(newer.database, profile);
    newer.update(2);
    await newer.edit(NOTES, "n1", { color: "red" });
    await older.add(NOTES, "mine", { title: "mine" });
    const otherProfile = profileFrom(openClient(), profile.path);
    // After the profile, which still has the old version
    beforeEachRead(n => n === 2 && syncMelonFire(newer.database, otherProfile));

    await expect(sync(older.database, profile)).rejects.toBeInstanceOf(
      OutdatedSchemaError,
    );
    expect(await older.unsent(NOTES)).toEqual(["mine"]);
  });

  test("only pulls if that's all it's asked to do", async () => {
    const { profile, older } = await twoDevices();
    await older.edit(NOTES, "n1", { title: "edited" });

    const { push } = await syncMelonFire(older.database, profile, {
      shouldPush: () => false,
    });

    expect(push.deferred).toBe(true);
  });

  test("has no error as long as it has nothing to push, but tells", async () => {
    const { profile, newer, older } = await twoDevices();

    await expect(sync(older.database, profile)).resolves.toMatchObject({
      isSchemaOutdated: true,
    });
    await expect(sync(newer.database, profile)).resolves.toMatchObject({
      isSchemaOutdated: false,
    });
  });

  describe("adds a row that the newer one has added, too", () => {
    async function sameRow() {
      const devices = await twoDevices();
      const { profile, newer, older } = devices;
      await older.add(NOTES, "n3", { title: "three" });
      await newer.add(NOTES, "n3", { title: "three", color: "green" });
      await sync(newer.database, profile);
      await expect(sync(older.database, profile)).rejects.toThrow();
      return devices;
    }

    test("and its column isn't emptied after the update", async () => {
      const { profile, newer, older } = await sameRow();

      older.update(2);
      await sync(older.database, profile);
      await sync(newer.database, profile);

      const expected = { title: "three", color: "green" };
      expect((await older.rows(NOTES)).n3).toEqual(expected);
      expect((await newer.rows(NOTES)).n3).toEqual(expected);
      expect((await restored(profile, NOTES)).n3).toMatchObject(expected);
    });

    test("and it doesn't come back if it's deleted there", async () => {
      const { profile, newer, older } = await sameRow();
      await newer.remove(NOTES, "n3");
      await sync(newer.database, profile);
      await sync(older.database, profile);

      older.update(2);
      await sync(older.database, profile);

      expect(Object.keys(await older.rows(NOTES))).toEqual(["n1", "n2"]);
      expect(Object.keys(await restored(profile, NOTES))).toEqual(["n1", "n2"]);
    });
  });

  test("sends what it held back after its update, and no column gets lost", async () => {
    const { profile, newer, older } = await twoDevices();
    await older.edit(NOTES, "n1", { title: "edited" });
    await expect(sync(older.database, profile)).rejects.toThrow();

    older.update(2);
    await sync(older.database, profile);
    await sync(newer.database, profile);

    const expected = {
      n1: { title: "edited", color: "red" },
      n2: { title: "two", color: "blue" },
    };
    expect(await older.rows(NOTES)).toEqual(expected);
    expect(await newer.rows(NOTES)).toEqual(expected);
    expect(await restored(profile, NOTES)).toMatchObject(expected);
  });

  test.each([
    ["before its first sync", false],
    ["after it", true],
  ])(
    "edits a row after its update, %s, without emptying the new column",
    async (_when, syncsFirst) => {
      const { profile, newer, older } = await twoDevices();
      older.update(2);
      if (syncsFirst) {
        await sync(older.database, profile);
      }
      await older.edit(NOTES, "n1", { title: "edited" });
      await sync(older.database, profile);
      await sync(newer.database, profile);

      const expected = { title: "edited", color: "red" };
      expect((await older.rows(NOTES)).n1).toEqual(expected);
      expect((await newer.rows(NOTES)).n1).toEqual(expected);
      expect((await restored(profile, NOTES)).n1).toMatchObject(expected);
    },
  );

  test("gets the rows of a new table after its update", async () => {
    const { profile, newer, older } = await twoDevices();
    await newer.add(TAGS, "t2", { title: "deleted again" });
    await sync(newer.database, profile);
    await newer.remove(TAGS, "t2");
    await sync(newer.database, profile);
    await sync(older.database, profile);

    older.update(2);
    await sync(older.database, profile);

    expect(await older.rows(TAGS)).toEqual({ t1: { title: "tag" } });
  });
});

describe("after an update that changes the schema", () => {
  /** A newer device has pushed n1 with a color; the other one is updated. */
  async function updatedDevice() {
    const profile = newProfile();
    const newer = new Device(2);
    const device = new Device(1);
    await newer.add(NOTES, "n1", { title: "one", color: "red" });
    await newer.add(NOTES, "n2", { title: "two", color: "blue" });
    await newer.add(TAGS, "t1", { title: "tag" });
    await syncMelonFire(newer.database, profile);
    await syncMelonFire(device.database, profile);
    device.update(2);
    return { profile, newer, device };
  }

  test("a value set on this device before the sync wins, also an empty one", async () => {
    const { profile, newer, device } = await updatedDevice();
    await device.edit(NOTES, "n1", { color: "green" });
    await device.edit(NOTES, "n2", { color: "any" });
    await device.edit(NOTES, "n2", { color: "" });

    await syncMelonFire(device.database, profile);
    await syncMelonFire(newer.database, profile);

    const expected = {
      n1: { title: "one", color: "green" },
      n2: { title: "two", color: "" },
    };
    expect(await device.rows(NOTES)).toEqual(expected);
    expect(await newer.rows(NOTES)).toEqual(expected);
  });

  test("a row of a new table that was added here, too, is merged", async () => {
    const { profile, newer, device } = await updatedDevice();
    await device.add(TAGS, "t1", { title: "default" });

    await syncMelonFire(device.database, profile);
    await syncMelonFire(newer.database, profile);

    expect(await device.rows(TAGS)).toEqual({ t1: { title: "tag" } });
    expect(await newer.rows(TAGS)).toEqual({ t1: { title: "tag" } });
  });

  test("a deletion before the first sync stays one", async () => {
    const { profile, device } = await updatedDevice();
    await device.remove(NOTES, "n1");
    await device.add(TAGS, "t1", { title: "default" });
    await device.remove(TAGS, "t1");

    await syncMelonFire(device.database, profile);

    expect(Object.keys(await device.rows(NOTES))).toEqual(["n2"]);
    expect(Object.keys(await restored(profile, NOTES))).toEqual(["n2"]);
    expect(await device.rows(TAGS)).toEqual({});
  });

  test("rows whose push was never confirmed get their new columns, too", async () => {
    const profile = newProfile();
    const newer = new Device(2);
    const device = new Device(1);
    await syncMelonFire(device.database, profile);
    await device.add(NOTES, "n1", { title: "one" });
    const ownProfile = profileFrom(openClient(), profile.path);
    aroundEachTransaction(ownProfile, async (_n, run) => {
      await run();
      throw Error("The answer was lost");
    });
    await expect(syncMelonFire(device.database, ownProfile)).rejects.toThrow();
    expect(await device.unsent(NOTES)).toEqual(["n1"]);

    await syncMelonFire(newer.database, profile);
    await newer.edit(NOTES, "n1", { color: "red" });
    await syncMelonFire(newer.database, profile);
    await expect(
      syncMelonFire(device.database, profile),
    ).rejects.toBeInstanceOf(OutdatedSchemaError);
    device.update(2);
    await syncMelonFire(device.database, profile);

    expect((await device.rows(NOTES)).n1.color).toBe("red");
    expect((await restored(profile, NOTES)).n1.color).toBe("red");
  });

  // WatermelonDB empties the database then, unsent rows included
  test.each<[string, number[] | null]>([
    ["no migrations", null],
    ["dropped the migration that it needs", [3]],
  ])("a device isn't held back if the app has %s", async (_, steps) => {
    const profile = newProfile();
    const newer = new Device(3, undefined, steps);
    const device = new Device(1); // Its app doesn't know that yet
    await newer.add(NOTES, "n1", { title: "one", color: "red" });
    await syncMelonFire(newer.database, profile);
    await syncMelonFire(device.database, profile);
    await device.add(NOTES, "n2", { title: "two" });

    await syncMelonFire(device.database, profile);

    expect(Object.keys(await restored(profile, NOTES))).toEqual(["n1", "n2"]);
    // And devices that can be migrated still are
    expect((await profile.get()).data().melonSchema).toMatchObject({
      version: 3,
      revision: 2,
    });
  });

  // Up to v5, only the schema version of the very first pull was saved
  test("a new column of a table that isn't much older is caught up with, too", async () => {
    const profile = newProfile();
    const newer = new Device(2);
    const device = new Device(1);
    await syncMelonFire501(device.database, profile);
    await device.add(NOTES, "n1", { title: "one" });
    await syncMelonFire501(device.database, profile);
    await syncMelonFire(newer.database, profile);
    await newer.add(TAGS, "t1", { title: "tag" });
    await newer.add(TAGS, "t2", { title: "another" });
    await syncMelonFire(newer.database, profile);
    device.update(2);
    await restoreMissingRows501(device.database, profile, {
      shouldAdd: () => true,
    });
    newer.update(3);
    await newer.edit(TAGS, "t1", { stars: 4 });
    await syncMelonFire(newer.database, profile);
    await syncMelonFire501(device.database, profile);
    expect(Object.keys(await device.rows(TAGS))).toEqual(["t1", "t2"]);

    device.update(3);
    await syncMelonFire(device.database, profile);
    await device.edit(TAGS, "t1", { title: "edited" });
    await syncMelonFire(device.database, profile);

    expect((await device.rows(TAGS)).t1).toEqual({ title: "edited", stars: 4 });
    expect((await restored(profile, TAGS)).t1).toMatchObject({ stars: 4 });
  });

  // Going on would leave its values empty here, and the next edit would push that
  test("nothing goes on if an old batch is missing", async () => {
    const profile = newProfile();
    const newer = new Device(2);
    const device = new Device(1);
    await newer.add(NOTES, "n1", { title: "one", color: "red" });
    await staged(newer.database, profile);
    await syncMelonFire(newer.database, profile); // Pulls what it has pushed
    await syncMelonFire(device.database, profile);
    const { melonBatchTokens } = (await profile.get()).data();
    await profile.collection("melonBatches").doc(melonBatchTokens[1]).delete();

    device.update(2);
    await device.edit(NOTES, "n1", { title: "edited" });

    await expect(
      syncMelonFire(device.database, profile),
    ).rejects.toBeInstanceOf(BackupDamagedError);
    await syncMelonFire(newer.database, profile);
    expect((await newer.rows(NOTES)).n1.color).toBe("red");
  });

  test("a table may be gone, while its migrations are still there", async () => {
    const { profile, device } = await updatedDevice();

    device.update(3);
    await syncMelonFire(device.database, profile);

    expect((await device.rows(NOTES)).n1.color).toBe("red");
    expect(Object.keys(await device.rows(TAGS))).toEqual(["t1"]);
  });

  // Up to v5, the schema version of the last pull isn't known
  test("what's already here stays, even if the backup lost it", async () => {
    const profile = newProfile();
    const device = new Device(1);
    await device.add(NOTES, "n1", { title: "one" });
    await syncMelonFire501(device.database, profile);
    device.update(2);
    await device.edit(NOTES, "n1", { color: "green" });
    await device.add(TAGS, "t1", { title: "here" });
    await syncMelonFire501(device.database, profile);
    await syncMelonFire501(device.database, profile);
    await profile.collection(NOTES).doc("n1").update({ color: "older" });
    await profile.collection(TAGS).doc("t1").update({ title: "older" });

    await syncMelonFire(device.database, profile);

    expect((await device.rows(NOTES)).n1.color).toBe("green");
    expect(await device.rows(TAGS)).toEqual({ t1: { title: "here" } });
  });

  test("a row that's only in the backup isn't added without its other columns", async () => {
    const { profile, device } = await updatedDevice();
    await device.lose(NOTES, "n1");

    await syncMelonFire(device.database, profile);

    expect(Object.keys(await device.rows(NOTES))).toEqual(["n2"]);
  });

  test("it's tried again if the connection was lost", async () => {
    const { profile, device } = await updatedDevice();
    const client = openClient();
    const ownProfile = profileFrom(client, profile.path);
    beforeEachRead(n => n === 3 && client.disableNetwork());
    await expect(syncMelonFire(device.database, ownProfile)).rejects.toThrow();
    jest.restoreAllMocks();
    await client.enableNetwork();

    await syncMelonFire(device.database, ownProfile);

    expect((await device.rows(NOTES)).n1.color).toBe("red");
    expect(await device.rows(TAGS)).toEqual({ t1: { title: "tag" } });
  });

  test("restoreMissingRows catches up too, whatever shouldAdd says", async () => {
    const { profile, device } = await updatedDevice();

    const { missingRows } = await restoreMissingRows(device.database, profile, {
      shouldAdd: () => false,
    });

    expect(missingRows).toBe(0);
    expect((await device.rows(NOTES)).n1.color).toBe("red");
    expect(await device.rows(TAGS)).toEqual({ t1: { title: "tag" } });
  });

  test("several versions can be skipped", async () => {
    const { profile, newer, device } = await updatedDevice();
    newer.update(3);
    await newer.edit(NOTES, "n2", { stars: 5 });
    await syncMelonFire(newer.database, profile);

    device.update(3);
    await syncMelonFire(device.database, profile);

    expect(await device.rows(NOTES)).toEqual({
      n1: { title: "one", color: "red", stars: null },
      n2: { title: "two", color: "blue", stars: 5 },
    });
  });

  test("old migrations may be gone", async () => {
    const profile = newProfile();
    const file = temporaryDatabaseFile();
    const before = new Device(1, file);
    await before.add(NOTES, "n1", { title: "one" });
    await syncMelonFire501(before.database, profile);
    before.update(2);
    await syncMelonFire501(before.database, profile);
    killDatabase(before.database);

    const device = new Device(3, file, [3]);

    await expect(
      syncMelonFire(device.database, profile),
    ).resolves.toBeDefined();
  });

  test("nothing is read again if no device has pushed with the new schema", async () => {
    const profile = newProfile();
    const device = new Device(1);
    await device.add(NOTES, "n1", { title: "one" });
    await syncMelonFire(device.database, profile);
    await syncMelonFire(device.database, profile);
    const idle = await countReads(() =>
      syncMelonFire(device.database, profile),
    );
    device.update(2);

    expect(
      await countReads(() => syncMelonFire(device.database, profile)),
    ).toBe(idle);
    expect(await getReadState(device.database)).toBe("complete");
  });
});

describe("with versions that don't know about schemas", () => {
  const PUBLISHED: Array<[string, Sync]> = [
    ["3.0.1", syncMelonFire3 as Sync],
    ["4.0.3", syncMelonFire4 as Sync],
    ["5.0.1", syncMelonFire501 as unknown as Sync],
  ];
  const PUBLISHED_STAGED_ROWS = 2001; // From so many on, all of them stage

  test.each(PUBLISHED)("%s leaves what's stored about them", async (_, old) => {
    const profile = newProfile();
    const newer = new Device(2);
    await newer.add(NOTES, "n1", { title: "one", color: "red" });
    await syncMelonFire(newer.database, profile);
    const { melonSchema } = (await profile.get()).data();
    expect(melonSchema).toEqual({
      version: 2,
      migratesFrom: 1,
      revision: 1,
    });

    const older = new Device(1);
    await old(older.database, profile);
    expect(await older.rows(NOTES)).toEqual({ n1: { title: "one" } });
    await older.add(NOTES, "n2", { title: "two" });
    await old(older.database, profile);
    await older.database.write(() =>
      older.database.batch(
        Array.from({ length: PUBLISHED_STAGED_ROWS }, (_row, i) =>
          older.database.get(NOTES).prepareCreate(row => {
            row._raw.id = `bulk ${i}`;
            row._setRaw("title", "bulk");
          }),
        ),
      ),
    );
    await old(older.database, profile);

    const stored = (await profile.get()).data();
    expect(stored.melonLatestRevision).toBe(3);
    expect(Object.keys(stored.melonBatchTokens)).toEqual(["3"]);
    expect(stored.melonSchema).toEqual(melonSchema);
  });

  test("a device catches up with what one of them has pushed", async () => {
    const profile = newProfile();
    const newer = new Device(2);
    const older = new Device(1);
    await newer.add(NOTES, "n1", { title: "one", color: "red" });
    await newer.add(TAGS, "t1", { title: "tag" });
    await syncMelonFire501(newer.database, profile);
    await syncMelonFire501(older.database, profile);

    older.update(2);
    await syncMelonFire(older.database, profile);

    expect((await older.rows(NOTES)).n1.color).toBe("red");
    expect(await older.rows(TAGS)).toEqual({ t1: { title: "tag" } });
  });

  describe("and the README's rule", () => {
    const FIRST_PROTECTED_VERSION = 2;
    const loadRules = (updateRule: string) =>
      loadFirestoreRules({
        projectId: PROJECT_ID,
        rules: `
          rules_version = '2';
          service cloud.firestore {
            match /databases/{database}/documents {
              function knowsSchema() {
                let before = resource.data.get("melonSchema", {});
                let after = request.resource.data;
                return before.get("version", 0) < ${FIRST_PROTECTED_VERSION}
                  || after.get("melonLatestRevision", 0)
                    == resource.data.get("melonLatestRevision", 0)
                  || after.melonSchema.revision == after.melonLatestRevision;
              }
              match /backups/{profile} {
                allow read, create, delete: if true;
                allow update: if ${updateRule};
                match /{collection}/{below=**} {
                  allow read, write: if true;
                }
              }
            }
          }`,
      });

    afterEach(() => loadRules("true"));

    test.each(PUBLISHED)(
      "%s can't push any more once the schema has changed",
      async (_, old) => {
        await loadRules("knowsSchema()");
        const profile = newProfile();
        const newer = new Device(1);
        const older = new Device(1);
        await newer.add(NOTES, "n1", { title: "one" });
        await syncMelonFire(newer.database, profile);
        await old(older.database, profile);
        await older.edit(NOTES, "n1", { title: "same schema" });
        await old(older.database, profile);

        await syncMelonFire(newer.database, profile);
        newer.update(2);
        await newer.edit(NOTES, "n1", { color: "red" });
        await newer.add(NOTES, "both", { title: "both", color: "blue" });
        await syncMelonFire(newer.database, profile);
        await profile.update({ unrelated: true });

        await older.edit(NOTES, "n1", { title: "too old" });
        await older.add(NOTES, "both", { title: "both" });
        await expect(old(older.database, profile)).rejects.toMatchObject({
          code: expect.stringContaining("permission-denied"),
        });
        expect((await restored(profile, NOTES)).n1).toMatchObject({
          title: "same schema",
          color: "red",
        });

        // Nothing is lost: it goes with the first push after the update
        older.update(2);
        await syncMelonFire(older.database, profile);
        expect(await restored(profile, NOTES)).toMatchObject({
          n1: { title: "too old", color: "red" },
          both: { title: "both", color: "blue" },
        });
      },
    );
  });
});
