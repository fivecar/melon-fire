/** Reading a backup and applying it, by syncMelonFire(). */
import {
  afterAll,
  afterEach,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import { Database } from "@nozbe/watermelondb";
import { syncMelonFire as syncMelonFire4 } from "melon-fire-4.0.3";
import {
  BackupDamagedError,
  getReadState,
  restoreMissingRows,
  ServerBehindError,
  syncMelonFire,
} from "../index";
import {
  aroundEachTransaction,
  beforeEachRead,
  contents,
  countReads,
  createEntries,
  deleteEntries,
  entryId,
  entryIds,
  entryIdsIn,
  entryRow,
  listId,
  newProfile,
  openDatabase,
  positionOf,
  profileFrom,
  restore,
  serverDocuments,
  setPosition,
  unsyncedIds,
  writeRevision,
} from "./helpers";
import { closeClients, openClient } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

afterEach(() => {
  jest.restoreAllMocks();
});
afterAll(closeClients);

const UNAVAILABLE = { code: "firestore/unavailable" };
const [KEPT, DOOMED, OTHER] = entryIds(3);

// From this many changes on, melon-fire 4 stages a push.
const STAGED_ROWS = 500;

// What a re-added row has instead of listId(0), to tell it from the first one
const NEW_LIST = listId("new");

const restoredEntries = async (profile: any) =>
  (await restore(syncMelonFire, profile)).entries;

const rowOf = async (database: Database, id: string) =>
  (await contents(database)).entries.find(entry => entry.id === id);

const stagedRevisions = async (profile: any) =>
  Object.keys((await profile.get()).data().melonBatchTokens ?? {});

describe("a restore that loses the connection", () => {
  const lists = [{ id: listId(0), title: "List" }];
  const complete = { lists, entries: [entryRow(KEPT), entryRow(OTHER)] };
  // The profile; rows of both tables and deletions of revision 1; the batch
  // document and its rows of both tables; as for 1 for 3; the profile again
  const READS = 1 + 3 + 3 + 3 + 1;

  /** Has every kind of document that a restore reads. */
  async function newBackup() {
    const profile = newProfile();
    await writeRevision(profile, 1, {
      lists,
      entries: [entryRow(KEPT), entryRow(DOOMED), entryRow(entryId("gone"))],
    });
    await writeRevision(profile, 2, {
      entries: [entryRow(OTHER)],
      deletes: { entries: [DOOMED] },
      staged: true,
    });
    await writeRevision(profile, 3, {
      deletes: { entries: [entryId("gone")] },
    });
    expect(await countReads(() => restore(syncMelonFire, profile))).toBe(READS);
    return profile;
  }

  test("saves nothing, whatever it was reading, and works later", async () => {
    const profile = await newBackup();

    for (let failing = 1; failing <= READS; failing++) {
      const client = openClient();
      const phoneProfile = profileFrom(client, profile.path);
      const phone = openDatabase();
      beforeEachRead(async n => {
        if (n === failing) {
          await client.disableNetwork();
        }
      });

      await expect(syncMelonFire(phone, phoneProfile)).rejects.toMatchObject(
        UNAVAILABLE,
      );
      expect(await contents(phone)).toEqual({ lists: [], entries: [] });
      expect(await positionOf(phone)).toBeNull();
      expect(await getReadState(phone)).toBe("never");

      jest.restoreAllMocks();
      await client.enableNetwork();
      await syncMelonFire(phone, phoneProfile);
      expect(await contents(phone)).toEqual(complete);
      expect(await positionOf(phone)).toBe(4);
      expect(await getReadState(phone)).toBe("complete");
    }
  });

  // The later reads work, so only the failed one can tell that rows are missing
  test("for one read only is complete at the second try", async () => {
    const profile = await newBackup();

    for (let failing = 1; failing <= READS; failing++) {
      const client = openClient();
      const phone = openDatabase();
      let reconnect: () => void;
      const reconnected = new Promise<void>(resolve => (reconnect = resolve));
      beforeEachRead(async n => {
        if (n === failing) {
          await client.disableNetwork();
          return () => client.enableNetwork().then(reconnect);
        }
        if (n > failing) {
          await reconnected;
        }
      });

      const summary = await syncMelonFire(
        phone,
        profileFrom(client, profile.path),
      );
      jest.restoreAllMocks();
      expect(await contents(phone)).toEqual(complete);
      expect(summary.retriedAfter).toMatchObject(UNAVAILABLE);
    }
  });

  test("isn't mistaken for a backup without news", async () => {
    const profile = await newBackup();
    const client = openClient();
    const phoneProfile = profileFrom(client, profile.path);
    const phone = openDatabase();
    await syncMelonFire(phone, phoneProfile);
    // Phones cache on disk, but this SDK forgets what nobody listens to
    await new Promise(resolve => phoneProfile.onSnapshot(resolve));

    await client.disableNetwork();
    await expect(syncMelonFire(phone, phoneProfile)).rejects.toMatchObject(
      UNAVAILABLE,
    );
  });

  // Why reads must come from the server, and why there's restoreMissingRows()
  test("lost the rows for good with melon-fire 4.0.3", async () => {
    const profile = newProfile();
    await writeRevision(profile, 1, {
      entries: entryIds(3).map(id => entryRow(id)),
    });
    const client = openClient();
    const phoneProfile = profileFrom(client, profile.path);
    const phone = openDatabase();
    beforeEachRead(n => n === 2 && client.disableNetwork());

    await syncMelonFire4(phone, phoneProfile);
    expect(await positionOf(phone)).toBe(2);
    jest.restoreAllMocks();
    await client.enableNetwork();
    await syncMelonFire4(phone, phoneProfile);
    expect(await entryIdsIn(phone)).toEqual([]);
    expect(await getReadState(phone)).toBe("unverified");

    await restoreMissingRows(phone, phoneProfile, { shouldAdd: () => true });
    expect(await entryIdsIn(phone)).toEqual(entryIds(3));
  });
});

describe.each([
  { rowStaged: false, deletionStaged: false },
  { rowStaged: false, deletionStaged: true },
  { rowStaged: true, deletionStaged: false },
  { rowStaged: true, deletionStaged: true },
])(
  "a row that was deleted, backed up and added again ($rowStaged, $deletionStaged)",
  ({ rowStaged, deletionStaged }) => {
    /** A phone that has just pushed its deletion of DOOMED as revision 2. */
    async function phoneAfterDeletion(profile: any) {
      const phone = openDatabase();
      await writeRevision(profile, 1, {
        entries: [entryRow(KEPT), entryRow(DOOMED)],
        staged: rowStaged,
      });
      await syncMelonFire4(phone, profile);
      await deleteEntries(phone, [DOOMED]);
      if (deletionStaged) {
        await createEntries(phone, entryIds(STAGED_ROWS, "bulk "));
      }
      await syncMelonFire4(phone, profile);

      expect((await stagedRevisions(profile)).includes("2")).toBe(
        deletionStaged,
      );
      expect(await rowOf(phone, DOOMED)).toBeUndefined();
      return phone;
    }

    test("before the next backup, survives its own deletion", async () => {
      const profile = newProfile();
      const phone = await phoneAfterDeletion(profile);
      await createEntries(phone, [DOOMED], NEW_LIST);

      await syncMelonFire(phone, profile);
      expect(await rowOf(phone, DOOMED)).toMatchObject({ list_id: NEW_LIST });
      expect(await restore(syncMelonFire, profile)).toEqual(
        await contents(phone),
      );
    });

    test("later, is restored", async () => {
      const profile = newProfile();
      const phone = await phoneAfterDeletion(profile);
      await syncMelonFire(phone, profile); // The position is past the deletion
      await createEntries(phone, [DOOMED], NEW_LIST);

      await syncMelonFire(phone, profile);
      expect(await rowOf(phone, DOOMED)).toMatchObject({ list_id: NEW_LIST });
      expect(await restore(syncMelonFire, profile)).toEqual(
        await contents(phone),
      );
    });
  },
);

test("a row added again after the pull, but before it's applied, survives", async () => {
  const profile = newProfile();
  const phone = openDatabase();
  await createEntries(phone, [KEPT, DOOMED]);
  await syncMelonFire(phone, profile);
  await deleteEntries(phone, [DOOMED]);
  await syncMelonFire(phone, profile);

  // Something in the app keeps the database busy, so that the row is added after
  // pullChanges() has returned, in a write queued before the applying one.
  const write = phone.write.bind(phone);
  let pullReturned: () => void;
  const untilPullReturned = new Promise<void>(
    resolve => (pullReturned = resolve),
  );
  const reads = 1 + 3 + 1;
  let adding: Promise<unknown>;
  beforeEachRead(n => {
    if (n === reads) {
      write(() => untilPullReturned);
      adding = createEntries(phone, [DOOMED], NEW_LIST);
      jest.spyOn(phone, "write").mockImplementation((work, description) => {
        const queued = write(work, description);
        pullReturned();
        return queued;
      });
    }
  });

  await syncMelonFire(phone, profile);
  await adding;
  expect(await rowOf(phone, DOOMED)).toMatchObject({ list_id: NEW_LIST });
  jest.restoreAllMocks();
  expect((await restoredEntries(profile)).map(entry => entry.id)).toEqual([
    KEPT,
    DOOMED,
  ]);
});

describe("deletions", () => {
  test.each([false, true])(
    "reach other devices, also when staged (%s)",
    async staged => {
      const profile = newProfile();
      const tablet = openDatabase();
      await writeRevision(profile, 1, {
        entries: [KEPT, DOOMED, OTHER].map(id => entryRow(id)),
      });
      await syncMelonFire(tablet, profile);
      await setPosition(tablet, OTHER, 5); // Not sent yet, but not added either

      await writeRevision(profile, 2, {
        deletes: { entries: [DOOMED, OTHER] },
        staged,
      });
      await syncMelonFire(tablet, profile);
      expect(await entryIdsIn(tablet)).toEqual([KEPT]);
      expect(await unsyncedIds(tablet)).toEqual([]);
    },
  );

  test("and rows: the latest change wins, wherever it's stored", async () => {
    const isStaged = [false, true];
    for (const first of isStaged) {
      for (const second of isStaged) {
        for (const third of isStaged) {
          for (const fourth of isStaged) {
            const profile = newProfile();
            const deletion = { deletes: { entries: [DOOMED] } };
            const added = entryRow(DOOMED, { list_id: NEW_LIST });
            await writeRevision(profile, 1, {
              entries: [entryRow(DOOMED)],
              staged: first,
            });
            await writeRevision(profile, 2, { ...deletion, staged: second });
            await writeRevision(profile, 3, {
              entries: [added],
              staged: third,
            });
            expect(await restoredEntries(profile)).toEqual([added]);

            await writeRevision(profile, 4, { ...deletion, staged: fourth });
            expect(await restoredEntries(profile)).toEqual([]);
          }
        }
      }
    }
  });

  test("on the phone: deleted, added and deleted again", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const tablet = openDatabase();
    await createEntries(phone, [KEPT, DOOMED]);
    await syncMelonFire(phone, profile);
    await syncMelonFire(tablet, profile);
    await deleteEntries(phone, [DOOMED]);
    await syncMelonFire(phone, profile);
    await createEntries(phone, [DOOMED], NEW_LIST);
    await syncMelonFire(phone, profile);
    await deleteEntries(phone, [DOOMED]);
    await syncMelonFire(phone, profile);

    await syncMelonFire(tablet, profile);
    expect(await entryIdsIn(phone)).toEqual([KEPT]);
    expect(await entryIdsIn(tablet)).toEqual([KEPT]);
    expect((await restoredEntries(profile)).map(entry => entry.id)).toEqual([
      KEPT,
    ]);
  });

  test.each([false, true])(
    "win over a row of the same revision, also when staged (%s)",
    async staged => {
      const profile = newProfile();
      await writeRevision(profile, 1, {
        entries: [entryRow(KEPT), entryRow(DOOMED)],
        deletes: { entries: [DOOMED] },
        staged,
      });

      expect(await restoredEntries(profile)).toEqual([entryRow(KEPT)]);
    },
  );
});

describe("while another device pushes", () => {
  const moved = (revision: number) => entryRow(KEPT, { position: revision });

  test.each([false, true])(
    "a restore has every row, whatever it was reading (staged: %s)",
    async staged => {
      const readsBefore = 1 + 3;

      for (let pushing = 2; pushing <= readsBefore + 1; pushing++) {
        const profile = newProfile();
        await writeRevision(profile, 1, {
          entries: [moved(1), entryRow(OTHER)],
        });
        // Reads that start together wait for it, or they may be faster
        let push: Promise<void>;
        beforeEachRead(n => {
          if (n === pushing) {
            push = writeRevision(profile, 2, {
              entries: [moved(2), entryRow(entryId("batch"))],
              staged,
            });
          }
          return push;
        });

        const phone = openDatabase();
        await syncMelonFire(phone, profile);
        jest.restoreAllMocks();
        expect((await contents(phone)).entries).toEqual([
          moved(2),
          entryRow(OTHER),
          entryRow(entryId("batch")),
        ]);
        expect(await positionOf(phone)).toBe(3);
      }
    },
  );

  test("a restore goes on until nothing moves anymore", async () => {
    const profile = newProfile();
    const pushes = 3;
    let revision = 1;
    await writeRevision(profile, revision, { entries: [moved(revision)] });
    // Reads come in fours: the profile, then the rows of both tables and the
    // deletions. Those three wait for a push that moves the row out of their
    // range.
    let push: Promise<void>;
    beforeEachRead(n => {
      if (n % 4 === 2 && revision <= pushes) {
        revision++;
        push = writeRevision(profile, revision, { entries: [moved(revision)] });
      }
      return push;
    });

    const phone = openDatabase();
    await syncMelonFire(phone, profile);
    expect((await contents(phone)).entries).toEqual([moved(pushes + 1)]);
    expect(await positionOf(phone)).toBe(pushes + 2);
  });
});

// If the app listens to the profile, the SDK can answer a server read from that
// listener, which may not have caught up yet.
describe("while a listener to the profile lags behind", () => {
  /** From now on, getDocFromServer(profile) returns what's there now. */
  async function letProfileReadsLag(profile: any) {
    const outdated = await profile.get();
    const get = profile.get.bind(profile);

    jest
      .spyOn(profile, "get")
      .mockImplementation(async (options?: any) =>
        options?.source === "server" ? outdated : get(options),
      );
  }

  test("a restore has the rows that another device moves meanwhile", async () => {
    const profile = newProfile();
    const oldLists = [{ id: listId(0), title: "Old" }];
    const newLists = [{ id: listId(0), title: "New" }];
    await writeRevision(profile, 1, {
      lists: oldLists,
      entries: [entryRow(KEPT)],
    });
    await letProfileReadsLag(profile);
    // Reads that start together wait for it, or they may be faster
    let push: Promise<void>;
    beforeEachRead(n => {
      if (n === 2) {
        push = writeRevision(profile, 2, { lists: newLists });
      }
      return push;
    });

    expect(await restore(syncMelonFire, profile)).toEqual({
      lists: newLists,
      entries: [entryRow(KEPT)],
    });
  });

  // An app may delete rows on that condition, for example to empty its trash
  test("a sync with nothing to send still brings what others have pushed", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await syncMelonFire(phone, profile);
    await letProfileReadsLag(profile);
    const putBack = entryRow(KEPT, { list_id: NEW_LIST });
    await writeRevision(profile, 2, { entries: [putBack] });

    expect((await syncMelonFire(phone, profile)).pulledRows).toBe(1);
    expect(await rowOf(phone, KEPT)).toEqual(putBack);
  });

  test("a push after someone else's needs no second try", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await syncMelonFire(phone, profile);
    await letProfileReadsLag(profile);
    await writeRevision(profile, 2, { entries: [entryRow(OTHER)] });
    await createEntries(phone, [DOOMED]);

    const summary = await syncMelonFire(phone, profile);
    expect(summary.retriedAfter).toBeUndefined();
    expect(summary.push).toMatchObject({ path: "transaction", revision: 3 });
  });

  test("the backup isn't taken for one that was set back", async () => {
    const profile = newProfile();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await letProfileReadsLag(profile);
    await writeRevision(profile, 2, { entries: [entryRow(OTHER)] });
    const phone = openDatabase();
    await syncMelonFire(phone, profile);
    await createEntries(phone, [DOOMED]);

    await syncMelonFire(phone, profile);
    expect(await unsyncedIds(phone)).toEqual([]);
  });
});

describe("a backup that's behind the phone", () => {
  const LAST_PUSHED_REVISION_KEY = "melonfire_last_pushed_revision";

  /** Has pulled revision 2 and holds an unsent row. */
  async function phoneAhead(profile: any) {
    const phone = openDatabase();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await writeRevision(profile, 2, { entries: [entryRow(OTHER)] });
    await syncMelonFire(phone, profile);
    await createEntries(phone, entryIds(1, "unsent "));
    expect(await positionOf(phone)).toBe(3);
    return phone;
  }

  async function expectRefusal(phone: Database, profile: any) {
    const documents = await serverDocuments(profile);
    const rows = await contents(phone);
    const unsent = await unsyncedIds(phone);
    const position = await positionOf(phone);
    let reads = 0;
    beforeEachRead(n => (reads = n));

    const refused = expect(syncMelonFire(phone, profile)).rejects;
    await refused.toBeInstanceOf(ServerBehindError);
    jest.restoreAllMocks();

    expect(reads).toBe(2); // Of the profile: no second try, and no rows
    expect(await serverDocuments(profile)).toEqual(documents);
    expect(await contents(phone)).toEqual(rows);
    expect(unsent).toEqual(entryIds(1, "unsent "));
    expect(await unsyncedIds(phone)).toEqual(unsent);
    expect(await positionOf(phone)).toBe(position);
  }

  test("is refused when it was set back", async () => {
    const profile = newProfile();
    const phone = await phoneAhead(profile);
    await profile.update({ melonLatestRevision: 1 });

    await expectRefusal(phone, profile);
  });

  test("is refused when its document is missing", async () => {
    const profile = newProfile();
    const phone = await phoneAhead(profile);
    await profile.delete();

    await expectRefusal(phone, profile);
  });

  test("is refused when it lost just what this phone pushed last", async () => {
    const profile = newProfile();
    const phone = await phoneAhead(profile);
    // What a push of revision 3 leaves behind: the position stays
    await writeRevision(profile, 3, { entries: [entryRow(DOOMED)] });
    await phone.adapter.setLocal(LAST_PUSHED_REVISION_KEY, "3");
    await profile.update({ melonLatestRevision: 2 });

    await expectRefusal(phone, profile);
  });

  test("isn't assumed when the connection is lost before that's confirmed", async () => {
    const profile = newProfile();
    const phone = await phoneAhead(profile);
    await profile.update({ melonLatestRevision: 1 });
    // Each of the two tries reads the profile, and then asks to confirm it
    beforeEachRead(n => {
      if (n % 2 === 0) {
        throw UNAVAILABLE;
      }
    });

    await expect(syncMelonFire(phone, profile)).rejects.toBe(UNAVAILABLE);
    expect(await unsyncedIds(phone)).toEqual(entryIds(1, "unsent "));
  });

  test("isn't assumed after a push that's still there", async () => {
    const profile = newProfile();
    const phone = await phoneAhead(profile);
    await writeRevision(profile, 3, { entries: [entryRow(DOOMED)] });
    await phone.adapter.setLocal(LAST_PUSHED_REVISION_KEY, "3");

    await syncMelonFire(phone, profile);
    expect(await unsyncedIds(phone)).toEqual([]);
  });

  test("is refused when it's set back during the pull", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await writeRevision(profile, 2, { entries: [entryRow(OTHER)] });
    beforeEachRead(n => n === 5 && profile.update({ melonLatestRevision: 1 }));

    await expect(syncMelonFire(phone, profile)).rejects.toMatchObject({
      name: "MelonFireServerBehindError",
    });
    expect(await positionOf(phone)).toBeNull();
    expect(await entryIdsIn(phone)).toEqual([]);
  });

  test("isn't assumed for an empty library that has never pushed", async () => {
    const profile = newProfile();
    const phone = openDatabase();

    await syncMelonFire(phone, profile);
    expect(await positionOf(phone)).toBe(1);
    await syncMelonFire(phone, profile);
    expect(await positionOf(phone)).toBe(1);
  });
});

describe("what's stored in the backup", () => {
  test("may not lack a published batch", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await writeRevision(profile, 2, {
      entries: [entryRow(OTHER)],
      staged: true,
    });
    const { melonBatchTokens } = (await profile.get()).data();
    await profile.collection("melonBatches").doc(melonBatchTokens[2]).delete();

    const damaged = await syncMelonFire(phone, profile).catch(err => err);
    expect(damaged).toBeInstanceOf(BackupDamagedError);
    expect(damaged.name).toBe("MelonFireBackupDamagedError");
    expect(damaged.message).toContain(
      `revision 2 is in batch ${melonBatchTokens[2]}, which doesn't exist`,
    );
    expect(await entryIdsIn(phone)).toEqual([]);
    expect(await positionOf(phone)).toBeNull();
  });

  test.each([false, true])(
    "may have deletions in unknown tables, also when staged (%s)",
    async staged => {
      const profile = newProfile();
      await writeRevision(profile, 1, {
        entries: [entryRow(KEPT), entryRow(DOOMED)],
      });
      await writeRevision(profile, 2, {
        deletes: { from_a_newer_app: [KEPT], entries: [DOOMED] },
        staged,
      });

      expect(await restoredEntries(profile)).toEqual([entryRow(KEPT)]);
    },
  );

  test("may have rows with WatermelonDB's internals", async () => {
    const profile = newProfile();
    const internals = { _status: "created", _changed: "title" };
    await writeRevision(profile, 1, { entries: [entryRow(KEPT, internals)] });

    expect(await restoredEntries(profile)).toEqual([entryRow(KEPT)]);
  });

  test("may have ids with percent signs", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const tablet = openDatabase();
    // The second one is what the third one looks like after decoding
    const ids = ["1%", "a b", "a%20b"].map(entryId).sort();
    await createEntries(phone, ids);
    await syncMelonFire(phone, profile);
    await syncMelonFire(tablet, profile);
    expect(await contents(tablet)).toEqual(await contents(phone));
    expect(await entryIdsIn(tablet)).toEqual(ids);

    await deleteEntries(phone, [entryId("a%20b"), entryId("1%")]);
    await syncMelonFire(phone, profile);
    await syncMelonFire(tablet, profile);
    expect(await entryIdsIn(tablet)).toEqual([entryId("a b")]);
  });
});

describe("the summary", () => {
  const NOTHING_SENT = {
    path: "none",
    deferred: false,
    rows: 0,
    bytes: 0,
    deletionsLeft: 0,
  };

  test("tells what was pulled and pushed", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await writeRevision(profile, 1, {
      entries: [entryRow(KEPT), entryRow(DOOMED)],
    });
    await writeRevision(profile, 2, { deletes: { entries: [DOOMED] } });

    expect(await syncMelonFire(phone, profile)).toEqual({
      fullRead: true,
      pulledRows: 2,
      push: NOTHING_SENT,
      isSchemaOutdated: false,
    });

    await writeRevision(profile, 3, { entries: [entryRow(entryId("new"))] });
    await createEntries(phone, [OTHER]);
    await deleteEntries(phone, [KEPT]);
    expect(await syncMelonFire(phone, profile)).toMatchObject({
      fullRead: false,
      pulledRows: 1,
      push: { path: "transaction", rows: 2, revision: 4 },
    });
  });

  test("includes what the first of two tries pulled", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await writeRevision(profile, 1, { entries: [entryRow(KEPT)] });
    await createEntries(phone, [OTHER]);
    const error = Error("The push failed");
    aroundEachTransaction(profile, (n, run) => {
      if (n === 1) {
        throw error;
      }
      return run();
    });

    expect(await syncMelonFire(phone, profile)).toMatchObject({
      fullRead: true,
      pulledRows: 1,
      push: { path: "transaction", rows: 1, revision: 2 },
      retriedAfter: error,
    });
  });
});
