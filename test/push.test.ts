/** Sending a phone's changes, by syncMelonFire(). */
import {
  afterAll,
  afterEach,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import { Database } from "@nozbe/watermelondb";
import {
  exportsForTesting,
  PushAttempt,
  RevisionMovedError,
  ServerBehindError,
  syncMelonFire,
} from "../index";
import {
  aroundEachTransaction,
  contents,
  countReads,
  createEntries,
  createList,
  deleteEntries,
  deleteLists,
  entryId,
  entryIds,
  entryIdsIn,
  entryRow,
  killDatabase,
  listId,
  newProfile,
  openDatabase,
  profileFrom,
  restore,
  serverDocuments,
  setPosition,
  SYNC_VERSIONS,
  syncWith,
  temporaryDatabaseFile,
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
const KIB = 1024;
const MIB = 1024 * KIB;

const OLD = entryIds(4, "old ");
const [KEPT, EDITED, DOOMED, UNTOUCHED] = OLD;
const ADDED = entryIds(4, "added ");

// phoneWithChanges() has 6 changes. Staged, they go in groups of 2 (3 of them,
// as the deletion isn't a row), and are published in transaction 4.
const CHANGES = 6;
const GROUPS = 3;
const PUBLISHING = GROUPS + 1;
const STAGED = { transactionRows: CHANGES - 1, stagingGroupRows: 2 };
const PATHS: Array<{
  path: PushAttempt["path"];
  limits: object;
  transactions: number;
}> = [
  { path: "transaction", limits: {}, transactions: 1 },
  { path: "staged", limits: STAGED, transactions: PUBLISHING },
];

/** Has backed up OLD, and has an edit, a deletion and four new rows to send. */
async function phoneWithChanges(profile: any, file?: string) {
  const phone = openDatabase(file);
  await createEntries(phone, OLD);
  await syncMelonFire(phone, profile);
  await setPosition(phone, EDITED, 100);
  await deleteEntries(phone, [DOOMED]);
  await createEntries(phone, ADDED);
  expect((await unsyncedIds(phone)).length).toBe(CHANGES);
  return phone;
}

async function expectBackedUp(phone: Database, profile: any) {
  expect(await unsyncedIds(phone)).toEqual([]);
  expect(await restore(syncMelonFire, profile)).toEqual(await contents(phone));
}

const batchesOf = async (profile: any) =>
  (await profile.collection("melonBatches").get()).docs;

const deletionListsOf = async (profile: any) =>
  (await profile.collection("melonDeletes").get()).docs.map(
    (snap: any) => snap.data().deletes,
  );

describe("with the real limits,", () => {
  /**
   * All of a new phone's rows go, once, and then only what's new. `paths` are
   * the ones it tries.
   */
  async function expectOneUpload(
    phone: Database,
    profile: any,
    rows: number,
    ...paths: Array<PushAttempt["path"]>
  ) {
    const path = paths[paths.length - 1];
    const asked: string[] = [];
    const summary = await syncMelonFire(phone, profile, {
      shouldPush: push => asked.push(push.path) > 0,
    });
    expect(asked).toEqual(paths);
    expect(summary.push).toMatchObject({
      path,
      deferred: false,
      rows,
      revision: 1,
      deletionsLeft: 0,
    });
    expect(summary.retriedAfter).toBeUndefined();
    expect((await batchesOf(profile)).length).toBe(path === "staged" ? 1 : 0);
    await expectBackedUp(phone, profile);

    await setPosition(phone, (await entryIdsIn(phone))[0], 1234.5);
    expect((await syncMelonFire(phone, profile)).push).toMatchObject({
      path: "transaction",
      rows: 1,
      revision: 2,
    });
    await expectBackedUp(phone, profile);
    expect((await syncMelonFire(phone, profile)).push.path).toBe("none");
  }

  test.each([
    [499, "transaction" as const],
    [500, "transaction" as const],
    [1999, "transaction" as const],
    [2000, "transaction" as const],
    [2001, "staged" as const],
    [5000, "staged" as const],
    [9500, "staged" as const],
  ])("%d rows are sent once (%s)", async (rows, path) => {
    const phone = openDatabase();
    await createEntries(phone, entryIds(rows));
    await expectOneUpload(phone, newProfile(), rows, path);
  });

  // The emulator refuses requests above 4 MiB, the real Firestore above 10. So
  // what's just under 8 MiB is staged here, but only after it was refused.
  test.each([
    ["just under", 0, ["transaction" as const, "staged" as const]],
    ["just over", 1, ["staged" as const]],
  ])("rows of 4 KiB %s 8 MiB are sent once", async (_, extraRows, paths) => {
    const profile = newProfile();
    const phone = openDatabase();
    const sameLengthIds = entryIds(4000).slice(1000);
    const note = "ö".repeat(2.1 * KIB); // Two bytes each

    // Asks how much one row counts for, without sending it
    let bytesPerRow: number;
    await createEntries(phone, sameLengthIds.slice(0, 1), listId(0), note);
    await syncMelonFire(phone, profile, {
      shouldPush: ({ bytes }) => {
        bytesPerRow = bytes;
        return false;
      },
    });
    const rows = Math.floor((8 * MIB) / bytesPerRow) + extraRows;
    expect(rows).toBeLessThan(2000); // Or it wouldn't be about the size
    await createEntries(phone, sameLengthIds.slice(1, rows), listId(0), note);

    await expectOneUpload(phone, profile, rows, ...paths);
  });
});

describe("a transaction holds", () => {
  test("as many rows and deletions as the limit says", async () => {
    for (const [limit, path] of [
      [CHANGES, "transaction"],
      [CHANGES - 1, "staged"],
    ] as const) {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);

      const { push } = await syncWith({ transactionRows: limit })(
        phone,
        profile,
      );
      expect(push).toMatchObject({ path, rows: CHANGES });
      await expectBackedUp(phone, profile);
    }
  });

  test("the estimated bytes, by Firestore's rules", async () => {
    const id = "ä/€/😀";
    const encodedId = encodeURIComponent(id);
    const profile = newProfile();
    const size = (text: string) => Buffer.byteLength(text) + 1;
    const documentSize = (path: string[]) =>
      path.reduce((bytes, part) => bytes + size(part), 0) + 16 + 32;
    const asked: PushAttempt[] = [];

    await exportsForTesting
      .pushChanges(
        profile,
        {
          lastPulledAt: 1,
          changes: {
            entries: {
              created: [
                {
                  id,
                  _status: "created",
                  _changed: "",
                  title: "aä€😀",
                  position: 0.5,
                  isNew: true,
                  note: null,
                } as any,
              ],
              updated: [],
              deleted: [],
            },
          },
        },
        {
          shouldPush: push => {
            asked.push(push);
            return false;
          },
        },
      )
      .catch(() => undefined);

    expect(asked).toEqual([
      {
        path: "transaction",
        rows: 1,
        bytes:
          documentSize([...profile.path.split("/"), "entries", encodedId]) +
          size("id") +
          size(id) +
          size("title") +
          size("aä€😀") +
          size("position") +
          8 +
          size("isNew") +
          1 +
          size("note") +
          1 +
          size("melonFireRevision") +
          8,
      },
    ]);
  });

  test("more than one try only if it's cheap to repeat", async () => {
    const attemptsWith = async (limits: object) => {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);
      const transactions = aroundEachTransaction(profile, (_, run) => run());
      await syncWith(limits)(phone, profile);
      const options = transactions.mock.calls.map(call => call[1]);
      jest.restoreAllMocks();
      return options;
    };

    expect(await attemptsWith({})).toEqual([undefined]);
    expect(await attemptsWith({ stagingGroupRows: 5 })).toEqual([undefined]);
    expect(await attemptsWith({ stagingGroupRows: 4 })).toEqual([
      { maxAttempts: 2 },
    ]);
    expect(await attemptsWith({ stagingGroupBytes: 500 })).toEqual([
      { maxAttempts: 2 },
    ]);
  });
});

test("the app gets to run while a large push is prepared", async () => {
  let hasRun = false;
  setTimeout(() => (hasRun = true), 0);
  const shouldPush = jest.fn(() => {
    expect(hasRun).toBe(true);
    return false;
  });
  const created = entryIds(1000).map(id => entryRow(id)) as any[];

  await expect(
    exportsForTesting.pushChanges(
      newProfile(),
      {
        changes: { entries: { created, updated: [], deleted: [] } },
        lastPulledAt: 1,
      },
      { shouldPush },
    ),
  ).rejects.toMatchObject({ name: "MelonFirePushDeferred" });
  expect(shouldPush).toHaveBeenCalledTimes(1);
});

test("groups are limited by rows and by bytes", async () => {
  const groupsWith = async (limits: object) => {
    const profile = newProfile();
    const phone = openDatabase();
    await createEntries(phone, entryIds(5));
    const onStaged = jest.fn();
    await syncWith({ transactionRows: 1, ...limits })(phone, profile, {
      onStaged,
    });
    await expectBackedUp(phone, profile);
    return onStaged.mock.calls;
  };
  const singles = [1, 2, 3, 4, 5].map(staged => [staged, 5]);

  expect(await groupsWith({})).toEqual([[5, 5]]);
  expect(await groupsWith({ stagingGroupRows: 2 })).toEqual([
    [2, 5],
    [4, 5],
    [5, 5],
  ]);
  expect(await groupsWith({ stagingGroupBytes: 1000 })).toEqual([
    [3, 5],
    [5, 5],
  ]);
  // A row that's larger than a group goes on its own
  expect(await groupsWith({ stagingGroupBytes: 10 })).toEqual(singles);
});

describe.each(PATHS)("a push ($path)", ({ path, limits, transactions }) => {
  const sync = syncWith(limits);

  // WatermelonDB compares them with the database to decide what's synced
  test("doesn't change the objects it gets", async () => {
    const row = (id: string, _status: string) => ({
      ...entryRow(id),
      _status,
      _changed: "title",
    });
    const changes = () => ({
      entries: {
        created: ADDED.map(id => row(id, "created")) as any[],
        updated: [row(EDITED, "updated") as any],
        deleted: [DOOMED],
      },
      lists: { created: [], updated: [], deleted: [] },
    });
    const passed = changes();
    const profile = newProfile();

    const { summary } = await exportsForTesting.pushChanges(
      profile,
      { changes: passed, lastPulledAt: 1 },
      {},
      limits,
    );
    expect(summary).toMatchObject({ path, rows: CHANGES });
    expect(passed).toEqual(changes());

    // And yet the backup doesn't have WatermelonDB's internals
    const rows = Object.values(await serverDocuments(profile)).filter(
      document => "melonFireRevision" in document,
    );
    expect(rows.length).toBe(CHANGES - 1);
    rows.forEach(stored => {
      expect(stored).not.toHaveProperty("_status");
      expect(stored).not.toHaveProperty("_changed");
    });
  });

  test("sends an edit, a deletion and additions once", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);

    const summary = await sync(phone, profile);
    expect(summary).toEqual({
      // The position stays after a push, so this phone reads its own one
      fullRead: true,
      pulledRows: OLD.length,
      push: {
        path,
        deferred: false,
        rows: CHANGES,
        bytes: expect.any(Number),
        revision: 2,
        deletionsLeft: 0,
      },
    });
    await expectBackedUp(phone, profile);
    expect(await entryIdsIn(phone)).toEqual(
      [KEPT, EDITED, UNTOUCHED, ...ADDED].sort(),
    );
  });

  describe("while the app changes rows,", () => {
    const LATE = entryId("late");

    test.each(["before", "after"])(
      "leaves those for the next one (%s it's written)",
      async when => {
        for (let during = 1; during <= transactions; during++) {
          const profile = newProfile();
          const phone = await phoneWithChanges(profile);
          const sent = await contents(phone);
          const changeRows = async () => {
            await setPosition(phone, ADDED[0], 200); // Being sent
            await setPosition(phone, KEPT, 200); // Not being sent
            await deleteEntries(phone, [ADDED[1], UNTOUCHED]);
            await createEntries(phone, [LATE]);
          };
          aroundEachTransaction(profile, async (n, run) => {
            if (n === during && when === "before") {
              await changeRows();
            }
            await run();
            if (n === during && when === "after") {
              await changeRows();
            }
          });

          await sync(phone, profile);
          jest.restoreAllMocks();
          expect(await unsyncedIds(phone)).toEqual(
            [ADDED[0], ADDED[1], KEPT, LATE, UNTOUCHED].sort(),
          );
          expect(await restore(syncMelonFire, profile)).toEqual(sent);

          await sync(phone, profile);
          await expectBackedUp(phone, profile);
          expect(await entryIdsIn(phone)).toEqual(
            [KEPT, EDITED, LATE, ADDED[0], ADDED[2], ADDED[3]].sort(),
          );
        }
      },
    );

    // WatermelonDB keeps a deleted row until its deletion is synced, so an app
    // has to remove that record to use the id again. Marking the deletion as
    // synced then removes whatever has the id.
    test("keeps a row that's added again while its deletion is sent", async () => {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);
      aroundEachTransaction(profile, async (n, run) => {
        await run();
        if (n === transactions) {
          await phone.adapter.destroyDeletedRecords("entries", [DOOMED]);
          await createEntries(phone, [DOOMED], listId("again"));
        }
      });

      await sync(phone, profile);
      jest.restoreAllMocks();
      expect(await entryIdsIn(phone)).toContain(DOOMED);
      expect(await unsyncedIds(phone)).toEqual([DOOMED]);

      await sync(phone, profile);
      await expectBackedUp(phone, profile);
      expect(await entryIdsIn(phone)).toContain(DOOMED);
    });
  });

  test("whose answer is lost after it was written loses and doubles nothing", async () => {
    for (let lost = 1; lost <= transactions; lost++) {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);
      const rows = await contents(phone);
      const answered = aroundEachTransaction(profile, async (n, run) => {
        await run();
        if (n === lost) {
          throw UNAVAILABLE;
        }
      });

      const summary = await sync(phone, profile);
      const count = answered.mock.calls.length;
      jest.restoreAllMocks();
      expect(await contents(phone)).toEqual(rows);
      await expectBackedUp(phone, profile);

      if (path === "staged" && lost === PUBLISHING) {
        // Only publishing is tried again, and finds that it has worked
        expect(summary.retriedAfter).toBeUndefined();
        expect(count).toBe(PUBLISHING + 1);
        expect((await batchesOf(profile)).length).toBe(1);
        expect(summary.push.revision).toBe(2);
      } else {
        expect(summary.retriedAfter).toBe(UNAVAILABLE);
      }
    }
  });

  test("leaves the old or the new backup, wherever the app is killed", async () => {
    for (let at = 1; at <= transactions; at++) {
      for (const isWritten of [false, true]) {
        const profile = newProfile();
        const file = temporaryDatabaseFile();
        const phone = await phoneWithChanges(profile, file);
        const before = await restore(syncMelonFire, profile);
        const after = await contents(phone);
        expect(after).not.toEqual(before);
        aroundEachTransaction(profile, async (n, run) => {
          if (n > at) {
            throw Error("The app is dead");
          }
          if (n < at || isWritten) {
            await run();
          }
          if (n === at) {
            killDatabase(phone);
          }
        });

        await expect(sync(phone, profile)).rejects.toThrow();
        jest.restoreAllMocks();
        const isPublished = at === transactions && isWritten;
        for (const [, restoringSync] of SYNC_VERSIONS) {
          expect(await restore(restoringSync, profile)).toEqual(
            isPublished ? after : before,
          );
        }

        const reopened = openDatabase(file);
        expect(await contents(reopened)).toEqual(after);
        expect((await unsyncedIds(reopened)).length).toBe(CHANGES);
        await sync(reopened, profile);
        expect(await contents(reopened)).toEqual(after);
        await expectBackedUp(reopened, profile);
      }
    }
  });

  test("fails without a connection, whenever it's lost", async () => {
    for (let at = 1; at <= transactions; at++) {
      const client = openClient();
      const profile = profileFrom(client, newProfile().path);
      const phone = await phoneWithChanges(profile);
      const unsent = await unsyncedIds(phone);
      const before = await restore(syncMelonFire, profile);
      aroundEachTransaction(profile, async (n, run) => {
        if (n === at) {
          await client.disableNetwork();
        }
        return run();
      });

      await expect(sync(phone, profile)).rejects.toMatchObject(UNAVAILABLE);
      jest.restoreAllMocks();
      expect(await unsyncedIds(phone)).toEqual(unsent);

      await client.enableNetwork();
      expect(await restore(syncMelonFire, profile)).toEqual(before);
      await sync(phone, profile);
      await expectBackedUp(phone, profile);
    }
  }, 30000);

  test("gives up if another device was faster both times", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const unsent = await unsyncedIds(phone);
    let revision = 1;
    const transactionsRun = aroundEachTransaction(profile, async (n, run) => {
      if (n % transactions === 0) {
        await writeRevision(profile, ++revision, {});
      }
      return run();
    });

    const moved = await sync(phone, profile).catch(err => err);
    expect(moved).toBeInstanceOf(RevisionMovedError);
    expect(moved.name).toBe("MelonFireRevisionMovedError");
    // Publishing isn't repeated: it can't work anymore
    expect(transactionsRun).toHaveBeenCalledTimes(2 * transactions);
    jest.restoreAllMocks();
    expect(await unsyncedIds(phone)).toEqual(unsent);
    await sync(phone, profile);
    await expectBackedUp(phone, profile);
  });

  test("is remembered, to notice when the backup loses it", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    await sync(phone, profile);
    await profile.update({ melonLatestRevision: 1 });

    await expect(sync(phone, profile)).rejects.toBeInstanceOf(
      ServerBehindError,
    );
  });
});

describe("a transaction that's refused", () => {
  test.each([
    "invalid-argument",
    "resource-exhausted",
    "aborted",
    "failed-precondition",
    "deadline-exceeded",
  ])("is staged instead, once (%s)", async code => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const shouldPush = jest.fn((_push: PushAttempt) => true);
    const transactions = aroundEachTransaction(profile, (n, run) => {
      if (n === 1) {
        throw { code: `firestore/${code}` };
      }
      return run();
    });

    const summary = await syncWith({ stagingGroupRows: 2 })(phone, profile, {
      shouldPush,
    });
    expect(summary.push).toMatchObject({
      path: "staged",
      rows: CHANGES,
      revision: 2,
    });
    expect(summary.retriedAfter).toBeUndefined();
    expect(shouldPush.mock.calls.map(([{ path }]) => path)).toEqual([
      "transaction",
      "staged",
    ]);
    expect(transactions).toHaveBeenCalledTimes(1 + PUBLISHING);
    jest.restoreAllMocks();
    await expectBackedUp(phone, profile);
  });

  test.each([
    { code: "firestore/unavailable", message: "" },
    { code: "firestore/permission-denied", message: "" },
    { code: "firestore/unknown", message: "Transaction too big." },
    { code: undefined, message: "Transaction too big." },
  ])("isn't staged for any other reason if small ($code)", async error => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const transactions = aroundEachTransaction(profile, () => {
      throw error;
    });

    await expect(syncMelonFire(phone, profile)).rejects.toBe(error);
    expect(transactions).toHaveBeenCalledTimes(2); // One for each try
    expect((await unsyncedIds(phone)).length).toBe(CHANGES);
  });

  // On a bad connection, one long request may never get through
  test("is staged for any reason if it's large", async () => {
    for (const limits of [{ stagingGroupRows: 4 }, { stagingGroupBytes: 1 }]) {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);
      aroundEachTransaction(profile, (n, run) => {
        if (n === 1) {
          throw UNAVAILABLE;
        }
        return run();
      });

      const summary = await syncWith(limits)(phone, profile);
      jest.restoreAllMocks();
      expect(summary.push).toMatchObject({ path: "staged", revision: 2 });
      expect(summary.retriedAfter).toBeUndefined();
      await expectBackedUp(phone, profile);
    }
  });

  test("isn't staged if another device was faster", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    let revision = 1;
    const transactions = aroundEachTransaction(profile, async (_, run) => {
      await writeRevision(profile, ++revision, {});
      return run();
    });

    await expect(
      syncWith({ stagingGroupRows: 1 })(phone, profile),
    ).rejects.toBeInstanceOf(RevisionMovedError);
    expect(transactions).toHaveBeenCalledTimes(2); // One for each try
  });

  test("fails if staging does too", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const error = { code: "firestore/resource-exhausted" };
    const transactions = aroundEachTransaction(profile, () => {
      throw error;
    });

    await expect(syncMelonFire(phone, profile)).rejects.toBe(error);
    expect(transactions).toHaveBeenCalledTimes(2 * 2);
    expect((await unsyncedIds(phone)).length).toBe(CHANGES);
  });

  // The emulator refuses requests above 4 MiB
  test("by the server leaves nothing behind", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const note = "x".repeat(5 * KIB);
    await createEntries(phone, entryIds(1000), listId(0), note);
    let refusal: any;
    let left: object;
    aroundEachTransaction(profile, async (n, run) => {
      if (n === 2) {
        left = await serverDocuments(profile);
      }
      return run().catch(err => {
        refusal = err;
        throw err;
      });
    });

    const { push } = await syncMelonFire(phone, profile);
    jest.restoreAllMocks();
    expect(refusal.code).toBe("firestore/resource-exhausted");
    expect(left).toEqual({ [profile.path]: undefined });
    expect(push).toMatchObject({ path: "staged", rows: 1000, revision: 1 });
    await expectBackedUp(phone, profile);
  });

  test("although it was written ends in one backup", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    aroundEachTransaction(profile, async (n, run) => {
      await run();
      if (n === 1) {
        throw { code: "firestore/deadline-exceeded" };
      }
    });

    const summary = await syncMelonFire(phone, profile);
    jest.restoreAllMocks();
    expect(summary.retriedAfter).toBeInstanceOf(RevisionMovedError);
    await expectBackedUp(phone, profile);
  });
});

describe("publishing", () => {
  const sync = syncWith(STAGED);

  test("is tried three times, and then everything again", async () => {
    for (const failures of [2, 3]) {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);
      const isFailing = (n: number) =>
        n >= PUBLISHING && n < PUBLISHING + failures;
      aroundEachTransaction(profile, (n, run) => {
        if (isFailing(n)) {
          throw UNAVAILABLE;
        }
        return run();
      });

      const summary = await sync(phone, profile);
      jest.restoreAllMocks();
      expect(summary.retriedAfter).toBe(
        failures === 2 ? undefined : UNAVAILABLE,
      );
      await expectBackedUp(phone, profile);
    }
  });

  test("has worked, too, if others pushed before that was noticed", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const tablet = openDatabase();
    const tabletProfile = profileFrom(openClient(), profile.path);
    await createEntries(tablet, [entryId("tablet")]);
    aroundEachTransaction(profile, async (n, run) => {
      await run();
      if (n === PUBLISHING) {
        await syncMelonFire(tablet, tabletProfile);
        throw UNAVAILABLE;
      }
    });

    const summary = await sync(phone, profile);
    jest.restoreAllMocks();
    expect(summary.retriedAfter).toBeUndefined();
    expect((await batchesOf(profile)).length).toBe(1);
    expect(await unsyncedIds(phone)).toEqual([]);
    await syncMelonFire(phone, profile);
    expect(await entryIdsIn(phone)).toContain(entryId("tablet"));
    await expectBackedUp(phone, profile);
    expect(await contents(tablet)).toEqual(await contents(phone));
  });

  test("keeps the other batches and the profile's own fields", async () => {
    const profile = newProfile();
    await profile.set({ theme: "dark" });
    const phone = openDatabase();
    for (const prefix of ["a", "b", "c"]) {
      await createEntries(phone, entryIds(CHANGES, prefix));
      await sync(phone, profile);
    }

    const batches = (await batchesOf(profile)).map((snap: any) => snap.id);
    const { theme, melonBatchTokens } = (await profile.get()).data();
    expect(theme).toBe("dark");
    expect(Object.keys(melonBatchTokens)).toEqual(["1", "2", "3"]);
    expect(Object.values(melonBatchTokens).sort()).toEqual(batches.sort());
    await expectBackedUp(phone, profile);
  });
});

describe("shouldPush", () => {
  const PULLED = entryId("pulled");

  test.each(PATHS)(
    "can put an upload off ($path)",
    async ({ path, limits }) => {
      const profile = newProfile();
      const phone = await phoneWithChanges(profile);
      await writeRevision(profile, 2, { entries: [entryRow(PULLED)] });
      const documents = await serverDocuments(profile);
      const unsent = await unsyncedIds(phone);

      for (const answer of [false, Promise.resolve(false)]) {
        const shouldPush = jest.fn((_push: PushAttempt) => answer);
        const summary = await syncWith(limits)(phone, profile, { shouldPush });

        expect(shouldPush.mock.calls).toEqual([
          [{ path, rows: CHANGES, bytes: expect.any(Number) }],
        ]);
        const [[{ bytes }]] = shouldPush.mock.calls;
        expect(bytes).toBeGreaterThan(CHANGES * 32);
        expect(summary.push).toEqual({
          path,
          deferred: true,
          rows: CHANGES,
          bytes,
          deletionsLeft: 0,
        });
        expect(summary.retriedAfter).toBeUndefined();
        expect(await serverDocuments(profile)).toEqual(documents);
        expect(await unsyncedIds(phone)).toEqual(unsent);
        expect(await entryIdsIn(phone)).toContain(PULLED);
      }

      await syncWith(limits)(phone, profile, {
        shouldPush: () => Promise.resolve(true),
      });
      await expectBackedUp(phone, profile);
    },
  );

  test("is asked again on the second try", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const answers = [true, false];
    const shouldPush = jest.fn(() => answers.shift());
    aroundEachTransaction(profile, () => {
      throw UNAVAILABLE;
    });

    const summary = await syncMelonFire(phone, profile, { shouldPush });
    expect(shouldPush).toHaveBeenCalledTimes(2);
    expect(summary.push.deferred).toBe(true);
    expect(summary.retriedAfter).toBe(UNAVAILABLE);
    expect((await unsyncedIds(phone)).length).toBe(CHANGES);
  });

  test("can say no to staging a refused transaction", async () => {
    const profile = newProfile();
    const phone = await phoneWithChanges(profile);
    const shouldPush = jest.fn(
      ({ path }: PushAttempt) => path === "transaction",
    );
    const transactions = aroundEachTransaction(profile, () => {
      throw { code: "firestore/invalid-argument" };
    });

    const summary = await syncMelonFire(phone, profile, { shouldPush });
    expect(shouldPush).toHaveBeenCalledTimes(2);
    expect(transactions).toHaveBeenCalledTimes(1);
    expect(summary.push).toMatchObject({ path: "staged", deferred: true });
    expect((await unsyncedIds(phone)).length).toBe(CHANGES);
  });

  test("isn't asked when there's nothing to send", async () => {
    const shouldPush = jest.fn(() => true);
    await syncMelonFire(openDatabase(), newProfile(), { shouldPush });
    expect(shouldPush).not.toHaveBeenCalled();
  });
});

test("onStaged tells how far staging is, and when it's about to publish", async () => {
  const profile = newProfile();
  const phone = await phoneWithChanges(profile);
  const events: unknown[] = [];
  aroundEachTransaction(profile, async (n, run) => {
    await run();
    events.push(n === PUBLISHING ? "published" : "written");
  });

  await syncWith(STAGED)(phone, profile, {
    onStaged: (...progress) => events.push(progress),
  });
  expect(events).toEqual([
    "written",
    [2, 5],
    "written",
    [4, 5],
    "written",
    [5, 5],
    "published",
  ]);
});

describe("deletions", () => {
  test("are listed once, however many copies there are", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const [copied, unsent] = [entryId("copied"), entryId("unsent")];
    await createEntries(phone, [copied]);
    await syncMelonFire(phone, profile);
    for (const position of [1, 2, 3]) {
      await setPosition(phone, copied, position);
      await syncWith({ transactionRows: 0 })(phone, profile);
    }
    const documents = await serverDocuments(profile);
    await createEntries(phone, [unsent]);
    await deleteEntries(phone, [copied, unsent]);

    const { push } = await syncMelonFire(phone, profile);
    expect(push).toMatchObject({ path: "transaction", rows: 2 });
    const [deletes, ...others] = await deletionListsOf(profile);
    expect(others).toEqual([]);
    expect(Object.keys(deletes)).toEqual(["entries"]);
    expect(deletes.entries.sort()).toEqual(
      [copied, unsent].map(encodeURIComponent).sort(),
    );
    // Nothing else was touched, except the profile
    expect(await serverDocuments(profile)).toMatchObject({
      ...documents,
      [profile.path]: { melonLatestRevision: push.revision },
    });
    await expectBackedUp(phone, profile);
  });

  test("don't take any reads", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await createEntries(phone, entryIds(10));
    await syncMelonFire(phone, profile);
    await syncMelonFire(phone, profile); // Pulls its own push
    const reads = await countReads(() => syncMelonFire(phone, profile));
    await deleteEntries(phone, entryIds(10));

    expect(await countReads(() => syncMelonFire(phone, profile))).toBe(reads);
  });

  /** Each document's deletions, by table and decoded. */
  const sentDeletions = async (profile: any) =>
    (await deletionListsOf(profile)).map(decodeDeletions);

  const decodeDeletions = (deletes: { [table: string]: string[] }) =>
    Object.fromEntries(
      Object.entries(deletes).map(([table, ids]) => [
        table,
        ids.map(decodeURIComponent),
      ]),
    );

  const DOOMED_LISTS = [0, 1, 2].map(listId);
  const DOOMED_ENTRIES = entryIds(3);
  const HOLDS_TWO = { deletionsDocIds: 2 };

  /** Has to send a row and 3 deletions in each table. */
  async function phoneWithDeletions(profile: any) {
    const phone = openDatabase();
    for (const id of DOOMED_LISTS) {
      await createList(phone, id);
    }
    await createEntries(phone, DOOMED_ENTRIES);
    await syncMelonFire(phone, profile);
    await deleteLists(phone, DOOMED_LISTS);
    await deleteEntries(phone, DOOMED_ENTRIES);
    await createEntries(phone, [KEPT]);
    return phone;
  }

  test.each([
    ["ids", HOLDS_TWO],
    ["bytes", { deletionsDocBytes: 200 }],
  ])("of a transaction may take several documents (%s)", async (_, limits) => {
    const profile = newProfile();
    const phone = await phoneWithDeletions(profile);

    const { push } = await syncWith(limits)(phone, profile);
    expect(push).toMatchObject({
      path: "transaction",
      rows: 7,
      deletionsLeft: 0,
    });
    const sent = await sentDeletions(profile);
    expect(sent.length).toBe(3);
    expect(sent.flatMap(({ entries = [] }) => entries).sort()).toEqual(
      DOOMED_ENTRIES,
    );
    expect(sent.flatMap(({ lists = [] }) => lists).sort()).toEqual(
      DOOMED_LISTS,
    );
    await expectBackedUp(phone, profile);
    for (const [, restoringSync] of SYNC_VERSIONS) {
      expect(await restore(restoringSync, profile)).toEqual(
        await contents(phone),
      );
    }
  });

  test.each([
    [["entries", "lists"], "entries"],
    [["lists"], "lists"],
    [["a table without changes", "entries", "entries"], "entries"],
  ])(
    "that don't fit a batch go with the next push (%j first)",
    async (deletionOrder, first) => {
      const profile = newProfile();
      const phone = await phoneWithDeletions(profile);
      const sync = syncWith({ ...HOLDS_TWO, transactionRows: 0 });
      const doomed = { entries: DOOMED_ENTRIES, lists: DOOMED_LISTS };
      const firstIds = doomed[first];
      const lastIds = doomed[first === "lists" ? "entries" : "lists"];
      const pushNext = () => sync(phone, profile, { deletionOrder });

      const asked = await sync(phone, profile, {
        deletionOrder,
        shouldPush: () => false,
      });
      expect(asked.push).toMatchObject({ rows: 3, deletionsLeft: 4 });
      expect((await pushNext()).push).toMatchObject({
        path: "staged",
        rows: 3, // The new row too
        deletionsLeft: 4,
      });
      expect(await unsyncedIds(phone)).toEqual(
        [...firstIds.slice(2), ...lastIds].sort(),
      );

      expect((await pushNext()).push).toMatchObject({
        rows: 2,
        deletionsLeft: 2,
      });
      expect(await unsyncedIds(phone)).toEqual(lastIds.slice(1));
      expect((await syncMelonFire(phone, profile)).push).toMatchObject({
        path: "transaction",
        rows: 2,
        deletionsLeft: 0,
      });
      await expectBackedUp(phone, profile);
      expect(await entryIdsIn(phone)).toEqual([KEPT]);
    },
  );

  test("fill a batch up to nearly 1 MiB, and the rest follows", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const kept = entryIds(1, "kept ");
    const doomed = entryIds(9000, "x".repeat(70));
    await createEntries(phone, [...kept, ...doomed]);
    await deleteEntries(phone, doomed);

    const { push } = await syncMelonFire(phone, profile);
    expect(push).toMatchObject({ path: "staged", deferred: false });
    expect(push.bytes).toBeLessThan(901 * KIB);
    expect(push.bytes).toBeGreaterThan(899 * KIB);
    expect(push.deletionsLeft).toBeGreaterThan(0);
    expect(push.rows + push.deletionsLeft).toBe(1 + doomed.length);
    expect((await unsyncedIds(phone)).length).toBe(push.deletionsLeft);

    const { push: next } = await syncMelonFire(phone, profile);
    expect(next).toMatchObject({ rows: push.deletionsLeft, deletionsLeft: 0 });
    await expectBackedUp(phone, profile);
    expect(await entryIdsIn(phone)).toEqual(kept);
  });
});
