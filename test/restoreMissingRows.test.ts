import {
  afterAll,
  afterEach,
  beforeEach,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import { Database } from "@nozbe/watermelondb";
import { syncMelonFire as syncMelonFire4 } from "melon-fire-4.0.3";
import {
  getReadState,
  restoreMissingRows,
  ServerBehindError,
  syncMelonFire,
} from "../index";
import {
  beforeEachRead,
  contents,
  countReads,
  createEntries,
  deleteEntries,
  entryId,
  entryIdsIn,
  entryRow,
  killDatabase,
  listId,
  loseEntries,
  newProfile,
  openDatabase,
  positionOf,
  profileFrom,
  serverDocuments,
  setPosition,
  temporaryDatabaseFile,
  unsyncedIds,
  writeRevision,
} from "./helpers";
import { closeClients, openClient } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

const HELD = entryId("held");
const LOST = entryId("lost");
const EDITED = entryId("edited");
const DELETED = entryId("deleted");
const NEW = entryId("new");
const LIST = { id: listId(0), title: "List" };

let profile: any;

beforeEach(async () => {
  profile = newProfile();
  await writeRevision(profile, 1, {
    lists: [LIST],
    entries: [HELD, LOST, EDITED, DELETED].map(id => entryRow(id)),
  });
  await writeRevision(profile, 2, {});
});
afterEach(() => {
  jest.restoreAllMocks();
});
afterAll(closeClients);

/** Has pulled up to revision 2 with melon-fire 4, but lacks LOST. */
async function phoneWithGap(file?: string) {
  const phone = openDatabase(file);
  await syncMelonFire4(phone, profile);
  await loseEntries(phone, [LOST]);
  expect(await positionOf(phone)).toBe(3);
  expect(await getReadState(phone)).toBe("unverified");
  return phone;
}

const yes = () => jest.fn((_missing: object) => true);
const no = () => jest.fn((_missing: object) => false);

const entriesById = async (database: Database) =>
  Object.fromEntries(
    (await contents(database)).entries.map(entry => [entry.id, entry]),
  );

test("adds what's missing, as synced, and pushes nothing", async () => {
  const phone = await phoneWithGap();
  await createEntries(phone, [entryId("unsent")]);
  const documents = await serverDocuments(profile);
  const shouldAdd = yes();

  expect(await restoreMissingRows(phone, profile, { shouldAdd })).toEqual({
    added: true,
    missingRows: 1,
    pulledRows: 0,
  });
  expect(shouldAdd.mock.calls).toEqual([[{ entries: [entryRow(LOST)] }]]);
  expect((await entriesById(phone))[LOST]).toEqual(entryRow(LOST));
  expect(await unsyncedIds(phone)).toEqual([entryId("unsent")]);
  expect(await serverDocuments(profile)).toEqual(documents);
  expect(await positionOf(phone)).toBe(3);
  expect(await getReadState(phone)).toBe("complete");
});

test("fills an empty database that has a position", async () => {
  const phone = await phoneWithGap();
  await loseEntries(phone, [HELD, EDITED, DELETED]);

  await restoreMissingRows(phone, profile, { shouldAdd: yes() });
  expect(await contents(phone)).toEqual({
    lists: [LIST],
    entries: [DELETED, EDITED, HELD, LOST].map(id => entryRow(id)),
  });
});

describe("with changes since the last pull", () => {
  /** Another device's edits and deletions, right at the phone's position. */
  const pushFromOtherDevice = () =>
    writeRevision(profile, 3, {
      entries: [entryRow(EDITED, { title: "Edited" }), entryRow(NEW)],
      deletes: { entries: [DELETED] },
    });

  test("pulls those too", async () => {
    const phone = await phoneWithGap();
    await pushFromOtherDevice();

    expect(
      await restoreMissingRows(phone, profile, { shouldAdd: yes() }),
    ).toEqual({ added: true, missingRows: 1, pulledRows: 3 });
    expect((await contents(phone)).entries).toEqual([
      entryRow(EDITED, { title: "Edited" }),
      entryRow(HELD),
      entryRow(LOST),
      entryRow(NEW),
    ]);
    expect(await unsyncedIds(phone)).toEqual([]);
    expect(await positionOf(phone)).toBe(4);
    expect(await getReadState(phone)).toBe("complete");
  });

  test("pulls only those if the missing rows aren't wanted", async () => {
    const phone = await phoneWithGap();
    await pushFromOtherDevice();
    const shouldAdd = no();

    expect(await restoreMissingRows(phone, profile, { shouldAdd })).toEqual({
      added: false,
      missingRows: 1,
      pulledRows: 3,
    });
    expect(shouldAdd).toHaveBeenCalledTimes(1);
    expect((await contents(phone)).entries).toEqual([
      entryRow(EDITED, { title: "Edited" }),
      entryRow(HELD),
      entryRow(NEW),
    ]);
    expect(await positionOf(phone)).toBe(4);
    expect(await getReadState(phone)).toBe("unverified");

    // It can be asked again
    await restoreMissingRows(phone, profile, { shouldAdd: yes() });
    expect(await entryIdsIn(phone)).toContain(LOST);
    expect(await getReadState(phone)).toBe("complete");
  });

  test("keeps a row that was added again here", async () => {
    const phone = await phoneWithGap();
    await pushFromOtherDevice();
    await loseEntries(phone, [DELETED]);
    await createEntries(phone, [DELETED], listId("new"));

    await restoreMissingRows(phone, profile, { shouldAdd: no() });
    expect((await entriesById(phone))[DELETED].list_id).toBe(listId("new"));
  });
});

test("doesn't touch rows the phone holds because of older revisions", async () => {
  const phone = await phoneWithGap();
  await setPosition(phone, EDITED, 77);
  const before = await entriesById(phone);
  // None of this can be pulled anymore: it's below the phone's position
  await writeRevision(profile, 1, {
    entries: [HELD, LOST, EDITED].map(id => entryRow(id, { title: "Other" })),
  });
  await writeRevision(profile, 2, { deletes: { entries: [DELETED] } });
  const shouldAdd = yes();

  await restoreMissingRows(phone, profile, { shouldAdd });
  expect(shouldAdd.mock.calls).toEqual([
    [{ entries: [entryRow(LOST, { title: "Other" })] }],
  ]);
  expect(await entriesById(phone)).toEqual({
    ...before,
    [LOST]: entryRow(LOST, { title: "Other" }),
  });
  expect(await unsyncedIds(phone)).toEqual([EDITED]);
});

test("doesn't offer rows that were deleted later", async () => {
  const phone = await phoneWithGap();
  await writeRevision(profile, 2, { deletes: { entries: [LOST] } });
  const shouldAdd = yes();

  await restoreMissingRows(phone, profile, { shouldAdd });
  expect(shouldAdd).not.toHaveBeenCalled();
  expect(await entryIdsIn(phone)).not.toContain(LOST);
});

test("doesn't offer rows whose deletion the phone hasn't sent yet", async () => {
  const phone = await phoneWithGap();
  await deleteEntries(phone, [DELETED]);
  const shouldAdd = yes();

  await restoreMissingRows(phone, profile, { shouldAdd });
  expect(shouldAdd.mock.calls).toEqual([[{ entries: [entryRow(LOST)] }]]);
  expect(await entryIdsIn(phone)).not.toContain(DELETED);
  expect(await unsyncedIds(phone)).toEqual([DELETED]);
});

test("keeps a row that was added while shouldAdd was thinking", async () => {
  const phone = await phoneWithGap();

  await restoreMissingRows(phone, profile, {
    shouldAdd: async () => {
      await createEntries(phone, [LOST], listId("new"));
      return true;
    },
  });
  expect((await entriesById(phone))[LOST].list_id).toBe(listId("new"));
  expect(await unsyncedIds(phone)).toEqual([LOST]);
});

test("asks nothing if nothing is missing", async () => {
  const phone = openDatabase();
  await syncMelonFire4(phone, profile);
  expect(await getReadState(phone)).toBe("unverified");
  const shouldAdd = no();

  expect(await restoreMissingRows(phone, profile, { shouldAdd })).toEqual({
    added: false,
    missingRows: 0,
    pulledRows: 0,
  });
  expect(shouldAdd).not.toHaveBeenCalled();
  expect(await getReadState(phone)).toBe("complete");
});

test("is a plain first pull without a position", async () => {
  const phone = openDatabase();
  const shouldAdd = no();

  expect(await restoreMissingRows(phone, profile, { shouldAdd })).toEqual({
    added: false,
    missingRows: 0,
    pulledRows: 5,
  });
  expect(shouldAdd).not.toHaveBeenCalled();
  expect((await contents(phone)).entries.length).toBe(4);
  expect(await positionOf(phone)).toBe(3);
  expect(await getReadState(phone)).toBe("complete");
});

test("completes on a brand-new account, which has no document yet", async () => {
  const account = newProfile();
  const phone = openDatabase();
  const shouldAdd = no();
  const nothing = { added: false, missingRows: 0, pulledRows: 0 };

  expect(await restoreMissingRows(phone, account, { shouldAdd })).toEqual(
    nothing,
  );
  expect(await getReadState(phone)).toBe("complete");
  expect(await positionOf(phone)).toBe(1);

  // Now with a position, but still without a document
  expect(await restoreMissingRows(phone, account, { shouldAdd })).toEqual(
    nothing,
  );
  expect(shouldAdd).not.toHaveBeenCalled();
  expect((await account.get()).exists()).toBe(false);
});

describe("changes nothing", () => {
  async function expectUnchanged(
    phone: Database,
    before: Awaited<ReturnType<typeof contents>>,
  ) {
    expect(await contents(phone)).toEqual(before);
    expect(await positionOf(phone)).toBe(3);
    expect(await getReadState(phone)).toBe("unverified");
  }

  test("if the connection is lost, whatever it was reading", async () => {
    const complete = await phoneWithGap();
    const reads = await countReads(() =>
      restoreMissingRows(complete, profile, { shouldAdd: yes() }),
    );
    expect(reads).toBe(1 + 3 + 1);

    for (let failing = 1; failing <= reads; failing++) {
      const phone = await phoneWithGap();
      const before = await contents(phone);
      const client = openClient();
      const shouldAdd = yes();
      beforeEachRead(n => n === failing && client.disableNetwork());

      await expect(
        restoreMissingRows(phone, profileFrom(client, profile.path), {
          shouldAdd,
        }),
      ).rejects.toMatchObject({ code: "firestore/unavailable" });
      jest.restoreAllMocks();
      expect(shouldAdd).not.toHaveBeenCalled();
      await expectUnchanged(phone, before);
    }
  });

  test("if shouldAdd fails", async () => {
    const phone = await phoneWithGap();
    const before = await contents(phone);

    await expect(
      restoreMissingRows(phone, profile, {
        shouldAdd: () => Promise.reject(Error("Nobody answered")),
      }),
    ).rejects.toThrow("Nobody answered");
    await expectUnchanged(phone, before);
  });

  test("if the backup is behind the phone", async () => {
    const phone = await phoneWithGap();
    const before = await contents(phone);
    await profile.update({ melonLatestRevision: 1 });

    await expect(
      restoreMissingRows(phone, profile, { shouldAdd: yes() }),
    ).rejects.toBeInstanceOf(ServerBehindError);
    await expectUnchanged(phone, before);
  });

  test("if the app is killed between reading and writing", async () => {
    const file = temporaryDatabaseFile();
    const phone = await phoneWithGap(file);
    const before = await contents(phone);
    const { adapter } = phone;
    const batch = adapter.batch.bind(adapter);
    // The first thing written is the rows
    jest.spyOn(adapter, "batch").mockImplementation(operations => {
      killDatabase(phone);
      return batch(operations);
    });

    await expect(
      restoreMissingRows(phone, profile, { shouldAdd: yes() }),
    ).rejects.toThrow();
    await expectUnchanged(openDatabase(file), before);
  });
});

test("the read state tells who has read what", async () => {
  const phone = openDatabase();
  expect(await getReadState(phone)).toBe("never");
  await syncMelonFire4(phone, profile);
  expect(await getReadState(phone)).toBe("unverified");
  await syncMelonFire(phone, profile); // Reads only what's new
  expect(await getReadState(phone)).toBe("unverified");
  await restoreMissingRows(phone, profile, { shouldAdd: yes() });
  expect(await getReadState(phone)).toBe("complete");

  // The pull counts even if the push after it fails
  const tablet = openDatabase();
  await createEntries(tablet, [NEW]);
  jest
    .spyOn(profile.firestore, "runTransaction")
    .mockImplementation(() => Promise.reject(Error("The push failed")));
  await expect(syncMelonFire(tablet, profile)).rejects.toThrow(
    "The push failed",
  );
  expect(await getReadState(tablet)).toBe("complete");
});
