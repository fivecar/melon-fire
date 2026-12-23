import { afterAll, describe, expect, jest, test } from "@jest/globals";
import {
  collection,
  getDoc,
  getDocFromServer,
  getDocsFromServer,
  runTransaction,
} from "@react-native-firebase/firestore";
import {
  contents,
  createEntries,
  createList,
  deleteEntries,
  entryId,
  entryIds,
  killDatabase,
  listId,
  newProfile,
  openDatabase,
  profileFrom,
  restore,
  setPosition,
  SYNC_VERSIONS,
  temporaryDatabaseFile,
  unsyncedIds,
} from "./helpers";
import { closeClients, openClient } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

afterAll(closeClients);

const latestRevision = async (profile: any) =>
  ((await getDoc(profile)).data() as any)?.melonLatestRevision;

describe.each(SYNC_VERSIONS)("a small backup with %s", (_name, sync) => {
  test("is sent once and marked as synced", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await createList(phone, listId(0));
    await createEntries(phone, entryIds(3));
    expect(await unsyncedIds(phone)).toEqual([...entryIds(3), listId(0)]);

    await sync(phone, profile);
    expect(await unsyncedIds(phone)).toEqual([]);
    expect(await latestRevision(profile)).toBe(1);

    await sync(phone, profile);
    expect(await latestRevision(profile)).toBe(1);
  });

  test("is restored on a new device", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await createList(phone, listId(0));
    await createEntries(phone, entryIds(3));
    await sync(phone, profile);

    const restored = await restore(sync, profile);
    expect(restored.lists.map(list => list.id)).toEqual([listId(0)]);
    expect(restored.entries.map(entry => entry.id)).toEqual(entryIds(3));
    expect(restored).toEqual(await contents(phone));
  });

  test("brings edits and deletions to the other device", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const tablet = openDatabase();
    await createEntries(phone, entryIds(3));
    await sync(phone, profile);
    await sync(tablet, profile);

    await setPosition(phone, entryId(0), 1234.5);
    await deleteEntries(phone, [entryId(1)]);
    expect(await unsyncedIds(phone)).toEqual([entryId(0), entryId(1)]);
    await sync(phone, profile);
    await sync(tablet, profile);

    const { entries } = await contents(tablet);
    expect(entries.map(entry => entry.id)).toEqual([entryId(0), entryId(2)]);
    expect(entries[0].position).toBe(1234.5);
    expect(entries).toEqual((await contents(phone)).entries);
    expect(await unsyncedIds(tablet)).toEqual([]);
  });

  test("goes on after the app was killed", async () => {
    const profile = newProfile();
    const file = temporaryDatabaseFile();
    const killed = openDatabase(file);
    await createEntries(killed, entryIds(3));
    await sync(killed, profile);
    await setPosition(killed, entryId(0), 1234.5);
    const before = await contents(killed);
    killDatabase(killed);
    await expect(setPosition(killed, entryId(1), 1)).rejects.toThrow();

    const reopened = openDatabase(file);
    expect(await contents(reopened)).toEqual(before);
    expect(await unsyncedIds(reopened)).toEqual([entryId(0)]);
    await sync(reopened, profile);
    expect(await latestRevision(profile)).toBe(2);
    expect(await restore(sync, profile)).toEqual(before);
  });
});

test("all versions share one backup", async () => {
  const profile = newProfile();
  const devices = SYNC_VERSIONS.map(([name, sync]) => ({
    name,
    sync,
    database: openDatabase(),
  }));

  for (const { name, sync, database } of devices) {
    await createEntries(database, entryIds(2, `from ${name} `));
    await sync(database, profile);
  }
  for (const { sync, database } of devices) {
    await sync(database, profile);
  }

  const [first, ...others] = await Promise.all(
    devices.map(({ database }) => contents(database)),
  );
  expect(first.entries.length).toBe(2 * devices.length);
  others.forEach(other => expect(other).toEqual(first));
});

// Restoring decodes ids that were never encoded, and throws "URI malformed".
// The published versions do the same, so they aren't tested with such ids.
test.failing("restores an id that contains a percent sign", async () => {
  const [[, sync]] = SYNC_VERSIONS;
  const profile = newProfile();
  const phone = openDatabase();
  await createEntries(phone, [entryId("1%")]);
  await sync(phone, profile);

  expect(await restore(sync, profile)).toEqual(await contents(phone));
});

describe("a second client", () => {
  const unavailable = { code: "firestore/unavailable" };

  test("can be offline while the first one works", async () => {
    const [[, sync]] = SYNC_VERSIONS;
    const profile = newProfile();
    const tabletClient = openClient();
    const tabletProfile = profileFrom(tabletClient, profile.path);
    const phone = openDatabase();
    const tablet = openDatabase();
    await createEntries(phone, entryIds(1));
    await sync(phone, profile);
    await sync(tablet, tabletProfile);
    await createEntries(tablet, entryIds(1, "tablet "));

    await tabletClient.disableNetwork();
    await expect(sync(tablet, tabletProfile)).rejects.toMatchObject(
      unavailable,
    );
    expect(await unsyncedIds(tablet)).toEqual(entryIds(1, "tablet "));
    await setPosition(phone, entryId(0), 5);
    await sync(phone, profile);
    expect(await latestRevision(profile)).toBe(2);

    await tabletClient.enableNetwork();
    await sync(tablet, tabletProfile);
    await sync(phone, profile);
    expect(await contents(tablet)).toEqual(await contents(phone));
    expect((await contents(phone)).entries.length).toBe(2);
  });

  test("reaches nothing on the server while offline", async () => {
    const client = openClient();
    const profile = profileFrom(client, newProfile().path);
    await profile.set({ title: "cached" });
    await client.disableNetwork();
    const update = jest.fn(async () => undefined);

    await expect(getDocFromServer(profile)).rejects.toMatchObject(unavailable);
    await expect(
      getDocsFromServer(collection(profile, "entries")),
    ).rejects.toMatchObject(unavailable);
    await expect(
      runTransaction(client, update, { maxAttempts: 2 }),
    ).rejects.toMatchObject(unavailable);
    expect(update).not.toHaveBeenCalled();
  });
});
