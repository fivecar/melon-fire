/** Backups that this version shares with the published ones. */
import {
  afterAll,
  afterEach,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import { Database } from "@nozbe/watermelondb";
import { syncMelonFire as syncMelonFire3 } from "melon-fire-3.0.1";
import { syncMelonFire as syncMelonFire4 } from "melon-fire-4.0.3";
import { syncMelonFire } from "../index";
import {
  aroundEachTransaction,
  contents,
  createEntries,
  createList,
  deleteEntries,
  deleteLists,
  entryId,
  entryIds,
  entryIdsIn,
  listId,
  newProfile,
  openDatabase,
  positionOf,
  profileFrom,
  restore,
  setPosition,
  Sync,
  SYNC_VERSIONS,
  syncWith,
  unsyncedIds,
} from "./helpers";
import { closeClients, openClient } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

afterEach(() => {
  jest.restoreAllMocks();
});
afterAll(closeClients);

const PUBLISHED: Array<[name: string, sync: Sync]> = [
  ["3.0.1", syncMelonFire3 as Sync],
  ["4.0.3", syncMelonFire4 as Sync],
];
const PUBLISHED_STAGED_ROWS = 500; // From so many on, they stage a push

const viaTransaction = syncMelonFire;
const viaStaging = syncWith({ transactionRows: 0, stagingGroupRows: 3 });

async function expectRestoredByAll(profile: any, expected: object) {
  for (const [, sync] of SYNC_VERSIONS) {
    expect(await restore(sync, profile)).toEqual(expected);
  }
}

describe("every version restores", () => {
  test.each([
    ["a transaction", viaTransaction],
    ["a staged push", viaStaging],
  ])("%s of this one", async (_, sync) => {
    const profile = newProfile();
    const phone = openDatabase();
    await createList(phone, listId(0));
    await createEntries(phone, entryIds(8));
    await sync(phone, profile);
    await expectRestoredByAll(profile, await contents(phone));
  });

  test.each([
    ["listed in several documents", syncWith({ deletionsDocIds: 2 })],
    ["in a batch", viaStaging],
  ])("deletions %s, whose old copies are still there", async (_, sync) => {
    const profile = newProfile();
    const phone = openDatabase();
    await createList(phone, listId(0));
    await createList(phone, listId(1));
    await createEntries(phone, entryIds(8));
    await viaTransaction(phone, profile);
    await setPosition(phone, entryId(1), 100);
    await setPosition(phone, entryId(7), 100);
    await viaStaging(phone, profile);
    await deleteEntries(phone, entryIds(5));
    await deleteLists(phone, [listId(1)]);
    await sync(phone, profile);

    const inCollection = await profile.collection("entries").get();
    expect(inCollection.docs.length).toBe(8);
    expect(await entryIdsIn(phone)).toEqual(entryIds(8).slice(5));
    await expectRestoredByAll(profile, await contents(phone));
  });

  test("a mix over many revisions", async () => {
    const profile = newProfile();
    const phone = openDatabase();
    const followers = SYNC_VERSIONS.map(([, sync]) => ({
      sync,
      database: openDatabase(),
    }));
    for (let round = 0; round < 8; round++) {
      await createEntries(phone, entryIds(4, `round ${round} `));
      await setPosition(phone, entryId("round 0 0"), 100 + round);
      if (round) {
        await setPosition(phone, entryId(`round ${round - 1} 1`), 500);
        await deleteEntries(phone, [entryId(`round ${round - 1} 2`)]);
      }
      const isStaged = round % 3 !== 0;
      await (isStaged ? viaStaging : viaTransaction)(phone, profile);
      // Devices of all versions that sync now and then
      const { sync, database } = followers[round % followers.length];
      await sync(database, profile);
    }

    const { melonBatchTokens } = (await profile.get()).data();
    expect(Object.keys(melonBatchTokens).length).toBe(5);
    await expectRestoredByAll(profile, await contents(phone));
    for (const { sync, database } of followers) {
      await sync(database, profile);
      expect(await contents(database)).toEqual(await contents(phone));
    }
  });
});

describe.each(PUBLISHED)("this version restores", (name, publishedSync) => {
  test(`what ${name} wrote, small and staged`, async () => {
    const profile = newProfile();
    const phone = openDatabase();
    await createList(phone, listId(0));
    await createEntries(phone, entryIds(4));
    await publishedSync(phone, profile);
    await createEntries(phone, entryIds(PUBLISHED_STAGED_ROWS, "bulk "));
    await publishedSync(phone, profile);
    await setPosition(phone, entryId(0), 100);
    await deleteEntries(phone, [entryId(1), entryId("bulk 1")]);
    await publishedSync(phone, profile);

    const { melonBatchTokens } = (await profile.get()).data();
    expect(Object.keys(melonBatchTokens).length).toBeGreaterThan(0);
    expect(await restore(syncMelonFire, profile)).toEqual(
      await contents(phone),
    );

    // The published version never marks a staged push as synced. This one does.
    expect((await unsyncedIds(phone)).length).toBeGreaterThanOrEqual(
      PUBLISHED_STAGED_ROWS - 1,
    );
    await syncMelonFire(phone, profile);
    expect(await unsyncedIds(phone)).toEqual([]);
    await expectRestoredByAll(profile, await contents(phone));
  });
});

/*
Three devices, each with another version, take turns at random. What published
versions are known to get wrong is left out, and nothing else:

1. In what they read at once, a deletion wins over a row that was added again
   later. So a row is only added again once both published devices have read past
   its deletion. A restore by them reads everything at once. It lacks exactly the
   rows that were ever deleted and added again.
2. They never mark staged pushes as synced, and publish them without checking the
   revision. So they never have 500 changes to send. They also count each copy of
   a deleted row, so it's checked that they never staged anything.
*/
describe("three devices of different versions at random", () => {
  const STEPS = 150;
  const total = { staged: 0, lost: 0, interrupted: 0, addedAgain: 0 };
  // To try others: SEED=5,6,7
  const SEEDS = (process.env.SEED ?? "1,2,3,4").split(",").map(Number);

  test.each(SEEDS)("end up with the same rows (SEED=%d)", async seed => {
    const random = randomFrom(seed);
    const below = (limit: number) => Math.floor(random() * limit);
    const pick = <T>(items: T[]) => items[below(items.length)];

    const profile = newProfile(); // melon-fire 3 needs its client
    const current = {
      sync: syncWith({
        transactionRows: 4,
        stagingGroupRows: 2,
        deletionsDocIds: 2,
      }) as Sync,
      profile: profileFrom(openClient(), profile.path),
      database: openDatabase(),
    };
    const published = [
      { sync: syncMelonFire3 as Sync, profile, database: openDatabase() },
      {
        sync: syncMelonFire4 as Sync,
        profile: profileFrom(openClient(), profile.path),
        database: openDatabase(),
      },
    ];
    const devices = [current, ...published];
    type Device = typeof current;

    const deletedAt = new Map<string, number>(); // Latest revision by id
    const addedAgain = new Set<string>();
    const did = { staged: 0, lost: 0, interrupted: 0, addedAgain: 0 };

    // What published versions stage with. This one doesn't use it.
    const stagingByPublished = published.map(device =>
      jest.spyOn(device.profile.firestore, "batch"),
    );
    const sync = (device: Device) =>
      device.sync(device.database, device.profile);

    /** During one transaction, its answer is lost or another device syncs. */
    const syncWithTrouble = async (anyDevice: Device) => {
      const isLost = random() < 0.5; // Published versions weren't made for that
      const device = isLost ? current : anyDevice;
      const other = pick(devices.filter(candidate => candidate !== device));
      const at = device === current ? 1 + below(3) : 1; // They have only one
      const transactions = aroundEachTransaction(
        device.profile,
        async (n, run) => {
          if (n !== at) {
            return run();
          }
          if (isLost) {
            did.lost++;
            await run();
            throw { code: "firestore/unavailable" };
          }
          did.interrupted++;
          await sync(other);
          return run();
        },
      );
      await sync(device);
      transactions.mockRestore();
    };

    /** Deleted everywhere, and the published devices know. */
    const idsToAddAgain = async () => {
      (await deletionsIn(profile)).forEach(({ id, revision }) =>
        deletedAt.set(id, Math.max(revision, deletedAt.get(id) ?? 0)),
      );
      const held = new Set<string>();
      for (const { database } of devices) {
        (await entryIdsIn(database)).forEach(id => held.add(id));
        (await unsyncedIds(database)).forEach(id => held.add(id));
      }
      const positions = await Promise.all(
        published.map(({ database }) => positionOf(database)),
      );
      return Array.from(deletedAt.keys()).filter(
        id =>
          !held.has(id) &&
          positions.every(position => position > deletedAt.get(id)),
      );
    };

    let created = 0;
    const act = async (device: Device) => {
      const { database } = device;
      const ids = await entryIdsIn(database);
      const dice = random();

      if (dice < 0.2 || !ids.length) {
        const count = 1 + below(6);
        await createEntries(
          database,
          Array.from({ length: count }, () => entryId(`new ${created++}`)),
          listId(below(3)),
        );
      } else if (dice < 0.4) {
        await setPosition(database, pick(ids), below(10000));
      } else if (dice < 0.55) {
        const first = below(ids.length);
        await deleteEntries(database, ids.slice(first, first + 1 + below(4)));
      } else if (dice < 0.7) {
        const candidates = await idsToAddAgain();
        if (candidates.length) {
          const id = pick(candidates);
          await createEntries(database, [id], listId("again"));
          addedAgain.add(id);
          did.addedAgain++;
        }
      } else if (dice < 0.85) {
        await sync(device);
      } else {
        await syncWithTrouble(device);
      }
    };

    try {
      for (let step = 0; step < STEPS; step++) {
        await act(pick(devices));
      }
      for (let round = 0; round < 2; round++) {
        for (const device of devices) {
          // Deletions that didn't fit a batch take more than one
          do {
            await sync(device);
          } while ((await unsyncedIds(device.database)).length);
        }
      }

      stagingByPublished.forEach(batch => expect(batch).not.toHaveBeenCalled());
      const expected = await contents(current.database);
      expect(expected.entries.length).toBeGreaterThan(0);
      for (const { database } of published) {
        expect(await contents(database)).toEqual(expected);
      }
      expect(await restore(syncMelonFire, profile)).toEqual(expected);

      const everDeleted = new Set(
        (await deletionsIn(profile)).map(({ id }) => id),
      );
      const readByPublished = {
        ...expected,
        entries: expected.entries.filter(({ id }) => !everDeleted.has(id)),
      };
      for (const [, publishedSync] of PUBLISHED) {
        expect(await restore(publishedSync, profile)).toEqual(readByPublished);
      }

      const { melonBatchTokens = {} } = (await profile.get()).data();
      did.staged = Object.keys(melonBatchTokens).length;
    } catch (err) {
      err.message = `With SEED=${seed}, ${JSON.stringify(did)}: ${err.message}`;
      throw err;
    }
    Object.keys(did).forEach(event => (total[event] += did[event]));
  });

  test("have been through everything that can happen", () => {
    Object.values(total).forEach(count => expect(count).toBeGreaterThan(0));
  });
});

/** mulberry32 */
function randomFrom(seed: number) {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4294967296;
  };
}

/** Every deletion of an entry that's published. */
async function deletionsIn(profile: any) {
  const { melonBatchTokens = {} } = (await profile.get()).data() ?? {};
  const lists = (await profile.collection("melonDeletes").get()).docs.map(
    (snap: any) => snap.data(),
  );
  for (const [revision, token] of Object.entries(melonBatchTokens)) {
    const batch = await profile
      .collection("melonBatches")
      .doc(token as string)
      .get();
    lists.push({ revision: Number(revision), deletes: batch.data().deletes });
  }
  return lists.flatMap(({ revision, deletes }: any) =>
    (deletes.entries ?? []).map((id: string) => ({
      id: decodeURIComponent(id),
      revision,
    })),
  ) as Array<{ id: string; revision: number }>;
}
