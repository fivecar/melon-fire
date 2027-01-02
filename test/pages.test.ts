/** Reading a backup in pages: what's in more than one query's answer. */
import {
  afterAll,
  afterEach,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import * as firestore from "@react-native-firebase/firestore";
import { syncMelonFire } from "../index";
import {
  beforeEachRead,
  contents,
  deleteEntries,
  entryIds,
  entryIdsIn,
  entryRow,
  listId,
  moveEntries,
  newProfile,
  openDatabase,
  positionOf,
  profileFrom,
  restore,
  writeRevision,
  writeRows,
} from "./helpers";
import { closeClients, openClient } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

afterEach(() => {
  jest.restoreAllMocks();
});
afterAll(closeClients);

const FIRST_PAGE = 100;
const LARGE_NOTE = "x".repeat(40_000);

const rowsNamed = (count: number, prefix: string, columns: object = {}) =>
  entryIds(count, prefix).map(id => entryRow(id, columns));

/** In the order of contents(). */
const sorted = (rows: any[]) =>
  [...rows].sort((a, b) => (a.id < b.id ? -1 : 1));

/** A backup of one revision, in a batch or not, as any version writes it. */
async function newBackup(
  rows: { entries: any[]; lists?: any[] },
  staged = false,
) {
  const profile = newProfile();
  await writeRows(await writeRevision(profile, 1, { staged }), 1, rows);
  return profile;
}

/** The sizes of the pages that `work` asks for, in order. */
async function pageSizes(work: () => Promise<unknown>) {
  const limit = jest.spyOn(firestore, "limit");
  await work();
  const sizes = limit.mock.calls.map(([size]) => size);
  limit.mockRestore();
  return sizes;
}

describe("a restore in pages", () => {
  test.each([false, true])(
    "brings every row, however many fill a page (in a batch: %s)",
    async staged => {
      for (const count of [0, 99, 100, 101, 250]) {
        const entries = rowsNamed(count, "");
        const profile = await newBackup({ entries }, staged);

        expect((await restore(syncMelonFire, profile)).entries).toEqual(
          sorted(entries),
        );
      }
    },
  );

  test("goes on from one revision to the next within a page", async () => {
    const profile = newProfile();
    const entries: any[] = [];
    for (let revision = 1; revision <= 5; revision++) {
      const rows = rowsNamed(45, `r${revision}-`);
      await writeRevision(profile, revision, { entries: rows });
      entries.push(...rows);
    }

    expect((await restore(syncMelonFire, profile)).entries).toEqual(
      sorted(entries),
    );
  });

  test("asks for as many rows as make up 16 MiB", async () => {
    const entries = rowsNamed(600, "", { note: LARGE_NOTE });
    const profile = await newBackup({ entries }, true);

    const sizes = await pageSizes(async () =>
      expect((await restore(syncMelonFire, profile)).entries).toEqual(
        sorted(entries),
      ),
    );

    const [largest] = [...sizes].sort((a, b) => b - a);
    expect(largest).toBeGreaterThan(400);
    expect(largest).toBeLessThan(420); // 16 MiB / 40,000 bytes
  });

  test("goes by the average if rows differ in size", async () => {
    const entries = entryIds(150).map((id, i) =>
      entryRow(id, { note: i % 2 ? LARGE_NOTE + LARGE_NOTE : "small" }),
    );
    const profile = await newBackup({ entries });

    const sizes = await pageSizes(() => restore(syncMelonFire, profile));

    expect(Math.max(...sizes)).toBeGreaterThan(380);
    expect(Math.max(...sizes)).toBeLessThan(440);
  });

  test("lets a page grow tenfold at most", async () => {
    const profile = await newBackup({ entries: rowsNamed(150, "") });

    const sizes = await pageSizes(() => restore(syncMelonFire, profile));

    expect(Math.max(...sizes)).toBe(10 * FIRST_PAGE);
  });

  test("reads what follows the first pages one table after the other", async () => {
    const profile = await newBackup({
      entries: rowsNamed(150, ""),
      lists: entryIds(150, "list").map(id => ({ id, title: id })),
    });
    const { getDocsFromServer } = firestore;
    let open = 0;
    const openAtOnce: number[] = [];
    const paged = new Set<any>();
    const { startAfter } = firestore;
    jest
      .spyOn(firestore as any, "startAfter")
      .mockImplementation((snap: any) => (q: any) => {
        const next = (startAfter as any)(snap)(q);
        const limited = next.limit.bind(next);
        next.limit = (n: number) => {
          const page = limited(n);
          paged.add(page);
          return page;
        };
        return next;
      });
    jest
      .spyOn(firestore as any, "getDocsFromServer")
      .mockImplementation(async (q: any) => {
        if (!paged.has(q)) {
          return getDocsFromServer(q);
        }
        openAtOnce.push(++open);
        try {
          return await getDocsFromServer(q);
        } finally {
          open--;
        }
      });

    const { lists, entries } = await restore(syncMelonFire, profile);

    expect([lists.length, entries.length]).toEqual([150, 150]);
    expect(openAtOnce).toEqual([1, 1]);
  });
});

describe("between two pages", () => {
  const IDS = entryIds(250).sort();
  const READS_BEFORE_PAGE_2 = 4; // The profile, both tables, the deletions

  /** What a new phone has if `interfere` runs on another one before page 2. */
  async function restoreWhile(interfere: (database: any) => Promise<unknown>) {
    const profile = await newBackup({ entries: IDS.map(id => entryRow(id)) });
    const otherProfile = profileFrom(openClient(), profile.path);
    const other = openDatabase();
    await syncMelonFire(other, otherProfile);
    const phone = openDatabase();
    let interfered = false;
    beforeEachRead(async n => {
      if (n === READS_BEFORE_PAGE_2 + 1 && !interfered) {
        interfered = true;
        await interfere(other);
        await syncMelonFire(other, otherProfile);
      }
    });

    await syncMelonFire(phone, profile);

    expect(interfered).toBe(true);
    jest.restoreAllMocks();
    return { phone, other };
  }

  // The first and the last are on different pages
  const TOUCHED = [IDS[0], IDS[99], IDS[100], IDS[249]];

  test("another device can change rows", async () => {
    const { phone, other } = await restoreWhile(database =>
      moveEntries(database, TOUCHED, listId("new")),
    );

    const { entries } = await contents(phone);
    expect(entries).toEqual((await contents(other)).entries);
    expect(entries).toHaveLength(IDS.length);
    expect(
      entries.filter(entry => entry.list_id === listId("new")),
    ).toHaveLength(TOUCHED.length);
  });

  test("another device can delete rows", async () => {
    const { phone } = await restoreWhile(database =>
      deleteEntries(database, TOUCHED),
    );

    expect(await entryIdsIn(phone)).toEqual(
      IDS.filter(id => !TOUCHED.includes(id)),
    );
  });

  test("a lost connection leaves nothing behind", async () => {
    const entries = IDS.map(id => entryRow(id));
    const { path } = await newBackup({ entries });
    const client = openClient();
    const profile = profileFrom(client, path);
    const phone = openDatabase();
    beforeEachRead(async n => {
      if (n === READS_BEFORE_PAGE_2 + 1) {
        await client.disableNetwork();
      }
    });

    await expect(syncMelonFire(phone, profile)).rejects.toMatchObject({
      code: "firestore/unavailable",
    });
    expect(await contents(phone)).toEqual({ lists: [], entries: [] });
    expect(await positionOf(phone)).toBeNull();

    jest.restoreAllMocks();
    await client.enableNetwork();
    await syncMelonFire(phone, profile);
    expect((await contents(phone)).entries).toEqual(sorted(entries));
  });
});
