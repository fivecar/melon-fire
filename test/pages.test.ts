/** Reading a batch in pages. */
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

const FIRST_PAGE = 16;
const TWO_PAGES = FIRST_PAGE + 10 * FIRST_PAGE;
const PAGE_BYTES = 32 * 1024 * 1024;
const LARGE_NOTE = "x".repeat(40_000);

const rowsNamed = (count: number, prefix: string, columns: object = {}) =>
  entryIds(count, prefix).map(id => entryRow(id, columns));

/** In the order of contents(). */
const sorted = (rows: any[]) =>
  [...rows].sort((a, b) => (a.id < b.id ? -1 : 1));

/** A backup of one batch, as any version writes it. */
async function newBackup(rows: { entries: any[]; lists?: any[] }) {
  const profile = newProfile();
  await writeRows(await writeRevision(profile, 1, { staged: true }), 1, rows);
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

describe("a batch in pages", () => {
  test("brings every row, however many fill a page", async () => {
    for (const count of [0, 15, 16, 17, 250]) {
      const entries = rowsNamed(count, "");
      const profile = await newBackup({ entries });

      expect((await restore(syncMelonFire, profile)).entries).toEqual(
        sorted(entries),
      );
    }
  });

  test("grows tenfold at most, up to 10,000 rows", async () => {
    const entries = rowsNamed(1800, "");
    const profile = await newBackup({ entries });

    const sizes = await pageSizes(async () =>
      expect((await restore(syncMelonFire, profile)).entries).toEqual(
        sorted(entries),
      ),
    );

    // The first page of each table, and the three after it
    expect(sizes).toEqual([FIRST_PAGE, FIRST_PAGE, 160, 1600, 10_000]);
  });

  test("asks for as many rows as make up 32 MiB", async () => {
    const entries = rowsNamed(TWO_PAGES, "", { note: LARGE_NOTE });
    const profile = await newBackup({ entries });

    const sizes = await pageSizes(() => restore(syncMelonFire, profile));

    const rows = sizes[3] / (PAGE_BYTES / LARGE_NOTE.length);
    expect(rows).toBeGreaterThan(0.95);
    expect(rows).toBeLessThanOrEqual(1);
  });

  test("counts bytes, not characters", async () => {
    const note = "語".repeat(LARGE_NOTE.length / 4);
    const entries = rowsNamed(TWO_PAGES, "", { note });
    const profile = await newBackup({ entries });

    const sizes = await pageSizes(() => restore(syncMelonFire, profile));

    const rows = sizes[3] / (PAGE_BYTES / (3 * note.length));
    expect(rows).toBeGreaterThan(0.95);
    expect(rows).toBeLessThanOrEqual(1);
  });

  test("goes by the average if rows differ in size", async () => {
    const entries = entryIds(TWO_PAGES).map((id, i) =>
      entryRow(id, { note: i % 2 ? LARGE_NOTE + LARGE_NOTE : "small" }),
    );
    const profile = await newBackup({ entries });

    const sizes = await pageSizes(() => restore(syncMelonFire, profile));

    const rows = sizes[3] / (PAGE_BYTES / LARGE_NOTE.length);
    // A sample, so it isn't exact
    expect(rows).toBeGreaterThan(0.8);
    expect(rows).toBeLessThan(1.25);
  });

  test("remembers the size for the next batch", async () => {
    const profile = newProfile();
    const batches = [rowsNamed(300, "a"), rowsNamed(300, "b")];
    const lists = [{ id: listId(0), title: "The only one" }];
    for (const revision of [1, 2]) {
      const entries = batches[revision - 1];
      await writeRevision(profile, revision, { lists, entries, staged: true });
    }

    const sizes = await pageSizes(async () =>
      expect((await restore(syncMelonFire, profile)).entries).toEqual(
        sorted(batches.flat()),
      ),
    );

    // The last page of the first batch had 124 rows, and both tables share ten
    // times as many. The table with one row still gets a whole first page.
    expect(sizes).toEqual([FIRST_PAGE, FIRST_PAGE, 160, 1600, FIRST_PAGE, 620]);
  });

  test("leaves what was pushed outside of a batch in one query", async () => {
    const profile = newProfile();
    const entries = rowsNamed(250, "");
    await writeRevision(profile, 1, { entries });

    const sizes = await pageSizes(async () =>
      expect((await restore(syncMelonFire, profile)).entries).toEqual(
        sorted(entries),
      ),
    );

    expect(sizes).toEqual([]);
  });

  test("reads what follows the first pages one table after the other", async () => {
    const profile = await newBackup({
      entries: rowsNamed(50, ""),
      lists: entryIds(50, "list").map(id => ({ id, title: id })),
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

    expect([lists.length, entries.length]).toEqual([50, 50]);
    expect(openAtOnce).toEqual([1, 1]);
  });
});

describe("between two pages", () => {
  const IDS = entryIds(250).sort();
  const READS_BEFORE_PAGE_2 = 4; // The profile, the batch, both tables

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
  const TOUCHED = [IDS[0], IDS[15], IDS[16], IDS[249]];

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
