/** Two devices that back up at the same moment. */
import { loadFirestoreRules } from "@firebase/rules-unit-testing";
import {
  afterAll,
  afterEach,
  beforeAll,
  describe,
  expect,
  jest,
  test,
} from "@jest/globals";
import { syncMelonFire as syncMelonFire3 } from "melon-fire-3.0.1";
import { syncMelonFire as syncMelonFire4 } from "melon-fire-4.0.3";
import {
  aroundEachTransaction,
  contents,
  createEntries,
  deleteEntries,
  entryIds,
  entryIdsIn,
  loseEntries,
  newProfile,
  openDatabase,
  profileFrom,
  restore,
  setPosition,
  Sync,
  SYNC_VERSIONS,
  syncWith,
  unsyncedIds,
} from "./helpers";
import { closeClients, openClient, PROJECT_ID } from "./rnfbFirestoreMock";

jest.mock("@react-native-firebase/firestore", () =>
  require("./rnfbFirestoreMock"),
);

afterEach(() => {
  jest.restoreAllMocks();
});
afterAll(async () => {
  await loadRules(OPEN); // For the next test file on this project
  await closeClients();
});

const OPEN = "true";

// The rule that a backup's document should have. Published versions switch to a
// staged push without checking that they're still at the right revision.
const GUARDED = `
  unchanged(['melonLatestRevision', 'melonBatchTokens']) ||
  revisionOf(request.resource) == revisionOf(resource) + 1`;

const loadRules = (updateRule: string) =>
  loadFirestoreRules({
    projectId: PROJECT_ID,
    rules: `
      rules_version = '2';
      service cloud.firestore {
        match /databases/{database}/documents {
          function unchanged(fields) {
            return !request.resource.data.diff(resource.data)
              .affectedKeys().hasAny(fields);
          }
          function revisionOf(document) {
            return document.data.get('melonLatestRevision', 0);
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

const SMALL = 3;
const LARGE = 510; // Published versions stage from 500 on
const GROUPS = 2;

const CURRENT = "current source";
const VERSIONS: { [name: string]: Sync } = {
  [CURRENT]: syncWith({ transactionRows: 499, stagingGroupRows: 300 }),
  "3.0.1": syncMelonFire3 as Sync,
  "4.0.3": syncMelonFire4 as Sync,
};

/** Which of a push's transactions makes it visible. */
const lastTransaction = (version: string, size: number) =>
  version === CURRENT && size === LARGE ? GROUPS + 1 : 1;

/**
 * Right before the slow device's push becomes visible, the fast one syncs.
 * Both start from the same backup and have rows to add, one to edit (not the
 * same) and one to delete. Then both sync until they've seen everything.
 */
async function collide(
  [slowVersion, slowSize]: [string, number],
  [fastVersion, fastSize]: [string, number],
) {
  const [slowEdit, fastEdit, slowDeletion, fastDeletion, kept] = entryIds(
    5,
    "old ",
  );
  // melon-fire 3 only works with the default client, which newProfile() uses
  const profile = newProfile();
  const otherProfile = profileFrom(openClient(), profile.path);
  const [slowProfile, fastProfile] =
    fastVersion === "3.0.1" ? [otherProfile, profile] : [profile, otherProfile];
  const [slowSync, fastSync] = [VERSIONS[slowVersion], VERSIONS[fastVersion]];
  const slow = openDatabase();
  const fast = openDatabase();
  const slowRows = entryIds(slowSize, "slow ");
  const fastRows = entryIds(fastSize, "fast ");

  await createEntries(slow, [
    slowEdit,
    fastEdit,
    slowDeletion,
    fastDeletion,
    kept,
  ]);
  await slowSync(slow, slowProfile);
  await fastSync(fast, fastProfile);

  await createEntries(slow, slowRows);
  await setPosition(slow, slowEdit, 100);
  await deleteEntries(slow, [slowDeletion]);
  await createEntries(fast, fastRows);
  await setPosition(fast, fastEdit, 200);
  await deleteEntries(fast, [fastDeletion]);

  const last = lastTransaction(slowVersion, slowSize);
  let collisions = 0;
  aroundEachTransaction(slowProfile, async (n, run) => {
    if (n === last) {
      collisions++;
      await fastSync(fast, fastProfile);
      // Its position is only now past what it pushed: it won't read that again
      await fastSync(fast, fastProfile);
    }
    return run();
  });
  await slowSync(slow, slowProfile);
  jest.restoreAllMocks();
  expect(collisions).toBe(1);

  await fastSync(fast, fastProfile);
  await slowSync(slow, slowProfile);

  const expectedIds = [
    slowEdit,
    fastEdit,
    kept,
    ...slowRows,
    ...fastRows,
  ].sort();
  expect(await entryIdsIn(slow)).toEqual(expectedIds);
  const expected = await contents(slow);
  const positionOfEntry = (id: string) =>
    expected.entries.find(entry => entry.id === id).position;
  expect(positionOfEntry(slowEdit)).toBe(100);
  expect(positionOfEntry(fastEdit)).toBe(200);
  if (slowVersion !== CURRENT && slowSize === LARGE) {
    // A known bug: published versions delete the copies of deleted rows before
    // they publish, and list only deletions of rows that have a copy. Once
    // publishing was refused, the second try lists nothing. So the row is gone
    // from the backup, but other devices never hear of it.
    expect(await entryIdsIn(fast)).toContain(slowDeletion);
    await loseEntries(fast, [slowDeletion]);
  }
  expect(await contents(fast)).toEqual(expected);
  for (const [, sync] of SYNC_VERSIONS) {
    expect(await restore(sync, profile)).toEqual(expected);
  }
  if (slowVersion === CURRENT) {
    expect(await unsyncedIds(slow)).toEqual([]);
  }
  if (fastVersion === CURRENT) {
    expect(await unsyncedIds(fast)).toEqual([]);
  }
}

const SIZES = [
  { slow: SMALL, fast: SMALL },
  { slow: SMALL, fast: LARGE },
  { slow: LARGE, fast: SMALL },
  { slow: LARGE, fast: LARGE },
];

describe("with the rule, nothing is lost", () => {
  beforeAll(() => loadRules(GUARDED));

  describe.each([
    [CURRENT, CURRENT],
    [CURRENT, "3.0.1"],
    ["3.0.1", CURRENT],
    [CURRENT, "4.0.3"],
    ["4.0.3", CURRENT],
  ])("when during a push of %s comes one of %s", (slowVersion, fastVersion) => {
    test.each(SIZES)("($slow rows, then $fast)", async ({ slow, fast }) => {
      await collide([slowVersion, slow], [fastVersion, fast]);
    });
  });
});

describe("without the rule, nothing is lost between current versions", () => {
  beforeAll(() => loadRules(OPEN));

  test.each(SIZES)("($slow rows, then $fast)", async ({ slow, fast }) => {
    await collide([CURRENT, slow], [CURRENT, fast]);
  });

  // Why the rule is needed as long as published versions are in use
  test("but one published version hides another's push", async () => {
    await expect(collide(["4.0.3", LARGE], [CURRENT, SMALL])).rejects.toThrow();
  });
});
