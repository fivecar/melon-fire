import { Database } from "@nozbe/watermelondb";
import { synchronize } from "@nozbe/watermelondb/sync";
import { DocumentReference } from "@react-native-firebase/firestore";
import { pullChanges } from "./src/pull";
import { countChanges, pushChanges } from "./src/push";

export async function syncMelonFire(
  database: Database,
  baseDoc: DocumentReference,
) {
  // WatermelonDB docs say to attempt sync twice, because a failure the first
  // time can be resolved by re-pulling and reattempting again.
  try {
    await sync(database, baseDoc);
  } catch (err) {
    // Deliberately not catch errors on this one so that caller can know.
    await sync(database, baseDoc);
  }
}

async function sync(
  database: Database,
  baseDoc: DocumentReference,
) {
  return await synchronize({
    database,
    pullChanges: async params =>
      await pullChanges(Object.keys(database.schema.tables), baseDoc, params),
    pushChanges: async params => await pushChanges(baseDoc, params),
    // The docs worringly say that "some edge cases may not be handled as well."
    // I don't even know what that really means, but we need this flag to be
    // true because we only keep the most recent record/version of each record.
    sendCreatedAsUpdated: true,
  });
}

export const exportsForTesting = {
  pullChanges,
  pushChanges,
  countChanges,
};
