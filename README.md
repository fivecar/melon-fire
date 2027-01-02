# MelonFire: WatermelonDB / Firestore Sync

MelonFire implements the [WatermelonDB sync
protocol](https://nozbe.github.io/WatermelonDB/Advanced/Sync.html) via
[RNFirebase](https://rnfirebase.io/firestore/usage)'s React Native integration
with Firestore. By integrating MelonFire, you can easily back up your
WatermelonDB database with your Firestore instance in the cloud without writing
any code yourself.

## Installation

```
npm install melon-fire
```

or

```
yarn add melon-fire
```

You also need WatermelonDB (0.24 to 0.28) and `@react-native-firebase/firestore`
(26.4.1 or later).

## Usage

```Typescript
import { doc, getFirestore } from "@react-native-firebase/firestore";
import { Database } from "@nozbe/watermelondb";
import { syncMelonFire } from "melon-fire";

async function onSyncButtonPushOrRandomTimer(
  db: Database,
  userId: string,
) {
  const syncDocRef = doc(getFirestore(), "users", userId);
  return await syncMelonFire(db, syncDocRef);
}
```

On a new device, the same call downloads the whole backup.

Use one database per sync doc. MelonFire keeps how far it has read in the
database, so if your app switches to another doc (when somebody else signs in, for
example), open another database along with it.

### Security rules

MelonFire writes to your sync doc and to the collections below it, so people need
access to both. For the example above, with Firebase Auth's `uid` as the `userId`:

```
rules_version = "2";
service cloud.firestore {
  match /databases/{database}/documents {
    match /users/{uid} {
      function isOwner() {
        return request.auth != null && request.auth.uid == uid;
      }
      allow read, create, update: if isOwner();

      // One collection per table, melonDeletes, and melonBatches with a
      // collection per table below each batch
      match /{collection}/{document=**} {
        allow read, create, update: if isOwner();
      }
    }
  }
}
```

This lets people write anything to this doc and below it. If you keep something there
that they mustn't change, such as a role or a plan, give MelonFire a doc of its own.

MelonFire doesn't delete documents since v5, so there's no `delete` here. If some of
your users might still run v4 or older, add it for the collections, and replace the
sync doc's `allow` with the condition from the next section:

```
allow read, create: if isOwner();
allow update: if isOwner() && keepsBackupOrder();
```

### Upgrading to v6.0: breaking changes

- MelonFire writes one more field into your sync doc, `melonSchema`. **If your security
  rules list the fields that may be written, allow it before you ship v6 to anyone**, or
  every push is refused.
- A device whose database schema is older than that of another device that has pushed
  with v6 doesn't push any more until its app is updated. `syncMelonFire` throws an
  `OutdatedSchemaError`. See [Changing your schema](#schema).

What's stored hasn't changed otherwise, and v3 to v6 can share a backup. The first sync
with v6 reads the whole backup on devices that first synced with an older schema than
they have now: earlier versions didn't save what would tell whether they've missed
something. If a document in `melonBatches` is gone, that sync throws a
`BackupDamagedError` and the device doesn't push any more, where v5 went on.

### Upgrading to v5.0: breaking changes

#### <a name="v5-rule"></a>1. Deploy a security rule first

What's stored in Firestore hasn't changed, so v3, v4 and v5 can share a backup,
and there's nothing to migrate. But if any of your users might still run v4 or older, **deploy the following rule
before you ship v5 to anyone**, and keep it for as long as those versions are
around:

```
match /users/{uid} {
  function keepsBackupOrder() {
    let changed = request.resource.data.diff(resource.data).affectedKeys();
    return !changed.hasAny(["melonLatestRevision", "melonBatchTokens"])
      || request.resource.data.melonLatestRevision
        == resource.data.get("melonLatestRevision", 0) + 1;
  }
  allow update: if /* your own conditions && */ keepsBackupOrder();
}
```

It says that an update of your sync doc either leaves MelonFire's revision and its
list of batches alone, or is the next revision.

Rules add up: if any other rule allows the update, this one does nothing. In
version 2 of the rules, `match /{document=**}` inside `match /users/{uid}` also
matches the user's doc itself. For the collections below it, write
`match /{collection}/{document=**}`.

Why it matters: when v4 and older push 500 changes or more, they don't check
whether another device has pushed meanwhile. If one has, both use the same
revision, and that device's changes are hidden from every later pull. In v4 that
often healed by accident, because of a bug that made it send the same rows again
with every large push. v5 sends a row once, so what an old version hides would
stay hidden. With the rule, the old version's push is refused, and it pulls and
tries again.

#### 2. Syncing can fail where it used to go on

- Pulling needs a connection. Earlier versions could take Firestore's empty offline
  cache for an empty backup and never look again. v5 throws, and the next sync
  starts over from where it was. For databases that were synced by an older version,
  there's `restoreMissingRows`.
- `syncMelonFire` throws a `ServerBehindError` when the backup is older than what
  the device has already seen, for example because you reset or deleted it. Earlier
  versions went on and stored only what was new, so a restore had only that. Nothing
  is lost on the device, but it doesn't push until the backup is back: MelonFire has
  no way yet to send everything again. (If other devices have pushed to the new
  backup until it's past this device's position, the device can't notice.)
- `syncMelonFire` throws a `BackupDamagedError` when a document in `melonBatches`
  that it needs is gone. Don't delete documents from `melonBatches` or
  `melonDeletes`, not even old ones: together with your tables' collections, they are
  the backup.

#### 3. Also different

- `syncMelonFire` resolves to a summary of what it did, and takes options (see
  below).
- Documents of rows you've deleted stay in Firestore. MelonFire's list of deletions
  is what keeps them from coming back. If you need them gone, delete them yourself
  along with the whole backup. **If anything else reads MelonFire's collections**, such
  as a web page or a Cloud Function, it now finds deleted rows there. It has to leave
  out what `melonDeletes` and the documents in `melonBatches` list as deleted, unless
  the row has a higher `melonFireRevision`.
- A deletion from another device no longer removes a row that was added on this device
  and hasn't been pushed yet. v4 never marked rows as synced after a push of 500
  changes or more, so on a device that made one, deletions from elsewhere may not
  arrive until its first push with v5, which brings those rows back everywhere.

### Options and results

```Typescript
const summary = await syncMelonFire(db, syncDocRef, {
  // Asked before each upload. Return false to put it off: the rows stay unsent.
  shouldPush: ({ path, rows, bytes }) =>
    path === "transaction" || AppState.currentState === "active",
  // Progress of an upload that's too large for one transaction
  onStaged: (stagedRows, totalRows) => console.log(stagedRows / totalRows),
  // Which deletions to send first if there are too many for one push
  deletionOrder: ["comments", "posts"],
});
// { fullRead, pulledRows, push: { path, deferred, rows, bytes, revision, deletionsLeft }, isSchemaOutdated, retriedAfter }
```

How long an upload that's too large for one transaction takes depends mostly on how
many fields Firestore indexes, which is all of them by default. Per row, expect about
5 ms with 20 fields and 25 ms with 100, so 5,000 rows need between half a minute and
two. If your tables have many columns, you can [exempt
them](https://firebase.google.com/docs/firestore/query-data/index-overview#automatic_index_exemptions)
from indexing: a table's whole collection, except `melonFireRevision`, which MelonFire
queries. With more than about 160 indexed columns, Firestore [may refuse the
upload](https://github.com/fivecar/melon-fire/issues/11) altogether.

If the app is suspended in the middle, nothing is lost, but the next upload starts from
the beginning. That's what `shouldPush` is for.

`restoreMissingRows(db, syncDocRef, { shouldAdd })` reads the whole backup once,
without pushing anything. It passes the rows that this device doesn't have to
`shouldAdd`, and adds them if that returns true. It never overwrites or deletes a
row because of something old. `getReadState(db)` tells you whether that's needed:
it's `"unverified"` if the database was last synced by a version before 5,
`"complete"` once everything has been read, and `"never"` before the first sync.

If `deletionsLeft` is above 0, there were more deletions than fit in one push. The next
sync sends more of them.

### <a name="schema"></a>Changing your schema

When you add a column or a table, some people will have updated your app on one device
and not yet on another. Since v6, MelonFire handles that if you pass your
[migrations](https://watermelondb.dev/docs/Advanced/Migrations) to WatermelonDB's
adapter:

- **A device with an older schema than the backup pulls, but doesn't push.** It would
  empty the new columns of every row it sends. `syncMelonFire` throws an
  `OutdatedSchemaError` if there was something to push. The rows stay unsent, and go
  with the first sync after the app's update. That's what you may want to tell people:

  ```Typescript
  import { OutdatedSchemaError, syncMelonFire } from "melon-fire";

  try {
    await syncMelonFire(db, syncDocRef);
  } catch (err) {
    if (!(err instanceof OutdatedSchemaError)) {
      throw err;
    }
    // "Update the app on this device to go on backing up"
  }
  ```

- **After its update, a device catches up** with what its old schema had no place for:
  the rows of new tables, and the values of new columns that are empty here. That takes
  one sync that reads the whole backup, like the first one on a new device, and only if
  another device has already pushed with a newer schema. If the app is closed before
  it's through, the next sync starts over. Only very large backups take long: about 40
  seconds for 100,000 rows, in the iOS simulator.

What you have to do:

- **Keep the migrations from every version that people may still have.** WatermelonDB
  empties a database that it can't migrate, unsent rows included. So a device for which
  the new version has no migration isn't held back: it pushes as it did before v6, and
  may empty new columns in the backup. And a device that was migrated, but last synced
  before your oldest migration, catches up only with the later ones.
- **Use one numbering for everything that shares a sync doc, and never go back.** A web
  app that counts its schema versions differently, or a release that you've rolled back,
  couldn't push any more.
- **Don't let your app delete rows by itself on an outdated device**, for example to empty
  a trash after each sync. Another device may put them back before the deletion is
  pushed. The summary that `syncMelonFire` resolves to has `isSchemaOutdated` for that.

Good to know:

- Any new schema version holds back the devices that don't have it yet, even if it only
  adds a table. If you release on several stores, or have beta testers, a device may have
  to wait until its update is out.
- If a migration step, or your app at its start, fills a new column with something else
  than `null`, `""`, `0` or `false`, that value stays, and the next change of the row
  pushes it.
- Changes that were held back count as new when they're finally pushed, like those of a
  device that was offline for weeks. They replace what others have changed in the same
  columns since, and deletions win.
- Columns and tables that you add with `unsafeExecuteSql` aren't caught up with, because
  the migration doesn't say what they are.

**Versions before v6 don't look at schema versions.** They push whatever their schema
is, and empty the new columns. So ship v6 some time before you change your schema. If
old versions are still around by then, and you have migrations, you can add this rule
with the number of that first new schema version. It refuses their pushes, but only to
people who have pushed from that schema version or a later one:

```
function knowsSchema() {
  let before = resource.data.get("melonSchema", {});
  let after = request.resource.data;
  return before.get("version", 0) < 7 // <- your number
    || after.get("melonLatestRevision", 0)
      == resource.data.get("melonLatestRevision", 0)
    || after.melonSchema.revision == after.melonLatestRevision;
}
allow update: if isOwner() && keepsBackupOrder() && knowsSchema();
```

That line replaces the sync doc's other `allow update`, including one in
`allow read, create, update`. Rules add up, so if another one allows the update, this one
does nothing. `isOwner()` stands for your own conditions, and `keepsBackupOrder()` is
[the rule from v5](#v5-rule).

An old version's sync then fails with Firestore's `permission-denied` until the app is
updated, and its changes stay on the device. If there are 500 or more, it uploads them
into `melonBatches` at each sync before it's refused, and they stay there: with one sync
per hour, that can be tens of thousands of writes a day for one device.

### Note for Upgraders to v6.1+

The queries for a batch's rows have a `limit` now, from 16 up to 10,000. If your security
rules check `request.query.limit`, allow that under `melonBatches`, or large restores
fail with `permission-denied`. All other queries still have none.

### Note for Upgraders to v2.0+
We now use a named export for `syncMelonFire`, which was needed because `microbundle` doesn't support having both a default export and a named export. So you'll now need to `import { syncMelonFire } from "melon-fire"` instead.

### Notes on Usage

- `userId` doesn't have to literally be a user id. It can be any valid Firestore
  doc ID that you want associated with the backup/sync in Firestore. Similarly,
  your collection doesn't have to be `"users"` — it can be anything you want.
- You pass a `DocumentReference` to MelonFire, which will then write several of
  its own fields into the document (currently: `melonLatestRevision`,
  `melonLatestDate`, `melonBatchTokens`, and `melonSchema`). It'll also create
  a collection under `syncDocRef` for each table in your database, as well as
  collections called `melonDeletes`, where it stores deletions, and `melonBatches`,
  for pushes that are too large for one transaction. If you don't
  mind these fields and collections living in a shared doc with other things
  (e.g. if you want MelonFire's data to be kept in your user's profile doc),
  it's fine; MelonFire won't overwrite your other fields/collections.
- `syncMelonFire` will throw if there are sync errors. Note that, in accordance
  with WatermelonDB's guidance, `syncMelonFire` will actually catch the first
  error it receives and retry sync one time on its own. This, for instance,
  automatically resolves the most common sync issue, which is that another
  writer has updated the cloud records since you last pulled changes. But in
  cases where the first retry fails, `syncMelonFire` will throw. Firestore's own
  errors come through as they are.
- Depending on the size of your DB and your network connection, `syncMelonFire`
  could take a while (especially if, say, you're pulling or pushing a ton of
  changes). You don't necessarily have to await `syncMelonFire` if you're sure
  your app can move on and do other things while sync is processing in the
  background, but that might be a bad idea for most apps because you don't want
  to be modifying the database even while sync is running (since your new
  changes might conflict with what it pulls down from the cloud). But this is
  ultimately up to your judgment — you know your app best.
- If a row was changed on two devices, WatermelonDB merges it column by column, and
  your unsent changes win. A deletion from another device wins over a change that
  hasn't been sent yet.
- A sync that finds nothing new reads your sync doc twice. Otherwise, it also reads the
  rows that are new since the last pull, including those that this device has pushed
  itself, with a minimum of one read per table. A push writes one document per row.
- Don't call `syncMelonFire` again for the same database while it's still running. It
  does no harm, but may upload the same rows twice.
- Please consider MelonFire's [limitations](#limits) before adopting it.

## How It Works

The [WatermelonDB sync
protocol](https://nozbe.github.io/WatermelonDB/Advanced/Sync.html) is actually
non-trivial to implement, especially if you'd like to sync your DB into
Firestore. For example:

1. Timestamps are suggested by the WatermelonDB docs, but they're subtly and
   annoyingly tricky. Have you considered leap seconds?
   Spring-forward/fall-back? Millisecond-level jitter/inconsistency on servers?
   If you get timestamps wrong, your DB backup gets corrupted.
2. Firestore limits how much [one
   transaction](https://firebase.google.com/docs/firestore/quotas) can write:
   about 10 MiB, and fewer rows if they have many indexed fields. How will you
   guarantee atomic write operations when backing up, if you have more edits than
   that since the last write? Existing solutions ignore this, but MelonFire makes
   it possible to keep a consistent backup in Firestore despite this limitation.
3. WatermelonDB requires you to track the difference between creates and
   updates, as well as to maintain lazy deletion records. This makes the
   "obvious" implementation of simply calling `firestore().blah.set()`,
   `firestore().blah.update()`, and `firestore().blah.delete()` incorrect.
4. Reads can be inconsistent if you're not careful to shield against concurrency
   between readers and writers. MelonFire ensures consistent reads without
   succumbing to Firestore's transaction limits.

### Architecture

MelonFire is a client-side library that relies on RNFirebase's Firestore
integration. This means you won't need to push or maintain cloud functions, but
can instead just integrate MelonFire into your app for easy DB sync or backup
into Firestore. MelonFire overcomes the challenges listed above by:

1. using atomically-incremented change counters instead of timestamps. This
   guarantees ordering even if the server changes its mind about what time it
   is. This also makes sync independent of client time.
2. using one Firestore transaction for up to 2,000 changes or 8 MiB, for maximum
   efficiency. But when your changeset is larger than that, MelonFire writes
   your changes into a side doc and a set of collections (one per table); these
   are then atomically integrated into the main backup only when all writes are
   successful, guaranteeing that half-completed large batches never corrupt the
   database.
3. tracking changesets distinctly so that creates remain creates, updates remain
   updates, and deletes are persisted lazily in order for future updates to be
   correct regardless of the number of revisions pulled.
4. implementing an append-only, version-tracked set of records in Firestore that
   shield readers against concurrent writers. A pull isn't done until the revision
   has stood still while it was reading.

Though MelonFire's architecture allows it to maintain consistency despite
Firestore's transaction limits, note that a consequence is that large batch writes
are stored in Firestore without merging with past or future records. At the
extreme, if your app only ever pushes huge batches (e.g. you modify the same 10k
records every day, and then want to sync with the cloud daily), you'll be
storing a copy of those records for each sync. Whereas if you only ever pushed
less than 2,000 records at a time, MelonFire would never have more than one doc in
Firestore for any one row in your database. If someone has a clever (and
functionally correct) alternative to this implementation, [please let me
know](mailto:philip@sparkanvil.com).

## <a name="limits"></a>Limitations

- While somebody's devices have different versions of your schema, the older ones
  don't push. See [Changing your schema](#schema).
- A row that Firestore refuses, such as one above its limit of 1 MiB per document,
  keeps everything from being pushed until the row is changed or deleted.
- A restore that's interrupted starts over, and its reads are billed again: rows are
  written together once all of them are there, or not at all. So they also have to fit
  into memory at once. Large batches are read in pages of roughly 32 MiB, but what was
  pushed outside of batches comes in one query per table, all at the same time. On
  Android, the SDK needs about three times the size of the answers, and many phones give
  an app 192 MB. There, a restore fails if more than about 60 MB were pushed outside of
  batches, or if it's interrupted after about as much of one batch: see
  [#24](https://github.com/fivecar/melon-fire/issues/24).
- WatermelonDB hands everything that a sync changes to SQLite as one JSON text, which
  can't be longer than 268 million characters in Hermes. A restore of more than that
  fails with `RangeError: String length exceeds limit`, on iOS, too.
- The amount of storage needed in Firestore could exceed your database size,
  depending on your usage pattern. As described in the Architecture section
  above, MelonFire replicates records when you push more than 2,000 changes (or
  8 MiB) at a time. If you sync more often than that, your Firestore data
  consumption will stay proportional with everything you've ever stored: the
  documents of deleted rows stay.
- MelonFire has only been used in one app (knowingly, by me) so far. Its tests run
  whole syncs between a real WatermelonDB on SQLite and the Firestore emulator,
  also together with v3 and v4. They don't cover
  Android or iOS devices. I'm super-open to PRs that strengthen the testing, as well
  as people [opening issues](https://github.com/fivecar/melon-fire/issues) on
  MelonFire. I just wanted to be upfront about the robustness of the library.
