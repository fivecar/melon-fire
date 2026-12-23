/**
 * The backup is older than what this phone has already seen: it was reset, or
 * its document is missing. Nothing is saved or sent, because every way of going
 * on could lose rows, on this phone or in the backup.
 */
export class ServerBehindError extends Error {
  readonly name = "MelonFireServerBehindError";

  constructor(expectedRevision: number, nextRevision: number) {
    super(
      `The backup is behind this device: its next revision is ${nextRevision}, but it should be ${expectedRevision} or later`,
    );
  }
}

/** Another device pushed after this one pulled. */
export class RevisionMovedError extends Error {
  readonly name = "MelonFireRevisionMovedError";

  constructor(expectedRevision: number, nextRevision: number) {
    super(
      `The backup has moved on: revision ${expectedRevision} was to be pushed, but the next one is ${nextRevision}`,
    );
  }
}
