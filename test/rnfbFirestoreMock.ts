import {
  apps,
  firestore as webFirestore,
  initializeTestApp,
} from "@firebase/rules-unit-testing";
import * as http from "http";

/**
 * Implements the subset of @react-native-firebase/firestore that melon-fire
 * uses, on top of the namespaced web SDK (v8) exposed by
 * @firebase/rules-unit-testing, which talks to the Firestore emulator. It has
 * the modular API (v26 and v27), and the namespaced one for melon-fire 3.
 *
 * Use it in a test file with:
 *   jest.mock("@react-native-firebase/firestore", () =>
 *     require("./rnfbFirestoreMock"),
 *   );
 */

/**
 * The emulator accepts any project ID. Jest runs test files in parallel against
 * one emulator, so each worker gets its own project to clear between tests.
 */
export const PROJECT_ID = `melon-fire-test-${process.env.JEST_WORKER_ID}`;

// RNFB snapshots expose exists() as a method; the web v8 SDK uses a property.
// Query snapshots' documents inherit from this prototype too.
Object.defineProperty(webFirestore.DocumentSnapshot.prototype, "exists", {
  value: function exists(this: any) {
    return this._delegate.exists();
  },
});

// RNFB's data() returns the same object each time, the web SDK's a new one.
const dataOf = new WeakMap<object, any>();

[webFirestore.DocumentSnapshot, webFirestore.QueryDocumentSnapshot].forEach(
  ({ prototype }) => {
    const readData = prototype.data;

    Object.defineProperty(prototype, "data", {
      value: function data(this: any) {
        if (!dataOf.has(this)) {
          dataOf.set(this, readData.call(this));
        }
        return dataOf.get(this);
      },
    });
  },
);

/**
 * Opens another SDK instance on the same project: a second device, with its own
 * cache and its own connection to cut with disableNetwork(). References only
 * work with the client they come from.
 */
export function openClient(): any {
  const client: any = initializeTestApp({
    projectId: PROJECT_ID,
    auth: undefined,
  }).firestore();
  const runOnline = client.runTransaction.bind(client);
  const disableNetwork = client.disableNetwork.bind(client);
  const enableNetwork = client.enableNetwork.bind(client);
  let online = true;

  function assertOnline() {
    if (!online) {
      throw Object.assign(
        Error("[firestore/unavailable] The client is offline."),
        { code: "firestore/unavailable" },
      );
    }
  }

  client.disableNetwork = () => {
    online = false;
    return disableNetwork();
  };
  client.enableNetwork = () => {
    online = true;
    return enableNetwork();
  };
  // The web SDK's transactions ignore disableNetwork() and reach the server
  // anyway. On a phone without a connection they fail. The options
  // (maxAttempts) are ignored: v8 always makes up to 5 attempts.
  client.runTransaction = (
    updateFunction: (transaction: any) => Promise<any>,
    _options?: { maxAttempts?: number },
  ) =>
    withRnfbErrorCode(
      runOnline(async (transaction: any) => {
        assertOnline();
        const result = await updateFunction(transaction);
        assertOnline();
        return result;
      }),
    );

  return client;
}

/** RNFB's error codes look like "firestore/unavailable", v8's "unavailable". */
async function withRnfbErrorCode<T>(request: Promise<T>): Promise<T> {
  try {
    return await request;
  } catch (err) {
    if (err.name === "FirebaseError" && !err.code.includes("/")) {
      err.code = `firestore/${err.code}`;
    }
    throw err;
  }
}

/** Call it after all tests, or jest doesn't exit. Clears no data. */
export async function closeClients() {
  await Promise.all(apps().map(app => app.delete()));

  // clearFirestoreData() talks to the emulator via the `request` library, which
  // uses Node's global HTTP agent. Since Node 19 that agent keeps sockets
  // alive, so close the pooled socket rather than leave it open after the suite.
  http.globalAgent.destroy();
}

const defaultClient = openClient();

// The namespaced API: firestore().batch(), firestore().runTransaction() etc.
// melon-fire 3 always calls it without an app, so it only works with references
// from the default client.
export default function firestore() {
  return defaultClient;
}

export const getFirestore = () => defaultClient;

// Mirrors RNFB 26/27 modular doc(): it joins the segments and calls
// parent.doc(path), so a DocumentReference parent (which has no .doc())
// throws "undefined is not a function" on device. Don't make this mock more
// lenient than RNFB, or tests pass on code that crashes in the app.
export function doc(parent: any, path?: string, ...segments: string[]): any {
  const resolved = segments.length ? [path, ...segments].join("/") : path;
  return resolved === undefined ? parent.doc() : parent.doc(resolved);
}

export const collection = (parent: any, ...segments: string[]) =>
  parent.collection(segments.join("/"));

export const query = (q: any, ...constraints: Array<(q: any) => any>) =>
  constraints.reduce((acc, constraint) => constraint(acc), q);

export const where =
  (...args: any[]) =>
  (q: any) =>
    q.where(...args);

export const orderBy =
  (...args: any[]) =>
  (q: any) =>
    q.orderBy(...args);

export const limit = (n: number) => (q: any) => q.limit(n);

// RNFB takes the values to start after from what data() returned, always the same
// object, so a field that the caller has removed from it is missing here, too.
export const startAfter = (snap: any) => (q: any) => {
  if (snap.data().melonFireRevision === undefined) {
    throw Error("startAfter() got a document without the field of orderBy()");
  }
  return q.startAfter(snap);
};

export const getDoc = (ref: any) => withRnfbErrorCode(ref.get());

export const getDocs = (q: any) => withRnfbErrorCode(q.get());

export const getDocFromServer = (ref: any) =>
  withRnfbErrorCode(ref.get({ source: "server" }));

export const getDocsFromServer = (q: any) =>
  withRnfbErrorCode(q.get({ source: "server" }));

export const runTransaction = (
  client: any,
  updateFunction: (transaction: any) => Promise<any>,
  options?: { maxAttempts?: number },
) => client.runTransaction(updateFunction, options);

export const writeBatch = (client: any) => client.batch();
