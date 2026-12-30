/** Result reporting for the client matrix, see ../PROTOCOL.md. */
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';

export const {version} = JSON.parse(readFileSync('node_modules/@google-cloud/storage/package.json', 'utf8')) as {version: string};
export const MAJOR = parseInt(version);

class Verdict extends Error {
  status: 'na' | 'blocked';
  constructor(status: 'na' | 'blocked', reason: string) {
    super(reason);
    this.status = status;
  }
}

type Test = {id: string; fn: () => Promise<unknown>; note?: string};
const tests: Test[] = [];

export const feature = (id: string, fn: Test['fn'], note?: string) => void tests.push({id, fn, note});

/** The SDK has no public API for the feature. */
export const na = (id: string, reason: string) => feature(id, async () => notAvailable(reason));
export const notAvailable = (reason: string): never => {
  throw new Verdict('na', reason);
};

/** The feature cannot work with an emulator. */
export const blocked = (id: string, reason: string) => feature(id, async () => {
  throw new Verdict('blocked', reason);
});

export const emit = (kind: string, value: unknown) =>
  console.log(`@${kind} ${typeof value === 'string' ? value : JSON.stringify(value)}`);

async function runOne({id, fn, note}: Test) {
  const start = performance.now();
  const report = (result: object) => emit('matrix', {feature: id, ...result, ms: Math.round((performance.now() - start) * 10) / 10});
  try {
    await fn();
    report({status: 'pass', note});
  } catch (e) {
    if (e instanceof Verdict) return report({status: e.status, reason: e.message});
    const status = statusOf(e);
    report({status: 'fail', reason: `${status && status >= 100 ? `HTTP ${status}: ` : ''}${e}`});
    console.error(`---- ${id}\n`, e);
  }
}

export async function run() {
  // TransferManager.uploadFileInChunks leaves a failed part unhandled while it still reads the file; that must not end the run.
  process.on('unhandledRejection', e => console.error('---- unhandled rejection\n', e));
  // Before 9.0 a failed download destroys the agent all clients share, and with it the requests of other tests.
  const queue = tests.values();
  await Promise.all(Array.from({length: MAJOR < 9 ? 1 : 8}, async () => {
    for (const t of queue) await runOne(t);
  }));
}

/** Methods of an object including inherited ones, down to Node's own classes. */
export function surface(name: string, instance: object, statics?: object) {
  const members = new Set<string>();
  for (let p = Object.getPrototypeOf(instance); p && !/^(Object|EventEmitter|Transform)$/.test(p.constructor.name); p = Object.getPrototypeOf(p)) {
    for (const [k, d] of Object.entries(Object.getOwnPropertyDescriptors(p))) {
      // ServiceObject hides the methods a resource does not have by setting them to undefined.
      if (d.get || typeof (instance as any)[k] === 'function') members.add(k);
    }
  }
  for (const [k, d] of Object.entries(Object.getOwnPropertyDescriptors(statics ?? {}))) {
    if (typeof d.value === 'function' && !/^class/.test(String(d.value))) members.add(k);
  }
  members.delete('constructor');
  // A leading or trailing underscore is this SDK's mark for internals.
  for (const m of members) if (!/^_|_$/.test(m)) emit('surface', `${name}.${m}`);
}

const statusOf = (e: any) => Number(e?.status ?? e?.response?.status ?? e?.code) || undefined;

/** Expects a rejection with an HTTP status or gRPC code, or an SDK error with a certain `code`. */
export async function raises(want: number | string, p: Promise<unknown>): Promise<any> {
  const e: any = await p.then(() => assert.fail(`expected error ${want}`), e => e);
  if ((typeof want === 'number' ? statusOf(e) : e.code) !== want) throw e;
  return e;
}

export const eq: (got: unknown, want: unknown) => void = assert.deepEqual;
