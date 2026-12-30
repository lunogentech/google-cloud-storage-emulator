/** @google-cloud/storage and @google-cloud/storage-control (Node.js) against the emulator. */
import assert from 'node:assert/strict';
import {createHash} from 'node:crypto';
import {once} from 'node:events';
import {existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync} from 'node:fs';
import {request, type IncomingHttpHeaders} from 'node:http';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {buffer} from 'node:stream/consumers';
import {Readable, type Transform} from 'node:stream';
import {finished, pipeline} from 'node:stream/promises';
import {setTimeout as sleep} from 'node:timers/promises';
import {gunzipSync, gzipSync} from 'node:zlib';
import {
  Bucket, type BucketMetadata, ComposeCleanupError, CRC32C, type CreateBucketRequest, type DownloadOptions, File, type FileMetadata,
  type GaxiosInterceptor, type GaxiosOptionsPrepared, type GetFilesOptions, HashStreamValidator, IdempotencyStrategy, MultiPartUploadError,
  type SaveOptions, Storage, type StorageOptions, TransferManager,
} from '@google-cloud/storage';
import {StorageControlClient} from '@google-cloud/storage-control';
import {GoogleAuth, PassThroughClient} from 'google-auth-library';
import {grpc} from 'google-gax';
import {emit, eq, feature, MAJOR, na, notAvailable, raises, run, surface, version} from './harness.ts';

const HOST = process.env.STORAGE_EMULATOR_HOST!;
const PROJECT = 'node-project';
const SA = '/fixtures/service-account.json';
const client = (options: StorageOptions = {}) => new Storage({projectId: PROJECT, authClient: new PassThroughClient(), ...options});
const storage = client();
const {hostname, port} = new URL(HOST);
const control = new StorageControlClient({servicePath: hostname, port, sslCreds: grpc.credentials.createInsecure()});
const MB = 1 << 20;
const CHUNK = 256 * 1024;
const DATA = Buffer.concat([Buffer.alloc(3 * MB, Uint8Array.from({length: 256}, (_, i) => i)), Buffer.from('tail')]);
const KMS = 'projects/p/locations/us/keyRings/r/cryptoKeys/k';
const HOUR = 3600_000;
const tmp = mkdtempSync(join(tmpdir(), 'matrix-'));

async function bucket(name: string, options: CreateBucketRequest = {}) {
  const [b] = await storage.createBucket('node-' + name, options);
  return b;
}

async function put(b: Bucket, name: string, data: string | Buffer = 'data', options: SaveOptions = {}) {
  const f = b.file(name);
  await f.save(data, {resumable: false, ...options});
  return f;
}

async function filled(name: string, objects: string[], options?: CreateBucketRequest) {
  const b = await bucket(name, options);
  for (const o of objects) await put(b, o);
  return b;
}

/** Metadata read through a new object, so nothing comes from local state. */
const fresh = async (b: Bucket) => (await storage.bucket(b.name).getMetadata())[0];
const meta = async (f: File) => (await f.bucket.file(f.name).getMetadata())[0];
const read = async (f: File, options: DownloadOptions = {}) => (await f.download(options))[0];
const text = async (f: File, options?: DownloadOptions) => String(await read(f, options));
const exists = async (x: Bucket | File) => (await x.exists())[0];
const generation = (f: File) => Number(f.metadata.generation);
const names = (list: {name?: string | null}[]) => list.map(x => x.name);
const list = async (b: Bucket, query?: GetFilesOptions) => names((await b.getFiles(query ?? {}))[0]);
const collect = async (s: Readable) => names(await s.toArray());
const sha256 = (b: Buffer) => createHash('sha256').update(b).digest('base64');

/** Plain HTTP; unlike fetch it can send any Host header. */
function http(method: string, url: string, body: string | Buffer = '', headers: Record<string, string> = {}) {
  return new Promise<{status: number; headers: IncomingHttpHeaders; body: string}>((resolve, reject) => {
    const req = request(url, {method, headers: {'Content-Length': String(Buffer.byteLength(body)), ...headers}}, async res =>
      resolve({status: res.statusCode!, headers: res.headers, body: String(await buffer(res))}));
    req.on('error', reject).end(body);
  });
}

async function fault(f: {method: string; path: string; status?: number; truncate?: number; times?: number}) {
  eq((await http('POST', HOST + '/_emulator/faults', JSON.stringify(f))).status, 204);
}

/** A client whose requests are recorded, and optionally changed, by an interceptor. */
function intercepted(change = (_: URL) => {}, options: StorageOptions = {}) {
  const requests: {url: URL; headers: HeadersInit}[] = [];
  const interceptor: GaxiosInterceptor<GaxiosOptionsPrepared> = {
    resolved: async r => {
      change(r.url);
      requests.push(r);
      return r;
    },
  };
  if (MAJOR < 9) {
    // Undocumented. Resumable uploads pass only their headers; other headers are completed later, in the same object.
    (interceptor as any).request = (r: any) => {
      if (!r.uri) return r;
      const url = new URL(`${r.uri}?${new URLSearchParams(r.qs)}`);
      change(url);
      r.qs = Object.fromEntries(url.searchParams);
      requests.push({url, get headers() { return r.headers; }});
      return r;
    };
  }
  return {storage: client({...options, interceptors_: [interceptor]}), requests};
}

// ---- buckets ----

feature('bucket.create', async () => {
  const [{name, metadata: m}] = await storage.createBucket('node-create');
  eq([name, m.name, m.location, m.storageClass, m.metageneration], ['node-create', 'node-create', 'US', 'STANDARD', '1']);
  assert.throws(() => storage.bucket(''));
});

feature('bucket.create_options', async () => {
  const m = await fresh(await bucket('options', {location: 'EU', nearline: true, labels: {a: 'b'}}));
  eq([m.location, m.locationType, m.storageClass, m.labels], ['EU', 'multi-region', 'NEARLINE', {a: 'b'}]);
  eq((await fresh(await bucket('options2', {storageClass: 'COLDLINE'}))).storageClass, 'COLDLINE');
});

feature('bucket.create_duplicate', async () => {
  await bucket('dup');
  await raises(409, bucket('dup'));
});

feature('bucket.create_predefined_acl', async () => {
  const b = await bucket('predef', {predefinedAcl: 'publicRead', predefinedDefaultObjectAcl: 'authenticatedRead', projection: 'full'});
  assert(b.metadata.acl?.length);
  eq((await b.acl.get({entity: 'allUsers'}))[0], {entity: 'allUsers', role: 'READER'});
  eq((await b.acl.default.get({entity: 'allAuthenticatedUsers'}))[0], {entity: 'allAuthenticatedUsers', role: 'READER'});
});

feature('bucket.get', async () => {
  const b = await bucket('get');
  const [got] = await storage.bucket('gs://node-get/').get();
  const m = got.metadata;
  assert(m.projectNumber && m.etag && m.selfLink && m.generation && m.updated);
  assert(Math.abs(Date.now() - Date.parse(m.timeCreated!)) < 60_000);
  eq([m.id, got.id, got.cloudStorageURI.href], [b.name, b.name, 'gs://node-get']);
  const [created] = await storage.bucket('node-get-auto').get({autoCreate: true});
  eq(await exists(created), true);
  const [other] = await storage.bucket('node-get-create').create();
  eq((await fresh(other)).name, 'node-get-create');
});

feature('bucket.missing', async () => {
  const b = storage.bucket('node-missing');
  eq(await exists(b), false);
  await raises(404, b.get());
  await raises(404, b.getMetadata());
});

feature('bucket.list', async () => {
  for (const n of 'ab') await bucket('list-' + n);
  const want = ['node-list-a', 'node-list-b'];
  eq(names((await storage.getBuckets({prefix: 'node-list-', project: PROJECT}))[0]), want);
  const stream = storage.getBucketsStream as (query: object) => Readable;
  eq(await collect(stream.call(storage, {prefix: 'node-list-'})), want);
  // The query's `project` is overwritten by the client's, so another project needs another client.
  eq((await client({projectId: 'node-other'}).getBuckets())[0], []);
});

feature('bucket.list_paged', async () => {
  for (const n of 'abc') await bucket('page-' + n);
  const pages = [];
  let query: object | null = {prefix: 'node-page-', maxResults: 1, autoPaginate: false};
  while (query) {
    // The declared response type lacks the query for the next page.
    const [buckets, next] = await storage.getBuckets(query) as unknown as [Bucket[], object | null];
    pages.push(names(buckets));
    query = next;
  }
  eq(pages, [['node-page-a'], ['node-page-b'], ['node-page-c']]);
  eq((await storage.getBuckets({prefix: 'node-page-', maxResults: 2}))[0].length, 2);
});

feature('bucket.update_labels', async () => {
  const b = await bucket('labels', {labels: {keep: '1', drop: '1', change: '1'}});
  await b.setLabels({new: '2', change: '2'});
  await b.deleteLabels('drop');
  eq((await storage.bucket(b.name).getLabels())[0], {keep: '1', change: '2', new: '2'});
  await b.deleteLabels(['new'], {ifMetagenerationMatch: 3});
  await b.deleteLabels();
  eq((await b.getLabels())[0], {});
});

feature('bucket.precondition', async () => {
  const b = await bucket('precond');
  await raises(412, b.setMetadata({labels: {a: 'b'}}, {ifMetagenerationMatch: 99}));
  await b.setMetadata({labels: {a: 'b'}}, {ifMetagenerationMatch: 1});
  eq(b.metadata.metageneration, '2');
  await raises(412, storage.bucket(b.name, {preconditionOpts: {ifMetagenerationMatch: 1}}).setStorageClass('nearline'));
  await raises(412, storage.bucket(b.name, {preconditionOpts: {ifMetagenerationMatch: 1}}).delete());
});

feature('bucket.delete', async () => {
  const b = await filled('delete', ['o', 'p']);
  await raises(409, b.delete());
  await b.deleteFiles({force: true, prefix: 'o'});
  eq(await list(b), ['p']);
  await b.deleteFiles();
  await b.delete();
  eq(await exists(b), false);
  await raises(404, b.delete());
  await b.delete({ignoreNotFound: true});
});

feature('bucket.soft_deleted', async () => {
  const b = await bucket('softdel');
  const generation = b.metadata.generation!;
  await b.delete();
  const [[listed]] = await storage.getBuckets({prefix: b.name, softDeleted: true});
  eq([listed.name, listed.metadata.generation], [b.name, generation]);
  const [got] = await storage.bucket(b.name).getMetadata({generation, softDeleted: true});
  assert(got.softDeleteTime && got.hardDeleteTime! > got.softDeleteTime);
  await b.restore({generation});
  eq(await exists(b), true);
});

feature('bucket.user_project', async () => {
  const b = await bucket('userproject', {requesterPays: true, userProject: 'payer'});
  eq((await fresh(b)).billing, {requesterPays: true});
  const {storage: s, requests} = intercepted();
  const ub = s.bucket(b.name, {userProject: 'payer'});
  const f = await put(ub, 'o');
  eq([f.userProject, await text(f, {userProject: 'payer'})], ['payer', 'data']);
  await f.getMetadata();
  await ub.getFiles({userProject: 'payer'});
  eq(requests.map(r => r.url.searchParams.get('userProject')), Array(4).fill('payer'));
  const other = storage.bucket(b.name);
  other.setUserProject('payer');
  await other.disableRequesterPays();
  eq((await fresh(b)).billing, {requesterPays: false});
  await b.enableRequesterPays();
  eq((await fresh(b)).billing, {requesterPays: true});
  f.setUserProject('payer2');
  eq(f.userProject, 'payer2');
});

// ---- configuration ----

/** Sets bucket metadata and returns what a new client object sees. */
async function configure(b: Bucket, m: BucketMetadata) {
  await b.setMetadata(m);
  return fresh(b);
}

feature('config.versioning', async () => {
  const b = await bucket('versioning', {versioning: {enabled: true}});
  eq((await fresh(b)).versioning, {enabled: true});
  eq((await configure(b, {versioning: {enabled: false}})).versioning, {enabled: false});
});

feature('config.lifecycle', async () => {
  const b = await bucket('lifecycle');
  const day = new Date('2024-01-02T00:00:00Z');
  const condition = {
    age: 3, isLive: false, numNewerVersions: 2, matchesPrefix: ['p/'], matchesSuffix: ['.s'],
    matchesStorageClass: ['NEARLINE'], daysSinceCustomTime: 4, daysSinceNoncurrentTime: 5,
  };
  await b.addLifecycleRule({action: {type: 'Delete'}, condition: {...condition, createdBefore: day, customTimeBefore: day, noncurrentTimeBefore: day}});
  await b.addLifecycleRule([
    {action: {type: 'SetStorageClass', storageClass: 'COLDLINE'}, condition: {age: 1}},
    {action: {type: 'AbortIncompleteMultipartUpload'}, condition: {age: 1}},
  ]);
  const date = '2024-01-02';
  eq((await fresh(b)).lifecycle?.rule, [
    {action: {type: 'Delete'}, condition: {...condition, createdBefore: date, customTimeBefore: date, noncurrentTimeBefore: date}},
    {action: {type: 'SetStorageClass', storageClass: 'COLDLINE'}, condition: {age: 1}},
    {action: {type: 'AbortIncompleteMultipartUpload'}, condition: {age: 1}},
  ]);
  await b.addLifecycleRule({action: {type: 'Delete'}, condition: {age: 9}}, {append: false});
  eq((await fresh(b)).lifecycle?.rule?.length, 1);
  eq((await configure(b, {lifecycle: null})).lifecycle, undefined);
});

feature('config.cors', async () => {
  const cors = [{origin: ['https://a.test'], method: ['GET', 'PUT'], responseHeader: ['X-A'], maxAgeSeconds: 60}];
  const b = await bucket('cors');
  await b.setCorsConfiguration(cors);
  eq((await fresh(b)).cors, cors);
  await b.setCorsConfiguration([]);
  eq((await fresh(b)).cors ?? [], []);
});

feature('config.website', async () => {
  const website = {mainPageSuffix: 'index.html', notFoundPage: '404.html'};
  eq((await configure(await bucket('website'), {website})).website, website);
});

feature('config.logging', async () => {
  const [b, logs] = [await bucket('logging'), await bucket('logs')];
  await b.enableLogging({bucket: logs, prefix: 'pre'});
  eq((await fresh(b)).logging, {logBucket: logs.name, logObjectPrefix: 'pre'});
  const [policy] = await b.iam.getPolicy(); // enableLogging also grants access to the log writer
  assert(policy.bindings.some(x => x.role === 'roles/storage.objectCreator'));
});

feature('config.default_storage_class', async () => {
  const b = await bucket('defclass');
  await b.setStorageClass('coldline');
  eq((await fresh(b)).storageClass, 'COLDLINE');
  eq((await put(b, 'o')).metadata.storageClass, 'COLDLINE');
});

feature('config.default_event_hold', async () => {
  const b = await bucket('defhold', {defaultEventBasedHold: true});
  eq((await fresh(b)).defaultEventBasedHold, true);
  eq((await put(b, 'o')).metadata.eventBasedHold, true);
});

feature('config.default_kms', async () => {
  const b = await bucket('defkms', {encryption: {defaultKmsKeyName: KMS}});
  eq((await fresh(b)).encryption?.defaultKmsKeyName, KMS);
  assert((await put(b, 'o')).metadata.kmsKeyName?.startsWith(KMS));
});

feature('config.encryption_enforcement', async () => {
  const {encryption: e} = await configure(await bucket('enforce'), {encryption: {
    googleManagedEncryptionEnforcementConfig: {restrictionMode: 'NotRestricted'},
    customerManagedEncryptionEnforcementConfig: {restrictionMode: 'NotRestricted'},
    customerSuppliedEncryptionEnforcementConfig: {restrictionMode: 'FullyRestricted'},
  }});
  eq([e?.googleManagedEncryptionEnforcementConfig?.restrictionMode, e?.customerManagedEncryptionEnforcementConfig?.restrictionMode,
    e?.customerSuppliedEncryptionEnforcementConfig?.restrictionMode], ['NotRestricted', 'NotRestricted', 'FullyRestricted']);
  assert(e?.customerSuppliedEncryptionEnforcementConfig?.effectiveTime);
});

feature('config.retention_policy', async () => {
  const b = await bucket('retpol');
  await b.setRetentionPeriod(3600);
  const policy = (await fresh(b)).retentionPolicy;
  eq(policy?.retentionPeriod, '3600');
  assert(policy?.effectiveTime);
  const f = await put(b, 'o');
  const [expires] = await f.getExpirationDate();
  assert(Math.abs(expires.getTime() - Date.now() - HOUR) < 60_000);
  await raises(403, f.delete());
  await b.removeRetentionPeriod();
  await f.delete();
});

feature('config.retention_lock', async () => {
  const b = await bucket('retlock', {retentionPolicy: {retentionPeriod: 10}});
  await raises(412, b.lock(99));
  await b.lock(b.metadata.metageneration!);
  eq((await fresh(b)).retentionPolicy?.isLocked, true);
  await raises(403, b.setRetentionPeriod(5));
});

feature('config.object_retention', async () => {
  eq((await fresh(await bucket('objret', {enableObjectRetention: true}))).objectRetention, {mode: 'Enabled'});
});

feature('config.uniform_access', async () => {
  const b = await bucket('ubla');
  const {iamConfiguration: c} = await configure(b, {iamConfiguration: {uniformBucketLevelAccess: {enabled: true}}});
  eq(c?.uniformBucketLevelAccess?.enabled, true);
  assert(c?.uniformBucketLevelAccess?.lockedTime);
  await raises(400, b.acl.get());
  await raises(400, b.acl.add({entity: 'allUsers', role: Storage.acl.READER_ROLE}));
});

feature('config.public_access_prevention', async () => {
  const b = await bucket('pap');
  for (const publicAccessPrevention of ['enforced', 'inherited']) {
    eq((await configure(b, {iamConfiguration: {publicAccessPrevention}})).iamConfiguration?.publicAccessPrevention, publicAccessPrevention);
  }
});

feature('config.autoclass', async () => {
  const b = await bucket('autoclass', {autoclass: {enabled: true}});
  eq((await fresh(b)).autoclass?.terminalStorageClass, 'NEARLINE');
  const {autoclass: a} = await configure(b, {autoclass: {enabled: true, terminalStorageClass: 'ARCHIVE'}});
  eq([a?.enabled, a?.terminalStorageClass], [true, 'ARCHIVE']);
  assert(a?.toggleTime && a.terminalStorageClassUpdateTime);
});

feature('config.rpo', async () => {
  const b = await bucket('rpo', {location: 'NAM4'});
  eq([b.metadata.rpo, b.metadata.locationType], ['DEFAULT', 'dual-region']);
  eq((await configure(b, {rpo: 'ASYNC_TURBO'})).rpo, 'ASYNC_TURBO');
});

feature('config.custom_placement', async () => {
  const dataLocations = ['US-EAST1', 'US-WEST1'];
  const m = await fresh(await bucket('placement', {location: 'US', customPlacementConfig: {dataLocations}}));
  eq([m.customPlacementConfig, m.locationType], [{dataLocations}, 'dual-region']);
});

feature('config.soft_delete_policy', async () => {
  const b = await bucket('softpol');
  eq((await fresh(b)).softDeletePolicy?.retentionDurationSeconds, String(7 * 86400));
  const {softDeletePolicy: p} = await configure(b, {softDeletePolicy: {retentionDurationSeconds: 10 * 86400}});
  eq(p?.retentionDurationSeconds, String(10 * 86400));
  assert(p?.effectiveTime);
  await b.setMetadata({softDeletePolicy: {retentionDurationSeconds: 0}});
  await (await put(b, 'o')).delete();
  eq(await list(b, {softDeleted: true}), []);
});

const HNS: CreateBucketRequest = {hierarchicalNamespace: {enabled: true}, iamConfiguration: {uniformBucketLevelAccess: {enabled: true}}};

feature('config.hierarchical_namespace', async () => {
  eq((await fresh(await bucket('hns', HNS))).hierarchicalNamespace, {enabled: true});
});

feature('config.ip_filter', async () => {
  const ipFilter = {
    mode: 'Disabled' as const, publicNetworkSource: {allowedIpCidrRanges: ['203.0.113.5/32']}, allowCrossOrgVpcs: true, allowAllServiceAgentAccess: true,
    vpcNetworkSources: [{network: 'projects/p/global/networks/n', allowedIpCidrRanges: ['10.0.0.0/8']}],
  };
  eq((await fresh(await bucket('ipfilter', {ipFilter}))).ipFilter, ipFilter);
});

// ---- uploads ----

const crc32c = (data: Buffer) => {
  const c = new CRC32C();
  c.update(data);
  return c;
};

feature('upload.bytes', async () => {
  const b = await bucket('up');
  const f = await put(b, 'o', DATA);
  const m = await meta(f);
  eq([m.size, m.md5Hash, m.crc32c], [String(DATA.length), createHash('md5').update(DATA).digest('base64'), crc32c(DATA).toString()]);
  assert((await read(f)).equals(DATA));
  await b.file('callback').save(new Uint8Array([104, 105]), {resumable: false});
  eq(await text(b.file('callback')), 'hi');
});

feature('upload.empty', async () => {
  const b = await bucket('up-empty');
  for (const resumable of [false, true]) {
    const f = await put(b, `o-${resumable}`, '', {resumable});
    eq([(await meta(f)).size, await text(f)], ['0', '']);
  }
});

feature('upload.text_unicode', async () => {
  const b = await bucket('up-unicode');
  const n = 'dir/ű név+100%?#&=日本.txt';
  const f = await put(b, n, 'szöveg');
  eq([await list(b), (await meta(f)).name, await text(f)], [[n], n, 'szöveg']);
  await put(b, n + '2', 'másik', {resumable: true});
  eq(await text(b.file(n + '2')), 'másik');
  eq((await http('GET', f.publicUrl())).body, 'szöveg');
  eq(await text(File.from(`gs://${b.name}/${n}`, storage)), 'szöveg');
  eq(File.from(`https://storage.googleapis.com/${b.name}/simple`, storage).cloudStorageURI.href, `gs://${b.name}/simple`);
});

const localFile = (name: string, data: string | Buffer) => {
  writeFileSync(join(tmp, name), data);
  return join(tmp, name);
};

feature('upload.file', async () => {
  const b = await bucket('up-file');
  const path = localFile('up-file.txt', DATA);
  let progress = 0;
  const [f] = await b.upload(path, {onUploadProgress: (e: {bytesWritten: number}) => progress = e.bytesWritten});
  eq([f.name, f.metadata.contentType, progress], ['up-file.txt', 'text/plain', DATA.length]);
  assert((await read(b.file(f.name))).equals(DATA));
  await b.upload(path, {destination: 'dir/simple', resumable: false, contentType: 'a/b', metadata: {metadata: {k: 'v'}}});
  const m = await meta(b.file('dir/simple'));
  eq([m.size, m.contentType, m.metadata], [String(DATA.length), 'a/b', {k: 'v'}]);
  await b.upload(path, {destination: b.file('object'), chunkSize: MB});
  assert((await read(b.file('object'))).equals(DATA));
});

function* pieces(size = 100_000) {
  for (let i = 0; i < DATA.length; i += size) yield DATA.subarray(i, i + size);
}

feature('upload.stream', async () => {
  const b = await bucket('up-stream');
  for (const resumable of [true, false]) {
    const w = b.file(`o-${resumable}`).createWriteStream({resumable, contentType: 'a/b', highWaterMark: MB, timeout: 30_000});
    await pipeline(Readable.from(pieces()), w);
    assert((await read(b.file(`o-${resumable}`))).equals(DATA));
  }
  await b.file('generator').save(async function* () { yield* pieces(); });
  await b.file('readable').save(Readable.from(pieces()), {resumable: false});
  for (const n of ['generator', 'readable']) assert((await read(b.file(n))).equals(DATA));
});

feature('upload.resumable_chunked', async () => {
  const b = await bucket('up-chunked');
  const f = b.file('o');
  const progress: number[] = [];
  await f.save(DATA, {resumable: true, chunkSize: CHUNK, onUploadProgress: (e: {bytesWritten: number}) => progress.push(e.bytesWritten)});
  eq(progress.length, 13);
  await f.save(DATA, {chunkSize: CHUNK, metadata: {contentLength: DATA.length}});
  assert((await read(b.file('o'))).equals(DATA));
});

feature('upload.resume', async () => {
  const b = await bucket('up-resume');
  const offset = 2 * CHUNK;
  const start = async (name: string) => {
    let uri = '', crc = '';
    const w = b.file(name).createWriteStream({chunkSize: CHUNK, isPartialUpload: true});
    w.on('uri', u => uri = u).on('crc32c', c => crc = c);
    w.end(DATA.subarray(0, offset));
    await finished(w);
    assert(uri && crc);
    return {uri, crc};
  };
  const known = await start('known');
  await b.file('known').save(DATA.subarray(offset), {uri: known.uri, offset, resumeCRC32C: known.crc, chunkSize: CHUNK});
  // Without an offset the SDK asks the server and skips what is already stored.
  const asked = await start('asked');
  await b.file('asked').save(DATA, {uri: asked.uri});
  for (const n of ['known', 'asked']) assert((await read(b.file(n))).equals(DATA));
  assert.throws(() => b.file('x').createWriteStream({uri: known.uri, offset}), /resumeCRC32C/);
});

feature('upload.session_uri', async () => {
  const b = await bucket('up-session');
  const f = b.file('o');
  const [uri] = await f.createResumableUpload({metadata: {contentType: 'a/b', contentLength: 3}, origin: 'https://a.test', preconditionOpts: {ifGenerationMatch: 0}});
  eq((await http('PUT', uri, 'abc')).status, 200);
  eq([(await meta(f)).contentType, await text(f)], ['a/b', 'abc']);
  await raises(412, f.createResumableUpload({preconditionOpts: {ifGenerationMatch: 0}}));
});

feature('upload.metadata', async () => {
  const b = await bucket('up-meta');
  const want: FileMetadata = {
    contentType: 'a/b', cacheControl: 'no-cache', contentDisposition: 'inline', contentEncoding: 'identity',
    contentLanguage: 'hu', metadata: {k: 'v'}, customTime: '2024-05-06T07:08:09Z',
  };
  for (const resumable of [false, true]) {
    const m = await meta(await put(b, `o-${resumable}`, 'x', {resumable, metadata: {...want}}));
    eq({...m, ...want, customTime: new Date(m.customTime!)}, {...m, customTime: new Date(want.customTime!)});
  }
});

feature('upload.storage_class', async () => {
  eq((await meta(await put(await bucket('up-class'), 'o', 'x', {metadata: {storageClass: 'COLDLINE'}}))).storageClass, 'COLDLINE');
});

feature('upload.predefined_acl', async () => {
  const b = await bucket('up-acl');
  const variants: SaveOptions[] = [{public: true}, {predefinedAcl: 'publicRead'}, {public: true, resumable: true}];
  for (const [i, options] of variants.entries()) {
    const f = await put(b, `o${i}`, 'x', options);
    eq((await f.acl.get({entity: 'allUsers'}))[0], {entity: 'allUsers', role: 'READER'});
  }
  await raises(404, (await put(b, 'private', 'x', {private: true})).acl.get({entity: 'allUsers'}));
});

feature('upload.kms', async () => {
  const b = await bucket('up-kms');
  for (const resumable of [false, true]) {
    const f = b.file(`o-${resumable}`, {kmsKeyName: KMS});
    await f.save('x', {resumable});
    assert((await meta(f)).kmsKeyName?.startsWith(KMS));
  }
});

feature('upload.checksum_ok', async () => {
  const b = await bucket('up-sum');
  for (const resumable of [false, true]) {
    for (const validation of ['md5', 'crc32c', true, false]) {
      eq(Number((await put(b, `${resumable}-${validation}`, DATA, {resumable, validation})).metadata.size), DATA.length);
    }
  }
  const md5Hash = createHash('md5').update('x').digest('base64');
  await put(b, 'sent', 'x', {metadata: {md5Hash, crc32c: crc32c(Buffer.from('x')).toString()}});
  // The checksum tools the package exports, against the server's values.
  const {crc32c: want, md5Hash: md5} = (await meta(b.file('true-md5')));
  const sum = crc32c(DATA);
  assert(sum.validate(want!) && sum.validate(sum.toBuffer()) && sum.validate(sum.valueOf()) && sum.validate(CRC32C.from(want!)));
  eq([sum.toJSON(), (await CRC32C.fromFile(localFile('crc', DATA))).toString(), CRC32C.from(sum.toBuffer()).valueOf()], [want, want, sum.valueOf()]);
  const v = new HashStreamValidator({crc32c: true, md5: true, crc32cExpected: want, md5Expected: md5});
  await pipeline(Readable.from(pieces()), v.resume());
  eq([v.crc32c, v.md5Digest, v.test('crc32c', want!)], [want, md5, true]);
});

const brokenChecksum = () => ({update() {}, validate: () => false, toString: () => 'AAAAAA=='});

feature('upload.checksum_mismatch', async () => {
  const b = await bucket('up-badsum');
  const md5Hash = createHash('md5').update('other').digest('base64');
  await raises(400, put(b, 'o', 'x', {metadata: {md5Hash}}));
  await raises(400, put(b, 'o', 'x', {metadata: {crc32c: 'AAAAAA=='}}));
  await raises(400, put(b, 'o', 'x', {metadata: {md5Hash}, resumable: true}));
  eq(await exists(b.file('o')), false);
  // The SDK's own validation deletes the object it has just written.
  await raises('FILE_NO_UPLOAD', b.file('o', {crc32cGenerator: brokenChecksum}).save('x', {resumable: false}));
  eq(await exists(b.file('o')), false);
});

feature('upload.precondition_create', async () => {
  const b = await bucket('up-create');
  for (const resumable of [false, true]) {
    const options = {resumable, preconditionOpts: {ifGenerationMatch: 0}};
    await put(b, `o-${resumable}`, 'x', options);
    await raises(412, put(b, `o-${resumable}`, 'x', options));
  }
});

feature('upload.precondition_overwrite', async () => {
  const b = await bucket('up-cas');
  const old = generation(await put(b, 'o'));
  const now = generation(await put(b, 'o', 'new', {preconditionOpts: {ifGenerationMatch: old}}));
  for (const preconditionOpts of [{ifGenerationMatch: old}, {ifGenerationNotMatch: now}, {ifMetagenerationMatch: 9}, {ifMetagenerationNotMatch: 1}]) {
    const status = Object.keys(preconditionOpts)[0].endsWith('NotMatch') ? 304 : 412;
    await raises(status, put(b, 'o', 'x', {preconditionOpts}));
    await raises(status, b.file('o', {preconditionOpts}).save('x', {resumable: true}));
  }
  await b.file('o', {generation: now}).save('newer', {resumable: false}); // a generation on the object is a condition, too
  eq(await text(b.file('o')), 'newer');
});

feature('upload.gzip', async () => {
  const b = await bucket('up-gzip');
  for (const [name, options] of Object.entries<SaveOptions>({
    'o': {gzip: true}, 'auto.txt': {gzip: 'auto'}, 'resumable': {gzip: true, resumable: true, chunkSize: CHUNK}, 'auto.png': {gzip: 'auto'},
  })) {
    const m = await meta(await put(b, name, DATA, options));
    eq(m.contentEncoding, name === 'auto.png' ? undefined : 'gzip');
    eq(Number(m.size) < DATA.length, name !== 'auto.png');
  }
  assert(gunzipSync(await read(b.file('o'), {decompress: false})).equals(DATA));
});

feature('upload.overwrite', async () => {
  const b = await bucket('up-over');
  const first = generation(await put(b, 'o', '1'));
  assert(generation(await put(b, 'o', '2')) > first);
  eq(await text(b.file('o')), '2');
});

// ---- downloads ----

feature('download.bytes', async () => {
  const f = await put(await bucket('down'), 'o', DATA);
  assert((await read(f)).equals(DATA));
  const viaCallback = await new Promise<Buffer>((resolve, reject) => f.download((err, data) => err ? reject(err) : resolve(data)));
  assert(viaCallback.equals(DATA));
});

feature('download.file', async () => {
  const b = await bucket('down-file');
  const destination = join(tmp, 'down-file');
  for (const data of [DATA, Buffer.alloc(0)]) {
    await (await put(b, 'o', data)).download({destination});
    assert(readFileSync(destination).equals(data));
  }
});

feature('download.stream', async () => {
  const f = await put(await bucket('down-stream'), 'o', DATA);
  const parts: Buffer[] = [];
  const r = f.createReadStream();
  const response = once(r, 'response');
  for await (const part of r) parts.push(part);
  await response;
  assert(parts.length > 10, `only ${parts.length} parts`);
  assert(Buffer.concat(parts).equals(DATA));
});

feature('download.range', async () => {
  const f = await put(await bucket('down-range'), 'o', '0123456789');
  eq([await text(f, {start: 2, end: 4}), await text(f, {start: 7}), await text(f, {end: 1})], ['234', '789', '01']);
  await raises(416, read(f, {start: 10}));
});

feature('download.suffix', async () => {
  eq(await text(await put(await bucket('down-suffix'), 'o', '0123456789'), {end: -3}), '789');
});

feature('download.chunked', async () => {
  const f = await put(await bucket('down-chunked'), 'o', DATA);
  const parts = [];
  for (let start = 0; start < DATA.length; start += MB) parts.push(await buffer(f.createReadStream({start, end: start + MB - 1})));
  eq(parts.length, 4);
  assert(Buffer.concat(parts).equals(DATA));
}, 'ranged createReadStream calls; no seekable reader in this SDK');

feature('download.generation', async () => {
  const b = await bucket('down-gen', {versioning: {enabled: true}});
  const old = generation(await put(b, 'o', 'old'));
  await put(b, 'o', 'new');
  eq([await text(b.file('o', {generation: old})), await text(b.file('o'))], ['old', 'new']);
});

const gzipped = async (name: string) => put(await bucket(name), 'o', gzipSync(DATA), {metadata: {contentEncoding: 'gzip', contentType: 'text/plain'}});

feature('download.gzip_transcoded', async () => {
  const f = await gzipped('down-gz');
  assert((await read(f)).equals(DATA));
  const r = await http('GET', f.publicUrl()); // the SDK decompresses itself; this is the server doing it
  eq([r.headers['content-encoding'], r.body.length], [undefined, String(DATA).length]);
});

feature('download.gzip_raw', async () => {
  assert((await read(await gzipped('down-gzraw'), {decompress: false})).equals(gzipSync(DATA)));
});

feature('download.checksum', async () => {
  const b = await bucket('down-sum');
  const f = await put(b, 'o', DATA);
  for (const validation of ['md5', 'crc32c', true, false] as const) assert((await read(f, {validation})).equals(DATA));
  await raises('CONTENT_DOWNLOAD_MISMATCH', read(b.file('o', {crc32cGenerator: brokenChecksum})));
  await b.combine([f, f], 'composite');
  await raises('MD5_NOT_AVAILABLE', read(b.file('composite'), {validation: 'md5'}));
});

feature('download.precondition', async () => {
  const b = await bucket('down-cond');
  const now = generation(await put(b, 'o'));
  const get = (preconditionOpts: object) => b.file('o', {preconditionOpts}).getMetadata();
  eq((await get({ifGenerationMatch: now, ifMetagenerationMatch: 1}))[0].size, '4');
  await raises(412, get({ifGenerationMatch: 1}));
  await raises(304, get({ifGenerationNotMatch: now}));
  await raises(304, get({ifMetagenerationNotMatch: 1}));
}, 'metadata reads only; download and createReadStream ignore preconditionOpts');

feature('download.missing', async () => {
  const f = (await bucket('down-missing')).file('nope');
  await raises(404, read(f));
  await raises(404, read(f, {destination: join(tmp, 'nope')}));
  eq(existsSync(join(tmp, 'nope')), false);
});

// ---- object metadata ----

feature('object.get', async () => {
  const b = await bucket('obj-get');
  await put(b, 'o');
  const [f] = await b.file('o').get();
  const m = f.metadata;
  assert(m.generation && m.etag && m.timeCreated && m.updated && m.selfLink);
  eq([m.id, m.metageneration, m.size, m.storageClass, m.bucket], [`${b.name}/o/${m.generation}`, '1', '4', 'STANDARD', b.name]);
  eq((await http('GET', m.mediaLink!)).body, 'data');
  assert((await f.getMetadata({projection: 'full'}))[0].owner?.entity);
});

feature('object.exists', async () => {
  const b = await bucket('obj-exists');
  eq([await exists(await put(b, 'o')), await exists(b.file('p'))], [true, false]);
});

feature('object.update', async () => {
  const f = await put(await bucket('obj-update'), 'o');
  await f.setMetadata({metadata: {k: 'v'}, cacheControl: 'no-store', contentType: 'x/y'});
  const m = await meta(f);
  eq([m.metadata, m.cacheControl, m.contentType, m.metageneration], [{k: 'v'}, 'no-store', 'x/y', '2']);
});

feature('object.metadata_remove', async () => {
  const f = await put(await bucket('obj-unset'), 'o', 'x', {metadata: {metadata: {a: '1', b: '2'}, cacheControl: 'no-store'}});
  await f.setMetadata({metadata: {a: null}});
  eq((await meta(f)).metadata, {b: '2'});
  await f.setMetadata({metadata: null, cacheControl: null} as unknown as FileMetadata);
  const m = await meta(f);
  eq([m.metadata, m.cacheControl], [undefined, undefined]);
});

feature('object.precondition', async () => {
  const f = await put(await bucket('obj-cond'), 'o');
  await raises(412, f.setMetadata({contentType: 'x/y'}, {ifMetagenerationMatch: 9}));
  await raises(412, f.makePrivate({preconditionOpts: {ifMetagenerationMatch: 9}}));
  await f.setMetadata({contentType: 'x/y'}, {ifMetagenerationMatch: 1, ifGenerationMatch: generation(f)});
  await raises(412, f.bucket.file('o', {preconditionOpts: {ifMetagenerationMatch: 1}}).setMetadata({contentType: 'x/z'}));
});

feature('object.storage_class', async () => {
  const f = await put(await bucket('obj-class'), 'o');
  await f.setStorageClass('nearline');
  eq((await meta(f)).storageClass, 'NEARLINE');
});

feature('object.custom_time', async () => {
  const f = await put(await bucket('obj-time'), 'o');
  await f.setMetadata({customTime: '2024-01-02T00:00:00Z'});
  eq(Date.parse((await meta(f)).customTime!), Date.UTC(2024, 0, 2));
  await raises(400, f.setMetadata({customTime: '2024-01-01T00:00:00Z'}));
});

const contexts = (custom: Record<string, string | null>) =>
  ({custom: Object.fromEntries(Object.entries(custom).map(([k, value]) => [k, value === null ? null : {value}]))});
const contextValues = (m: FileMetadata) => Object.fromEntries(Object.entries(m.contexts?.custom ?? {}).map(([k, c]) => [k, c?.value]));

feature('object.contexts', async () => {
  const b = await bucket('obj-ctx');
  const f = await put(b, 'o', 'x', {metadata: {contexts: contexts({dept: 'hr', tier: '1'})}});
  const m = await meta(f);
  eq(contextValues(m), {dept: 'hr', tier: '1'});
  assert(m.contexts?.custom?.dept?.createTime && m.contexts.custom.dept.updateTime);
  const [full] = await control.viewObjectFullContext({name: control.objectPath('_', b.name, 'o'), contextKey: 'dept'});
  eq([full.type, full.key, full.value, !!full.createTime], ['CUSTOM', 'dept', 'hr', true]);
  await f.setMetadata({contexts: contexts({dept: 'it', tier: null})});
  eq(contextValues(await meta(f)), {dept: 'it'});
  await f.copy('copied', {contexts: {custom: {dept: {value: 'copy'}}}});
  await b.combine([f, f], 'combined', {contexts: {custom: {dept: {value: 'both'}}}});
  eq([contextValues(await meta(b.file('copied'))), contextValues(await meta(b.file('combined')))], [{dept: 'copy'}, {dept: 'both'}]);
  await f.setMetadata({contexts: {custom: null}});
  eq(contextValues(await meta(f)), {});
  await assert.rejects(f.setMetadata({contexts: contexts({k: 'a"b'})}), /Forbidden character/);
});

feature('object.delete', async () => {
  const f = await put(await bucket('obj-del'), 'o');
  await f.delete();
  eq(await exists(f), false);
  await raises(404, f.delete());
  await f.delete({ignoreNotFound: true});
});

feature('object.delete_precondition', async () => {
  const f = await put(await bucket('obj-delcond'), 'o');
  await raises(412, f.delete({ifGenerationMatch: 1}));
  await raises(412, f.delete({ifMetagenerationMatch: 9}));
  await f.delete({ifGenerationMatch: generation(f)});
  eq(await exists(f), false);
});

// ---- listing ----

feature('list.all', async () => {
  const b = await filled('ls', ['b', 'a/2', 'a/1', 'A']);
  eq(await list(b), ['A', 'a/1', 'a/2', 'b']);
  eq(await collect(b.getFilesStream()), ['A', 'a/1', 'a/2', 'b']);
  eq(await list(b, {maxResults: 2}), ['A', 'a/1']);
});

feature('list.prefix', async () => {
  const b = await filled('ls-prefix', ['a/1', 'a/2', 'b']);
  eq([await list(b, {prefix: 'a/'}), await collect(b.getFilesStream({prefix: 'a/'}))], [['a/1', 'a/2'], ['a/1', 'a/2']]);
});

/** Items and common prefixes; the latter are only in the raw response of a single page. */
async function listing(b: Bucket, query: GetFilesOptions) {
  const [files, , response] = await b.getFiles({...query, autoPaginate: false});
  return [names(files), ((MAJOR < 9 ? response : (response as any).data) as {prefixes?: string[]}).prefixes];
}

feature('list.delimiter', async () => {
  eq(await listing(await filled('ls-delim', ['a/1', 'a/2', 'b', 'c/d/e']), {delimiter: '/'}), [['b'], ['a/', 'c/']]);
});

feature('list.trailing_delimiter', async () => {
  const b = await filled('ls-trail', ['dir/', 'dir/x', 'z']);
  eq(await listing(b, {delimiter: '/', includeTrailingDelimiter: true}), [['dir/', 'z'], ['dir/']]);
});

feature('list.paged', async () => {
  const b = await filled('ls-page', [...'abcde']);
  const pages = [];
  let query: GetFilesOptions | null = {maxResults: 2, autoPaginate: false};
  let token: string | undefined;
  while (query) {
    const [files, next]: [File[], GetFilesOptions, unknown] = await b.getFiles(query);
    pages.push(names(files));
    token ??= next?.pageToken;
    query = next;
  }
  eq(pages, [['a', 'b'], ['c', 'd'], ['e']]);
  eq(await list(b, {pageToken: token}), ['c', 'd', 'e']);
});

feature('list.offsets', async () => {
  eq(await list(await filled('ls-off', [...'abcde']), {startOffset: 'b', endOffset: 'd'}), ['b', 'c']);
});

feature('list.glob', async () => {
  eq(await list(await filled('ls-glob', ['a.txt', 'd/b.txt', 'd/c.jpg']), {matchGlob: '**/*.txt'}), ['a.txt', 'd/b.txt']);
});

feature('list.versions', async () => {
  const b = await filled('ls-ver', ['o', 'o'], {versioning: {enabled: true}});
  const [files] = await b.getFiles({versions: true});
  eq(names(files), ['o', 'o']);
  assert(files[0].metadata.timeDeleted && !files[1].metadata.timeDeleted && files[0].generation! < files[1].generation!);
});

feature('list.soft_deleted', async () => {
  const b = await filled('ls-soft', ['o']);
  await b.file('o').delete();
  const [files] = await b.getFiles({softDeleted: true});
  eq(names(files), ['o']);
  assert(files[0].metadata.softDeleteTime && files[0].metadata.hardDeleteTime);
});

feature('list.fields', async () => {
  const b = await filled('ls-fields', ['o', 'p']);
  const [files] = await b.getFiles({fields: 'items(name,size)', maxResults: 5});
  eq(files as unknown, [{name: 'o', size: '4'}, {name: 'p', size: '4'}]); // plain objects in this mode, not File
});

feature('list.folders_as_prefixes', async () => {
  const b = await bucket('ls-folders', HNS);
  await control.createFolder({parent: control.bucketPath('_', b.name), folderId: 'empty/'});
  eq(await listing(b, {delimiter: '/', includeFoldersAsPrefixes: true}), [[], ['empty/']]);
});

feature('list.context_filter', async () => {
  const b = await filled('ls-ctx', ['b']);
  await put(b, 'a', 'x', {metadata: {contexts: contexts({k: 'v'})}});
  eq(await list(b, {filter: 'contexts."k"="v"'}), ['a']);
});

// ---- copy, compose, move ----

feature('copy.same_bucket', async () => {
  const b = await bucket('cp');
  const f = await put(b, 'dir/o', 'x', {contentType: 'a/b', metadata: {metadata: {k: 'v'}}});
  const [c] = await f.copy('c d');
  const m = await meta(c);
  eq([await text(c), m.metadata, m.contentType], ['x', {k: 'v'}, 'a/b']);
  await f.copy(b.file('e'), {predefinedAcl: 'publicRead', userProject: 'payer'});
  eq((await b.file('e').isPublic())[0], true);
});

feature('copy.cross_bucket', async () => {
  const [a, b] = [await bucket('cp-from'), await bucket('cp-to')];
  const f = await put(a, 'o');
  await f.copy(b);
  await f.copy(`gs://${b.name}/url`);
  await f.copy(b.file('file'));
  eq(await list(b), ['file', 'o', 'url']);
  for (const n of await list(b)) eq(await text(b.file(n!)), 'data');
});

feature('copy.override_metadata', async () => {
  const f = await put(await bucket('cp-meta'), 'o', 'x', {contentType: 'a/b', metadata: {metadata: {old: '1'}}});
  await f.copy('c', {contentType: 'c/d', metadata: {new: '2'}, cacheControl: 'no-store', contentDisposition: 'inline', contentEncoding: 'identity'});
  const m = await meta(f.bucket.file('c'));
  eq([m.metadata, m.contentType, m.cacheControl, m.contentDisposition, m.contentEncoding], [{new: '2'}, 'c/d', 'no-store', 'inline', 'identity']);
});

feature('copy.precondition', async () => {
  const b = await filled('cp-cond', ['o', 'c']);
  await raises(412, b.file('o').copy('c', {preconditionOpts: {ifGenerationMatch: 0}}));
  await b.file('o').copy('d', {preconditionOpts: {ifGenerationMatch: 0}});
  eq(await text(b.file('d')), 'data');
});

feature('copy.generation', async () => {
  const b = await bucket('cp-gen', {versioning: {enabled: true}});
  const old = generation(await put(b, 'o', 'old'));
  await put(b, 'o', 'new');
  await b.file('o', {generation: old}).copy(b.file('o'));
  eq(await text(b.file('o')), 'old');
});

feature('rewrite.multi_call', async () => {
  const b = await bucket('rewrite');
  await put(b, 'o', DATA);
  const {storage: s, requests} = intercepted(url => {
    if (url.pathname.includes('/rewriteTo/')) url.searchParams.set('maxBytesRewrittenPerCall', String(MB));
  });
  await s.bucket(b.name).file('o').copy('c');
  eq(requests.map(r => r.url.searchParams.has('rewriteToken')), [false, true, true, true]);
  assert((await read(b.file('c'))).equals(DATA));
}, 'no maxBytesRewrittenPerCall option, so a request interceptor adds it; File.copy follows the tokens itself');

feature('compose.basic', async () => {
  const b = await bucket('compose');
  const sources = [await put(b, '1', 'a'), await put(b, '2', 'b')];
  const [c] = await b.combine(sources, 'c.txt');
  const m = await meta(c);
  eq([await text(c), m.componentCount, m.md5Hash, m.contentType], ['ab', 2, undefined, 'text/plain']);
  await b.combine(['1', 'c.txt'], b.file('kms'), {kmsKeyName: KMS});
  eq(await text(b.file('kms')), 'aab');
  assert((await meta(b.file('kms'))).kmsKeyName?.startsWith(KMS));
});

feature('compose.precondition', async () => {
  const b = await bucket('compose-cond');
  const f = await put(b, 'o');
  await b.combine([b.file('o', {generation: generation(f)})], 'c', {ifGenerationMatch: 0});
  await raises(412, b.combine([f], 'c', {ifGenerationMatch: 0}));
  await raises(404, b.combine([b.file('o', {generation: 1})], 'c'));
}, 'sources are pinned by generation, so a stale one is 404; no objectPreconditions in this SDK');

feature('compose.delete_sources', async () => {
  const b = await bucket('compose-del');
  await b.combine([await put(b, '1'), await put(b, '2')], 'c', {deleteSourceObjects: true});
  eq(await list(b), ['c']);
  const held = await put(b, 'held', 'x', {metadata: {temporaryHold: true}});
  const e = await b.combine([held], 'd', {deleteSourceObjects: true}).then(() => assert.fail('no cleanup error'), e => e);
  assert(e instanceof ComposeCleanupError);
  eq([e.errors.length, e.newFile.name, await list(b)], [1, 'd', ['c', 'd', 'held']]);
}, 'the SDK deletes the sources with separate requests instead of the deleteSourceObjects field');

feature('move.object', async () => {
  const b = await filled('move', ['o', 'p']);
  await b.file('o').moveFileAtomic('m', {preconditionOpts: {ifGenerationMatch: 0}});
  eq([await list(b), await text(b.file('m'))], [['m', 'p'], 'data']);
  await raises(412, b.file('m').moveFileAtomic(b.file('p'), {preconditionOpts: {ifGenerationMatch: 0}}));
  await b.file('m').move('n'); // copy and delete
  await b.file('n').rename('r');
  eq([await list(b), await text(b.file('r'))], [['p', 'r'], 'data']);
});

// ---- versions, soft delete, holds ----

feature('version.lifecycle', async () => {
  const b = await bucket('ver', {versioning: {enabled: true}});
  const f = await put(b, 'o');
  await f.delete();
  eq(await exists(b.file('o')), false);
  const old = b.file('o', {generation: f.metadata.generation});
  eq(await text(old), 'data');
  assert((await old.getMetadata())[0].timeDeleted);
  await old.delete();
  eq(await list(b, {versions: true}), []);
});

feature('soft.restore', async () => {
  const b = await bucket('soft');
  const f = await put(b, 'o');
  await f.delete();
  const [got] = await b.file('o').get({generation: generation(f), softDeleted: true});
  assert(got.metadata.softDeleteTime);
  await raises(412, f.restore({generation: generation(f), ifGenerationMatch: 1}));
  const restored = await f.restore({generation: generation(f), projection: 'full'}) as unknown as FileMetadata; // not a File, despite its type
  assert.notEqual(restored.generation, f.metadata.generation);
  eq(await text(b.file('o')), 'data');
});

for (const [id, hold] of [['hold.temporary', 'temporaryHold'], ['hold.event_based', 'eventBasedHold']]) {
  feature(id, async () => {
    const f = await put(await bucket(id.replace(/\W/, '-').replace('_', '-')), 'o');
    await f.setMetadata({[hold]: true});
    eq((await meta(f))[hold], true);
    await raises(403, f.delete());
    await f.setMetadata({[hold]: false});
    await f.delete();
  });
}

feature('retention.object', async () => {
  const b = await bucket('retention', {enableObjectRetention: true});
  const until = (hours: number) => new Date(Date.now() + hours * HOUR).toISOString();
  const f = await put(b, 'o');
  await f.setMetadata({retention: {mode: 'Unlocked', retainUntilTime: until(1)}});
  eq((await meta(f)).retention?.mode, 'Unlocked');
  assert((await f.getExpirationDate())[0].getTime() > Date.now());
  await raises(403, f.delete());
  await raises(403, f.setMetadata({retention: null}));
  await f.setMetadata({retention: null}, {overrideUnlockedRetention: true});
  await f.delete();
  const locked = await put(b, 'p', 'x', {metadata: {retention: {mode: 'Locked', retainUntilTime: until(1)}}});
  await raises(403, locked.setMetadata({retention: {mode: 'Locked', retainUntilTime: until(0.5)}}, {overrideUnlockedRetention: true}));
});

// ---- encryption ----

const KEY = Buffer.alloc(32, 'k'), KEY2 = Buffer.alloc(32, 'K');

feature('csek.roundtrip', async () => {
  const b = await bucket('csek');
  const f = b.file('o', {encryptionKey: KEY});
  await f.save('secret', {resumable: false});
  eq(await text(b.file('o').setEncryptionKey(KEY)), 'secret');
  eq(await text(b.file('o'), {encryptionKey: KEY}), 'secret');
  const [m] = await b.file('o', {encryptionKey: KEY}).getMetadata();
  eq(m.customerEncryption, {encryptionAlgorithm: 'AES256', keySha256: sha256(KEY)});
  if (MAJOR >= 9) eq(f.encryptionKeyHeaders?.['x-goog-encryption-key-sha256'], sha256(KEY));
  assert(m.md5Hash && m.crc32c);
  assert(!(await meta(f)).md5Hash, 'hashes need the key');
}, MAJOR < 9 ? 'File has no encryptionKeyHeaders' : undefined);

feature('csek.wrong_key', async () => {
  const b = await bucket('csek-wrong');
  await b.file('o', {encryptionKey: KEY}).save('secret', {resumable: false});
  await raises(400, read(b.file('o')));
  await raises(400, read(b.file('o', {encryptionKey: KEY2})));
});

feature('csek.rotate', async () => {
  const b = await bucket('csek-rotate');
  const f = b.file('o', {encryptionKey: KEY});
  await f.save('secret', {resumable: false});
  await f.rotateEncryptionKey(KEY2);
  eq([await text(f), await text(b.file('o', {encryptionKey: KEY2}))], ['secret', 'secret']);
  await raises(400, read(b.file('o', {encryptionKey: KEY})));
  const again = MAJOR < 8 ? b.file('o', {encryptionKey: KEY2}) : f;
  await again.rotateEncryptionKey({kmsKeyName: KMS, preconditionOpts: {ifGenerationMatch: Number((await meta(f)).generation)}});
  assert((await meta(f)).kmsKeyName?.startsWith(KMS));
  eq(await text(b.file('o')), 'secret');
}, MAJOR < 8 ? 'needs a new File between two rotations: the old one keeps sending the customer key next to the KMS key' : undefined);

feature('csek.resumable', async () => {
  const b = await bucket('csek-res');
  await b.upload(localFile('csek', DATA), {destination: 'o', encryptionKey: KEY, chunkSize: CHUNK});
  assert((await read(b.file('o', {encryptionKey: KEY}), {start: 5, end: 9})).equals(DATA.subarray(5, 10)));
  await raises(400, read(b.file('o')));
});

feature('csek.compose_copy', async () => {
  const b = await bucket('csek-copy');
  const f = b.file('o', {encryptionKey: KEY});
  await f.save('x', {resumable: false});
  await f.copy('same');
  eq(await text(b.file('same', {encryptionKey: KEY})), 'x');
  await f.copy(b.file('plain', {encryptionKey: null}));
  if (MAJOR < 8) await raises(400, read(b.file('plain')));
  eq(await text(b.file('plain', MAJOR < 8 ? {encryptionKey: KEY} : {})), 'x');
  await f.copy('kms', {destinationKmsKeyName: KMS});
  eq(await text(b.file('kms')), 'x');
}, 'copy only; Bucket.combine does not send the customer key' + (MAJOR < 8 ? '; a copy cannot drop the key, encryptionKey: null is ignored' : ''));

// ---- access control ----

/** Add, read, change and delete an entry, with the generic methods and the shortcuts per role. */
async function exercise(acl: Acl) {
  const entity = 'user-a@b.c';
  const role = async () => ((await acl.get({entity}))[0] as {role: string}).role;
  eq((await acl.add({entity, role: storage.acl.READER_ROLE}))[0], {entity, role: 'READER'});
  eq(await role(), 'READER');
  eq((await acl.update({entity, role: storage.acl.OWNER_ROLE}))[0], {entity, role: 'OWNER'});
  eq(await role(), 'OWNER');
  await acl.delete({entity});
  await raises(404, role());
  await shortcuts(acl).readers.addUser('a@b.c');
  eq(await role(), 'READER');
  await shortcuts(acl).readers.deleteUser('a@b.c');
  assert(!(await entities(acl)).includes(entity));
}

type Acl = Bucket['acl'];
type Shortcuts = Record<string, (entityId?: string) => Promise<unknown>>;
const shortcuts = (acl: Acl) => acl as unknown as {owners: Shortcuts; readers: Shortcuts; writers: Shortcuts}; // typed as {}
const entities = async (acl: Acl) => ((await acl.get())[0] as {entity: string}[]).map(e => e.entity);

feature('acl.bucket', async () => {
  const b = await filled('acl', ['o']);
  await exercise(b.acl);
  await b.makePublic({includeFiles: true});
  assert((await entities(b.acl)).includes('allUsers'));
  assert((await entities(b.acl.default)).includes('allUsers'));
  eq((await b.file('o').isPublic())[0], true);
  const [files] = await b.makePrivate({includeFiles: true, force: true, metadata: {labels: {a: 'b'}}});
  eq([names(files), (await entities(b.acl)).includes('allUsers'), (await entities(b.file('o').acl)).includes('allUsers')], [['o'], false, false]);
});

feature('acl.default_object', async () => {
  const b = await bucket('acl-default');
  await exercise(b.acl.default);
  await b.acl.default.add({entity: 'user-a@b.c', role: 'READER'});
  assert((await entities((await put(b, 'o')).acl)).includes('user-a@b.c'));
});

feature('acl.object', async () => {
  const b = await bucket('acl-obj', {versioning: {enabled: true}});
  const f = await put(b, 'ö/1');
  await exercise(f.acl);
  await f.makePublic();
  assert((await entities(f.acl)).includes('allUsers'));
  eq((await f.isPublic())[0], true);
  await put(b, 'ö/1');
  assert(((await b.file('ö/1').acl.get({entity: 'allUsers', generation: generation(f)}))[0]), 'ACL of the old generation');
  await f.makePrivate({strict: true, metadata: {contentType: 'a/b'}});
  eq([(await entities(f.acl)).includes('allUsers'), (await meta(f)).contentType], [false, 'a/b']);
}, 'isPublic is only checked for a public object, because the emulator does not enforce access');

feature('acl.entities', async () => {
  const b = await bucket('acl-kinds');
  const {owners, readers, writers} = shortcuts(b.acl);
  await Promise.all([
    readers.addAllUsers(), readers.addAllAuthenticatedUsers(), readers.addDomain('b.c'), readers.addUser('u@b.c'),
    writers.addGroup('g@b.c'), owners.addProject('viewers-123'),
  ]);
  const [all] = await b.acl.get() as unknown as [{entity: string; role: string; projectTeam?: object}[]];
  const role = Object.fromEntries(all.map(e => [e.entity, e.role]));
  eq({...role, 'allUsers': 'READER', 'allAuthenticatedUsers': 'READER', 'domain-b.c': 'READER', 'user-u@b.c': 'READER',
    'group-g@b.c': 'WRITER', 'project-viewers-123': 'OWNER'}, role);
  assert(all.some(e => e.entity.startsWith('project-owners-') && e.projectTeam));
  await Promise.all([
    readers.deleteAllUsers(), readers.deleteAllAuthenticatedUsers(), readers.deleteDomain('b.c'), readers.deleteUser('u@b.c'),
    writers.deleteGroup('g@b.c'), owners.deleteProject('viewers-123'),
  ]);
  assert((await entities(b.acl)).every(e => e.startsWith('project-')));
});

const VIEWER = 'roles/storage.objectViewer';

feature('iam.get_set', async () => {
  const b = await bucket('iam');
  const [p] = await b.iam.getPolicy();
  p.bindings.push({role: VIEWER, members: ['allUsers']});
  await b.iam.setPolicy(p);
  eq((await b.iam.getPolicy({userProject: 'payer'}))[0].bindings.find(x => x.role === VIEWER)?.members, ['allUsers']);
});

feature('iam.etag_conflict', async () => {
  const b = await bucket('iam-etag');
  const [stale] = await b.iam.getPolicy();
  await b.iam.setPolicy((await b.iam.getPolicy())[0]);
  await raises(412, b.iam.setPolicy(stale));
});

feature('iam.conditions', async () => {
  const b = await bucket('iam-cond');
  const [p] = await b.iam.getPolicy({requestedPolicyVersion: 3});
  const condition = {title: 't', description: 'd', expression: 'resource.name.startsWith("x")'};
  p.version = 3;
  p.bindings.push({role: VIEWER, members: ['user:a@b.c'], condition});
  await b.iam.setPolicy(p);
  const [got] = await b.iam.getPolicy({requestedPolicyVersion: 3});
  eq([got.version, got.bindings.find(x => x.condition)?.condition], [3, condition]);
});

feature('iam.test_permissions', async () => {
  const {iam} = await bucket('iam-test');
  eq((await iam.testPermissions(['storage.objects.get', 'storage.objects.list']))[0], {'storage.objects.get': true, 'storage.objects.list': true});
  eq((await iam.testPermissions('storage.buckets.get'))[0], {'storage.buckets.get': true});
});

// ---- signed URLs ----

// The auth library ignores the key file's token_uri and would ask Google for a token. Self-signed tokens need no request.
const auth = new GoogleAuth({keyFile: SA, scopes: 'https://www.googleapis.com/auth/devstorage.full_control'});
auth.useJWTAccessWithScope = true;
const signer = client({authClient: auth});
const soon = () => Date.now() + 300_000;

/** The bucket as seen by a client which can sign. */
const signing = async (name: string, options?: CreateBucketRequest) => signer.bucket((await bucket(name, options)).name);
const v4 = (action: 'read' | 'write' | 'delete' | 'resumable', extra: object = {}) => ({version: 'v4' as const, action, expires: soon(), ...extra});

feature('signed.v4_get', async () => {
  const b = await signing('sig');
  const [url] = await (await put(b, 'a b+é')).getSignedUrl(v4('read', {accessibleAt: new Date()}));
  eq((await http('GET', url)).body, 'data');
  const [listUrl] = await b.getSignedUrl({version: 'v4', action: 'list', expires: soon(), queryParams: {prefix: 'a'}});
  assert.match((await http('GET', listUrl)).body, /<Key>/);
});

feature('signed.v4_put', async () => {
  const f = (await signing('sig-put')).file('o');
  const contentMd5 = createHash('md5').update('x').digest('base64');
  const [url] = await f.getSignedUrl(v4('write', {contentType: 'a/b', contentMd5}));
  eq((await http('PUT', url, 'x', {'Content-Type': 'a/b', 'Content-MD5': contentMd5})).status, 200);
  eq([(await meta(f)).contentType, await text(f)], ['a/b', 'x']);
});

feature('signed.v4_headers_query', async () => {
  const f = (await signing('sig-hdr')).file('o');
  const extensionHeaders = {'x-goog-meta-k': 'v'};
  eq((await http('PUT', (await f.getSignedUrl(v4('write', {extensionHeaders})))[0], 'x', extensionHeaders)).status, 200);
  eq((await meta(f)).metadata, {k: 'v'});
  const [url] = await f.getSignedUrl(v4('read', {responseDisposition: 'attachment; filename=f', responseType: 'q/r', queryParams: {extra: '1'}}));
  const {headers} = await http('GET', url);
  eq([headers['content-disposition'], headers['content-type']], ['attachment; filename=f', 'q/r']);
  const [saveAs] = await f.getSignedUrl(v4('read', {promptSaveAs: 'g.txt'}));
  eq((await http('GET', saveAs)).headers['content-disposition'], 'attachment; filename="g.txt"');
});

feature('signed.v4_resumable', async () => {
  const f = (await signing('sig-res')).file('o');
  const [url] = await f.getSignedUrl(v4('resumable'));
  const start = await http('POST', url, '', {'x-goog-resumable': 'start'});
  eq(start.status, 201);
  eq((await http('PUT', start.headers.location!, 'resumed')).status, 200);
  eq(await text(f), 'resumed');
});

feature('signed.v4_delete', async () => {
  const f = await put(await signing('sig-del'), 'o');
  eq((await http('DELETE', (await f.getSignedUrl(v4('delete')))[0])).status, 204);
  eq(await exists(f), false);
});

feature('signed.v2_get', async () => {
  const f = await put(await signing('sig-v2'), 'o');
  const [url] = await f.getSignedUrl({action: 'read', expires: soon()}); // v2 is the default
  assert.match(url, /GoogleAccessId=/);
  eq((await http('GET', url)).body, 'data');
});

feature('signed.expired', async () => {
  const [url] = await (await put(await signing('sig-exp'), 'o')).getSignedUrl(v4('read', {expires: Date.now() + 1000}));
  await sleep(2200);
  const r = await http('GET', url);
  eq([r.status, /ExpiredToken/.test(r.body)], [400, true]);
  await assert.rejects(signer.bucket('b').file('o').getSignedUrl(v4('read', {expires: 0})), /in the past/);
});

feature('signed.url_styles', async () => {
  const f = await put(await signing('sig-style'), 'o');
  const [url] = await f.getSignedUrl(v4('read', {virtualHostedStyle: true}));
  const {host, pathname, search} = new URL(url);
  eq(host, 'node-sig-style.storage.googleapis.com');
  eq((await http('GET', HOST + pathname + search, '', {Host: host})).body, 'data');
  const [bound] = await f.getSignedUrl(v4('read', {cname: 'https://cdn.test'}));
  assert(bound.startsWith('https://cdn.test/o?'));
  const [hosted] = await f.getSignedUrl(v4('read', {host: 'http://node-sig-style.gcs:4443', cname: 'http://node-sig-style.gcs:4443'}));
  const own = new URL(hosted);
  eq((await http('GET', HOST + own.pathname + own.search, '', {Host: own.host})).body, 'data');
}, 'the bucket-bound host name is only generated; it needs DNS and a load balancer to be served');

async function postForm(url: string, fields: Record<string, string>, data: string) {
  const form = new FormData();
  for (const [k, v] of Object.entries(fields)) form.set(k, v);
  form.set('file', new Blob([data]), 'f');
  return (await fetch(url, {method: 'POST', body: form})).status;
}

feature('signed.post_policy', async () => {
  const b = await signing('sig-post');
  const f = b.file('o');
  const [{url, fields}] = await f.generateSignedPostPolicyV4({expires: soon(), conditions: [['content-length-range', 0, 4]], fields: {'x-goog-meta-k': 'v'}});
  // Since 9.0 the SDK returns just the custom endpoint, without the bucket.
  const target = MAJOR < 9 ? url : `${url}/${b.name}`;
  eq([await postForm(target, fields, 'too long'), await postForm(target, fields, 'fine')], [400, 204]);
  eq([(await meta(f)).metadata, await text(f)], [{k: 'v'}, 'fine']);
  const [v2] = await f.generateSignedPostPolicyV2({
    expires: soon(), contentLengthRange: {min: 0, max: 4}, equals: ['$Content-Type', 'a/b'], startsWith: ['$x-goog-meta-k', 'v'], acl: 'public-read', successStatus: '201',
  });
  const {client_email} = JSON.parse(readFileSync(SA, 'utf8'));
  const form = {
    'key': 'o', 'bucket': b.name, 'Content-Type': 'a/b', 'x-goog-meta-k': 'v2', 'acl': 'public-read', 'success_action_status': '201',
    'GoogleAccessId': client_email, 'policy': v2.base64, 'signature': v2.signature,
  };
  eq([await postForm(target, form, 'too long'), await postForm(target, form, 'two')], [400, 201]);
  eq([(await meta(f)).metadata, await text(f)], [{k: 'v2'}, 'two']);
}, MAJOR < 9 ? undefined : 'the bucket is appended to the generated URL, which lacks it with a custom endpoint');

// ---- other resources ----

feature('notification.crud', async () => {
  const b = await bucket('notif');
  const [n] = await b.createNotification('topic', {customAttributes: {a: 'b'}, eventTypes: ['OBJECT_FINALIZE'], objectNamePrefix: 'p/', payloadFormat: 'NONE'});
  const [m] = await b.notification(n.id!).getMetadata();
  eq([m.topic, m.custom_attributes, m.event_types, m.object_name_prefix, m.payload_format],
    [`//pubsub.googleapis.com/projects/${PROJECT}/topics/topic`, {a: 'b'}, ['OBJECT_FINALIZE'], 'p/', 'NONE']);
  assert(m.etag && m.selfLink);
  await b.notification('projects/other/topics/t').create();
  const [listed] = await b.getNotifications();
  eq(listed.map(x => x.metadata.payload_format).sort(), ['JSON_API_V1', 'NONE']);
  await n.delete();
  eq((await n.exists())[0], false);
  await raises(404, b.notification(n.id!).get());
});

feature('hmac.crud', async () => {
  const mail = 'node@x.iam.gserviceaccount.com';
  const [key, secret, response] = await storage.createHmacKey(mail);
  const {accessId, state, serviceAccountEmail, projectId, etag, timeCreated, id} = key.metadata;
  eq([secret.length, response.secret, state, serviceAccountEmail, projectId], [40, secret, 'ACTIVE', mail, PROJECT]);
  if (MAJOR >= 9) eq(key.secret, secret);
  assert(etag && timeCreated && id);
  const ids = async (query: object) => (await storage.getHmacKeys({serviceAccountEmail: mail, ...query}))[0].map(k => k.metadata.accessId);
  eq(await ids({}), [accessId]);
  const stream = storage.getHmacKeysStream as (query: object) => Readable;
  eq((await stream.call(storage, {serviceAccountEmail: mail}).toArray()).length, 1);
  await raises(400, key.delete());
  await key.setMetadata({state: 'INACTIVE'});
  const again = storage.hmacKey(accessId!, {projectId: PROJECT});
  eq((await again.getMetadata())[0].state, 'INACTIVE');
  await again.delete();
  eq((await again.get())[0].metadata.state, 'DELETED');
  eq([await ids({}), await ids({showDeletedKeys: true})], [[], [accessId]]);
}, MAJOR < 9 ? 'the secret is only returned next to the key, HmacKey has no secret' : undefined);

feature('project.service_account', async () => {
  assert.match((await storage.getServiceAccount())[0].emailAddress!, /@/);
});

na('batch.requests', 'no batch class or option among the exports; Bucket.deleteFiles sends one request per object');

// ---- transfer helpers ----

function tree(name: string, files: string[]) {
  const dir = join(tmp, name);
  mkdirSync(join(dir, 'sub'), {recursive: true});
  for (const f of files) writeFileSync(join(dir, f), f);
  return dir;
}

feature('transfer.upload_many', async () => {
  const b = await bucket('tm-up');
  const tm = new TransferManager(b);
  const files = ['f0', 'f1', 'f2', 'sub/f3'];
  const dir = tree('tm-up', files);
  const strip = {customDestinationBuilder: (path: string) => path.slice(dir.length + 1)};
  await tm.uploadManyFiles(dir, {...strip, prefix: 'all', concurrencyLimit: 2, passthroughOptions: {metadata: {metadata: {k: 'v'}}}});
  eq(await list(b), files.map(f => 'all/' + f));
  const m = await meta(b.file('all/sub/f3'));
  eq([m.metadata, await text(b.file('all/sub/f3'))], [{k: 'v'}, 'sub/f3']);
  const one = [join(dir, 'f0')];
  eq((await tm.uploadManyFiles(one, {...strip, skipIfExists: true})).length, 1);
  await raises(412, tm.uploadManyFiles(one, {...strip, skipIfExists: true}));
});

feature('transfer.download_many', async () => {
  const b = await filled('tm-down', ['d/a', 'd/b', 'd/sub/c', '../evil']);
  const tm = new TransferManager(b);
  const destination = join(tmp, 'tm-down');
  type Result = {skipped: boolean; reason?: string}[];
  const get = async (what: string | string[] | File[], options = {}) =>
    (await tm.downloadManyFiles(what as string, {passthroughOptions: {destination}, ...options}) as unknown as Result).map(r => r.reason ?? r.skipped);
  eq(await get('d/', {stripPrefix: 'd/', concurrencyLimit: 2}), [false, false, false]);
  eq(readFileSync(join(destination, 'sub/c'), 'utf8'), 'data');
  eq(await get(['d/a', '../evil', 'missing']), [false, 'PATH_TRAVERSAL', 'DOWNLOAD_ERROR']);
  eq(await get([b.file('d/a'), b.file('d/b')], {skipIfExists: true}), ['ALREADY_EXISTS', false]);
});

const BIG = Buffer.alloc(33 * MB, DATA);

/**
 * The SDK's XML multipart helper talks to https://<bucket>.<host without port>/. Its requests go through
 * the auth client's transporter, whose interceptors are the documented place for such overrides.
 * The helper also expects a string, but gaxios turns the documented application/xml response into a Blob.
 */
function multipartClient() {
  const authClient = new PassThroughClient();
  const requests: string[] = [];
  const gaxios = MAJOR < 8 ? (authClient as any).gaxios as typeof authClient.transporter : authClient.transporter;
  gaxios.interceptors.request.add({
    resolved: async r => {
      const url = new URL(r.url); // a string in 7.x
      const [name] = url.hostname.split('.');
      if (url.protocol === 'https:') r.url = new URL(`/${name}${url.pathname}${url.search}`, HOST);
      r.responseType = 'text';
      requests.push(`${r.method} ${url.search.replace(/=[^&]*/g, '')}`);
      return r;
    },
  });
  return {storage: client({authClient}), requests};
}

feature('transfer.chunked_upload', async () => {
  const b = await bucket('tm-mpu');
  const {storage: s, requests} = multipartClient();
  const tm = new TransferManager(s.bucket(b.name));
  const path = localFile('tm-mpu', BIG.subarray(0, 12 * MB + 1));
  const options = {chunkSizeBytes: 5 * MB, concurrencyLimit: 2, uploadName: 'o'};
  await tm.uploadFileInChunks(path, {...options, headers: {'Content-Type': 'a/b', 'x-goog-meta-k': 'v'}, validation: 'md5'});
  eq(requests, ['POST ?uploads', ...Array(3).fill('PUT ?partNumber&uploadId'), 'POST ?uploadId']);
  const m = await meta(b.file('o'));
  eq([m.contentType, m.metadata], ['a/b', {k: 'v'}]);
  assert((await read(b.file('o'))).equals(BIG.subarray(0, 12 * MB + 1)));

  // A failed part aborts the upload.
  requests.length = 0;
  await fault({method: 'PUT', path: '/tm-mpu-broken?partNumber=2', status: 400});
  const e = await tm.uploadFileInChunks(path, {...options, uploadName: 'tm-mpu-broken'}).catch(e => e);
  if (MAJOR < 9) eq(e, undefined);
  else assert(e instanceof MultiPartUploadError);
  eq([requests.at(-1), await list(b)], ['DELETE ?uploadId', ['o']]);
}, 'needs an interceptor on the auth client: it redirects the hard-coded https://<bucket>.<host> URL and sets responseType, without which the SDK cannot parse an application/xml response' +
  (MAJOR < 9 ? '; after a failed part the SDK aborts the upload, but reports no error' : ''));

feature('transfer.chunked_download', async () => {
  const b = await bucket('tm-ranges');
  await put(b, 'o', BIG); // below 32 MiB the SDK uses a single request
  const {storage: s, requests} = intercepted();
  const tm = new TransferManager(s.bucket(b.name));
  const destination = join(tmp, 'tm-ranges');
  const result = await tm.downloadFileInChunks('o', {destination, chunkSizeBytes: 8 * MB, concurrencyLimit: 3});
  assert(result && result[0].equals(BIG));
  assert(readFileSync(destination).equals(BIG));
  eq(requests.filter(r => new Headers(r.headers).has('range')).length, 5);
  eq(await tm.downloadFileInChunks(b.file('o'), {destination, chunkSizeBytes: 16 * MB, noReturnData: true, validation: 'crc32c'}), undefined);
});

// ---- folders ----

const {ABORTED, ALREADY_EXISTS, FAILED_PRECONDITION, NOT_FOUND} = grpc.status;

/** The paging streams of google-gax start with a 'data' listener only; toArray() or for await would wait forever. */
async function paged(stream: Transform) {
  const items: {name: string}[] = [];
  await finished(stream.on('data', x => items.push(x)));
  return items;
}

feature('folder.crud', async () => {
  const b = await bucket('folders', HNS);
  const parent = control.bucketPath('_', b.name);
  const path = (id: string) => control.folderPath('_', b.name, id);
  const [f] = await control.createFolder({parent, folderId: 'a/'});
  eq([f.name, Number(f.metageneration), !!f.createTime], [`projects/_/buckets/${b.name}/folders/a/`, 1, true]);
  await raises(ALREADY_EXISTS, control.createFolder({parent, folderId: 'a/'}));
  await assert.rejects(control.createFolder({parent, folderId: 'b/c/'}));
  await control.createFolder({parent, folderId: 'b/c/', recursive: true});
  eq((await control.getFolder({name: path('b/c/'), ifMetagenerationMatch: 1}))[0].name, path('b/c/'));
  await raises(FAILED_PRECONDITION, control.getFolder({name: path('b/c/'), ifMetagenerationMatch: 9}));
  await raises(ABORTED, control.getFolder({name: path('b/c/'), ifMetagenerationNotMatch: 1}));

  eq(names((await control.listFolders({parent}))[0]), ['a/', 'b/', 'b/c/'].map(path));
  eq(names((await control.listFolders({parent, prefix: 'b/'}))[0]), ['b/', 'b/c/'].map(path));
  eq(names((await control.listFolders({parent, delimiter: '/'}))[0]), ['a/', 'b/'].map(path));
  eq(names(await paged(control.listFoldersStream({parent, lexicographicStart: 'b/', lexicographicEnd: 'b/c/'}))), ['b/'].map(path));
  eq(names(await Array.fromAsync(control.listFoldersAsync({parent, pageSize: 2}))), ['a/', 'b/', 'b/c/'].map(path));
  const [page, next] = await control.listFolders({parent, pageSize: 2}, {autoPaginate: false});
  eq([...names(page), '-', ...names((await control.listFolders(next!, {autoPaginate: false}))[0])], [path('a/'), path('b/'), '-', path('b/c/')]);

  await raises(FAILED_PRECONDITION, control.deleteFolder({name: path('b/')}));
  await control.deleteFolder({name: path('a/')});
  await raises(NOT_FOUND, control.getFolder({name: path('a/')}));
  await put(b, 'b/c/o');
  const [op] = await control.deleteFolderRecursive({name: path('b/')});
  await op.promise();
  eq([(await control.listFolders({parent}))[0], await list(b)], [[], []]);
});

feature('folder.rename', async () => {
  const b = await bucket('rename', HNS);
  const parent = control.bucketPath('_', b.name);
  const old = control.folderPath('_', b.name, 'old/');
  await control.createFolder({parent, folderId: 'old/'});
  await put(b, 'old/x');
  const [op] = await control.renameFolder({name: old, destinationFolderId: 'new/'});
  const [f, operation] = await op.promise();
  eq([f.name, await list(b), await text(b.file('new/x'))], [control.folderPath('_', b.name, 'new/'), ['new/x'], 'data']);
  eq([operation.sourceFolderId, operation.destinationFolderId], ['old/', 'new/']);
  await raises(NOT_FOUND, control.getFolder({name: old}));

  // The operation can be looked up again by its name.
  const again = await control.checkRenameFolderProgress(op.name!);
  eq([again.done, (again.result as {name: string}).name], [true, f.name]);
});

feature('managed_folder.crud', async () => {
  const b = await bucket('managed', {iamConfiguration: {uniformBucketLevelAccess: {enabled: true}}});
  const parent = control.bucketPath('_', b.name);
  const path = (id: string) => control.managedFolderPath('_', b.name, id);
  const name = path('a/');
  const [f] = await control.createManagedFolder({parent, managedFolderId: 'a/'});
  eq([f.name, Number(f.metageneration), !!f.createTime], [`projects/_/buckets/${b.name}/managedFolders/a/`, 1, true]);
  await raises(ALREADY_EXISTS, control.createManagedFolder({parent, managedFolderId: 'a/'}));
  await control.createManagedFolder({parent, managedFolderId: 'b/'});
  eq((await control.getManagedFolder({name}))[0].name, name);
  eq(names((await control.listManagedFolders({parent}))[0]), ['a/', 'b/'].map(path));
  eq(names(await paged(control.listManagedFoldersStream({parent, prefix: 'b'}))), ['b/'].map(path));
  eq(names(await Array.fromAsync(control.listManagedFoldersAsync({parent, pageSize: 1}))), ['a/', 'b/'].map(path));

  const [policy] = await control.getIamPolicy({resource: name});
  const bindings = [{role: 'roles/storage.objectViewer', members: ['allUsers']}];
  await control.setIamPolicy({resource: name, policy: {...policy, bindings}});
  eq((await control.getIamPolicy({resource: name}))[0].bindings?.map(({role, members}) => ({role, members})), bindings);
  eq((await control.testIamPermissions({resource: name, permissions: ['storage.objects.get']}))[0].permissions, ['storage.objects.get']);
  const policies = {'us-central1-a': {rapidCacheId: 'us-central1-a', ingestOnWrite: 'INGEST_ON_WRITE_ENABLED' as const}};
  await control.updateManagedFolder({managedFolder: {name, rapidCacheConfig: {policies}}, updateMask: {paths: ['rapid_cache_config']}});
  eq((await control.getManagedFolder({name}))[0].rapidCacheConfig?.policies, policies);

  await put(b, 'a/x');
  await raises(FAILED_PRECONDITION, control.deleteManagedFolder({name}));
  await control.deleteManagedFolder({name, allowNonEmpty: true});
  await raises(NOT_FOUND, control.getManagedFolder({name}));
  eq(await list(b), ['a/x']);
});

feature('folder.storage_layout', async () => {
  // This control client also has the bucket methods of google.storage.v2.
  const [b] = await control.createBucket({parent: 'projects/_', bucketId: 'node-layout', bucket: {
    project: control.projectPath(PROJECT), location: 'EUROPE-WEST1', hierarchicalNamespace: {enabled: true}, iamConfig: {uniformBucketLevelAccess: {enabled: true}},
  }});
  const name = control.storageLayoutPath('_', 'node-layout');
  const [layout] = await control.getStorageLayout({name});
  eq([layout.name, layout.location, layout.locationType, layout.hierarchicalNamespace?.enabled], [`${b.name}/storageLayout`, 'EUROPE-WEST1', 'region', true]);
  const [flat] = await control.getStorageLayout({name: control.storageLayoutPath('_', (await bucket('layout-flat')).name)});
  eq([flat.location, flat.locationType, !!flat.hierarchicalNamespace?.enabled], ['US', 'multi-region', false]);
  await raises(NOT_FOUND, control.getStorageLayout({name: control.storageLayoutPath('_', 'node-nope')}));

  const parent = control.projectPath(PROJECT);
  const prefix = {parent, prefix: 'node-layout'};
  eq(names((await control.listBuckets(prefix))[0]), [b.name, `${b.name}-flat`]);
  eq((await paged(control.listBucketsStream(prefix))).length, 2);
  eq((await Array.fromAsync(control.listBucketsAsync(prefix))).length, 2);
  await control.updateBucket({bucket: {name: b.name, labels: {a: 'b'}, retentionPolicy: {retentionDuration: {seconds: 1}}}, updateMask: {paths: ['labels', 'retention_policy']}});
  const [{labels, metageneration}] = await control.getBucket({name: b.name});
  eq([labels, Number(metageneration)], [{a: 'b'}, 2]);
  eq((await control.lockBucketRetentionPolicy({bucket: b.name, ifMetagenerationMatch: metageneration}))[0].retentionPolicy?.isLocked, true);
  await control.deleteBucket({name: b.name});
  await raises(NOT_FOUND, control.getBucket({name: b.name}));
});

const noObjects = 'no gRPC transport in @google-cloud/storage, and @google-cloud/storage-control has bucket methods only, no ';
na('append.upload', noObjects + 'bidiWriteObject');
na('append.takeover', noObjects + 'bidiWriteObject');
na('read.multi_range', noObjects + 'bidiReadObject');

// ---- client behaviour ----

feature('client.emulator_env', async () => {
  process.env.GOOGLE_CLOUD_PROJECT = PROJECT;
  const s = new Storage({authClient: new PassThroughClient()});
  eq(s.apiEndpoint, HOST);
  const [b] = await s.createBucket('node-env');
  eq(await text(await put(b, 'o')), 'data');
  await b.file('p').save('resumable');
  eq(await list(b), ['o', 'p']);
}, 'requests need credentials even with the variable, so authClient: new PassThroughClient() is required');

feature('client.endpoint_option', async () => {
  delete process.env.STORAGE_EMULATOR_HOST;
  const {storage: s, requests} = intercepted(undefined, {apiEndpoint: HOST + '/', userAgent: 'matrix/1', timeout: 10_000});
  process.env.STORAGE_EMULATOR_HOST = HOST;
  const [b] = await s.createBucket('node-endpoint');
  await b.file('p').save('resumable');
  eq([s.apiEndpoint, await text(await put(b, 'o')), await list(b)], [HOST, 'data', ['o', 'p']]);
  assert(requests.every(r => new Headers(r.headers).get('user-agent')?.startsWith('matrix/1')));
});

feature('client.error_details', async () => {
  const e = await raises(404, storage.bucket('node-nope').getMetadata());
  eq([e.code, e.status, e.errors[0].reason], [404, MAJOR < 9 ? undefined : 404, 'notFound']);
  assert.match(e.message, /does not exist/);
}, MAJOR < 9 ? 'the HTTP status is only in code, there is no status' : undefined);

/** Own clients: SDK calls switch retries of their client off and on. */
const retrying = (retryOptions: StorageOptions['retryOptions'] = {}) =>
  client({retryOptions: {maxRetries: 3, retryDelayMultiplier: 1.1, maxRetryDelay: 1, totalTimeout: 20, ...retryOptions}}).bucket('node-retry');

feature('client.retry', async () => {
  const b = await bucket('retry');
  await put(b, 'retry-me');
  await fault({method: 'GET', path: 'node-retry/o/retry-me', status: 503, times: 2});
  eq((await retrying().file('retry-me').getMetadata())[0].size, '4');
  await fault({method: 'POST', path: 'name=retry-simple', status: 503, times: 2});
  await retrying().file('retry-simple').save('x', {resumable: false, preconditionOpts: {ifGenerationMatch: 0}});
  // Not idempotent without a precondition, unless configured otherwise.
  await fault({method: 'POST', path: 'name=retry-always', status: 503, times: 1});
  await raises(503, retrying().file('retry-always').save('x', {resumable: false}));
  await fault({method: 'POST', path: 'name=retry-always', status: 503, times: 2});
  await retrying({idempotencyStrategy: IdempotencyStrategy.RetryAlways}).file('retry-always').save('x', {resumable: false});
  eq(await list(b), ['retry-always', 'retry-me', 'retry-simple']);
  const never = {idempotencyStrategy: IdempotencyStrategy.RetryNever};
  for (const options of [{autoRetry: false}, never, {retryableErrorFn: () => false}]) {
    await fault({method: 'GET', path: 'node-retry/o/retry-me', status: 503});
    const get = retrying(options).file('retry-me').getMetadata();
    if (MAJOR < 9 && options === never) await get; // applies to writes only
    else await raises(503, get);
  }
  await fault({method: 'POST', path: 'name=retry-never', status: 503});
  await raises(503, retrying(never).file('retry-never').save('x', {resumable: false, preconditionOpts: {ifGenerationMatch: 0}}));
  await fault({method: 'PUT', path: 'node-retry/o?', status: 503});
  await retrying({idempotencyStrategy: IdempotencyStrategy.RetryConditional}).file('retry-chunk').save(DATA, {chunkSize: MB, preconditionOpts: {ifGenerationMatch: 0}});
  assert((await read(b.file('retry-chunk'))).equals(DATA));
}, MAJOR < 9 ? 'reads are retried with IdempotencyStrategy.RetryNever too' : undefined);

feature('client.retry_download', async () => {
  const f = await put(await bucket('retry-down'), 'broken', DATA);
  await fault({method: 'GET', path: 'node-retry-down/o/broken', truncate: MB});
  if (MAJOR < 8) eq(await Promise.race([read(f), sleep(3000, 'waiting')]), 'waiting'); // node-fetch 2 does not notice
  else await assert.rejects(read(f));
  assert((await read(f)).equals(DATA));
  notAvailable(`createReadStream and download never resume: a connection dropped mid-body ${MAJOR < 8 ? 'leaves the call waiting forever' : 'is reported as an error'}`);
});

feature('client.concurrency', async () => {
  const b = await bucket('parallel');
  const got = await Promise.all(Array.from({length: 20}, async (_, i) => text(await put(b, `o${i}`, String(i)))));
  eq(got, Array.from({length: 20}, (_, i) => String(i)));
});

// ---- report ----

emit('sdk', {name: '@google-cloud/storage', version});
const b = storage.bucket('b');
surface('Storage', storage, Storage);
surface('Bucket', b, Bucket);
surface('File', b.file('f'), File);
surface('Acl', b.acl);
for (const [role, methods] of Object.entries(shortcuts(b.acl)).filter(([k]) => /^(owners|readers|writers)$/.test(k))) {
  for (const m of Object.keys(methods)) emit('surface', `Acl.${role}.${m}`);
}
surface('Iam', b.iam);
surface('HmacKey', storage.hmacKey('k'));
surface('Notification', b.notification('n'));
surface('Channel', storage.channel('c', 'r'));
surface('TransferManager', new TransferManager(b));
surface('CRC32C', new CRC32C(), CRC32C);
surface('HashStreamValidator', new HashStreamValidator());
for (const s of Object.keys(IdempotencyStrategy).filter(k => isNaN(Number(k)))) emit('surface', `IdempotencyStrategy.${s}`);
surface('StorageControlClient', control);
await run();
await control.close();
