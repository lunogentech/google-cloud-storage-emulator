/// google_cloud_storage (Dart) against the emulator.
library;

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:crypto/crypto.dart';
import 'package:google_cloud_protobuf/protobuf.dart';
import 'package:google_cloud_rpc/retry.dart';
import 'package:google_cloud_storage/google_cloud_storage.dart';
import 'package:googleapis_auth/auth_io.dart';
import 'package:http/http.dart' as http;
import 'package:http/io_client.dart';

import 'harness.dart';

final host = Platform.environment['STORAGE_EMULATOR_HOST']!;
const project = 'dart-project';
final storage = Storage(projectId: project);
const mb = 1 << 20;
final data = Uint8List.fromList([for (var i = 0; i < 3 * mb; i++) i & 255, ...utf8.encode('tail')]);
final small = utf8.encode('data');
const kms = 'projects/p/locations/us/keyRings/r/cryptoKeys/k';
const day = Duration(days: 1);

BigInt big(int i) => BigInt.from(i);
WktTimestamp ts(DateTime t) => t.toTimestamp();
DateTime now() => DateTime.timestamp();

Future<Bucket> bucket(String name, {BucketMetadata? metadata, bool enableObjectRetention = false}) async {
  final b = storage.bucket('dart-$name');
  await b.create(metadata: metadata, enableObjectRetention: enableObjectRetention);
  return b;
}

Future<Bucket> filled(String name, List<String> objects, {BucketMetadata? metadata}) async {
  final b = await bucket(name, metadata: metadata);
  for (final o in objects) {
    await b.object(o).upload(small);
  }
  return b;
}

final versioned = BucketMetadata(versioning: BucketVersioning(enabled: true));

Future<List<String?>> names(Stream<ObjectMetadata> objects) => objects.map((o) => o.name).toList();
Future<List<String?>> bucketNames(Stream<BucketMetadata> buckets) => buckets.map((b) => b.name).toList();

Future<void> fault(Map<String, Object> f) async =>
    eq((await http.post(Uri.parse('$host/_emulator/faults'), body: jsonEncode(f))).statusCode, 204);

/// An HTTP client for `Storage(client:)` that records the requests and can alter response bodies.
final class Spy extends http.BaseClient {
  Spy({http.Client? inner, this.alter}) : _inner = inner ?? http.Client();

  final http.Client _inner;
  final List<int> Function(List<int>)? alter;
  final sent = <http.BaseRequest>[];

  Iterable<http.BaseRequest> matching(String method, String path) => sent.where((r) => r.method == method && '${r.url}'.contains(path));

  @override
  Future<http.StreamedResponse> send(http.BaseRequest request) async {
    sent.add(request);
    final r = await _inner.send(request);
    return alter == null ? r : http.StreamedResponse(r.stream.map(alter!), r.statusCode, headers: r.headers, contentLength: r.contentLength);
  }

  Storage get storage => Storage(projectId: project, client: this);
}

void buckets() {
  feature('bucket.create', () async {
    final b = await storage.createBucket(BucketMetadata(name: 'dart-create'));
    eq((b.name, b.location, b.storageClass, b.metageneration), ('dart-create', 'US', 'STANDARD', BigInt.one));
  });

  feature('bucket.create_options', () async {
    final b = await bucket('options', metadata: BucketMetadata(location: 'EU', storageClass: 'NEARLINE', labels: {'a': 'b'}));
    final got = await b.metadata();
    eq([got.location, got.locationType, got.storageClass, got.labels], ['EU', 'multi-region', 'NEARLINE', {'a': 'b'}]);
  });

  feature('bucket.create_duplicate', () async {
    await bucket('dup');
    await raises<ConflictException>(() => bucket('dup'));
  });

  feature('bucket.create_predefined_acl', () async {
    final b = await bucket('predef');
    await b.patch(BucketMetadataPatchBuilder(), predefinedAcl: 'publicRead', predefinedDefaultObjectAcl: 'authenticatedRead');
    final got = await b.metadata(projection: 'full');
    check(got.acl!.any((e) => e.entity == 'allUsers' && e.role == 'READER'), 'acl ${got.acl}');
    check(got.defaultObjectAcl!.any((e) => e.entity == 'allAuthenticatedUsers'), 'defaultObjectAcl ${got.defaultObjectAcl}');
  }, note: 'createBucket has no predefinedAcl, so patchBucket applies both');

  feature('bucket.get', () async {
    final b = await (await bucket('get')).metadata(projection: 'full');
    check(b.id != null && b.etag != null && b.projectNumber != null && b.selfLink != null && b.generation != null && b.updated != null, '$b');
    check(now().difference(b.timeCreated!.toDateTime()).inSeconds.abs() < 60, '${b.timeCreated}');
    eq((b.kind, b.owner!.entity), ('storage#bucket', 'project-owners-${b.projectNumber}'));
    eq((await storage.bucketMetadata('dart-get', projection: 'noAcl')).acl, null);
  });

  feature('bucket.missing', () async {
    await raises<NotFoundException>(() => storage.bucketMetadata('dart-missing'));
    await raises<NotFoundException>(() => storage.deleteBucket('dart-missing'));
  });

  feature('bucket.list', () async {
    await bucket('list-a');
    await bucket('list-b');
    eq(await bucketNames(storage.listBuckets(prefix: 'dart-list-')), ['dart-list-a', 'dart-list-b']);
    check((await bucketNames(storage.listBuckets())).contains('dart-list-a'));
    check((await storage.listBuckets(prefix: 'dart-list-a', projection: 'full').single).acl!.isNotEmpty);
    eq(await bucketNames(Storage(projectId: 'other-project').listBuckets()), []);
    await raises<StateError>(Storage(projectId: Storage.noProject).listBuckets().toList);
  });

  feature('bucket.list_paged', () async {
    for (final n in ['a', 'b', 'c']) {
      await bucket('page-$n');
    }
    final spy = Spy();
    eq(await bucketNames(spy.storage.listBuckets(prefix: 'dart-page-', maxResults: 1)), ['dart-page-a', 'dart-page-b', 'dart-page-c']);
    eq([for (final r in spy.sent) r.url.queryParameters.containsKey('pageToken')], [false, true, true]);
  });

  feature('bucket.update_labels', () async {
    final b = await bucket('labels', metadata: BucketMetadata(labels: {'keep': '1', 'drop': '1', 'change': '1'}));
    await b.patch(BucketMetadataPatchBuilder()..labels = {'new': '2', 'change': '2', 'drop': null});
    eq((await b.metadata()).labels, {'keep': '1', 'change': '2', 'new': '2'});
  });

  feature('bucket.precondition', () async {
    final b = await bucket('precond');
    final patch = BucketMetadataPatchBuilder()..labels = {'a': 'b'};
    await raises<PreconditionFailedException>(() => b.patch(patch, ifMetagenerationMatch: big(99)));
    eq((await b.patch(patch, ifMetagenerationMatch: big(1))).metageneration, big(2));
    await raises<PreconditionFailedException>(() => b.metadata(ifMetagenerationMatch: big(1)));
    await raises<PreconditionFailedException>(() => b.delete(ifMetagenerationMatch: big(1)));
    // 304: https://docs.cloud.google.com/storage/docs/request-preconditions and the SDK's patch_bucket_test.dart
    await raises<NotModifiedException>(() => storage.patchBucket(b.name, patch, ifMetagenerationNotMatch: big(2)));
    await b.delete(ifMetagenerationMatch: big(2));
  });

  feature('bucket.delete', () async {
    final b = await filled('delete', ['o']);
    await raises<ConflictException>(b.delete);
    await b.object('o').delete();
    await b.delete();
    await raises<NotFoundException>(b.metadata);
  });

  feature('bucket.soft_deleted', () async {
    final b = await bucket('softdel');
    await b.delete();
    final got = await storage.listBuckets(prefix: 'dart-softdel', softDeleted: true).single;
    eq(got.name, b.name);
    check(got.hardDeleteTime!.toDateTime().isAfter(got.softDeleteTime!.toDateTime()));
  }, note: 'list only; bucketMetadata has no generation or softDeleted parameter and there is no restore');

  feature('bucket.user_project', () async {
    final b = await bucket('userproject', metadata: BucketMetadata(billing: BucketBilling(requesterPays: true)));
    eq((await b.metadata(userProject: 'payer')).billing!.requesterPays, true);
    final o = b.object('o');
    await o.upload(small, userProject: 'payer');
    eq(await o.download(userProject: 'payer'), small);
    await o.patch(ObjectMetadataPatchBuilder()..contentType = 'a/b', userProject: 'payer');
    await o.rewrite('c', userProject: 'payer');
    await b.object('c').move('m', userProject: 'payer');
    eq((await b.object('m').metadata(userProject: 'payer')).contentType, 'a/b');
    eq(await names(storage.listObjects(b.name, userProject: 'payer')), ['m', 'o']);
    await b.patch(BucketMetadataPatchBuilder()..labels = {'a': 'b'}, userProject: 'payer');
  }, note: 'requesterPays can only be set at creation, BucketMetadataPatchBuilder has no billing');
}

void configuration() {
  feature('config.versioning', () async {
    final b = await bucket('versioning', metadata: versioned);
    eq((await b.metadata()).versioning!.enabled, true);
    await b.patch(BucketMetadataPatchBuilder()..versioning = BucketVersioning(enabled: false));
    eq((await b.metadata()).versioning!.enabled, false);
  });

  feature('config.lifecycle', () async {
    final date = DateTime(2024, 1, 2);
    final all = LifecycleRuleCondition(
      age: 3,
      createdBefore: date,
      customTimeBefore: date,
      daysSinceCustomTime: 4,
      daysSinceNoncurrentTime: 5,
      isLive: false,
      matchesPrefix: ['p/'],
      matchesStorageClass: ['NEARLINE'],
      matchesSuffix: ['.s'],
      noncurrentTimeBefore: date,
      numNewerVersions: 2,
    );
    final aged = LifecycleRuleCondition(age: 1);
    final b = await bucket('lifecycle');
    await b.patch(BucketMetadataPatchBuilder()
      ..lifecycle = Lifecycle(rule: [
        LifecycleRule(action: LifecycleRuleAction(type: 'Delete'), condition: all),
        LifecycleRule(action: LifecycleRuleAction(type: 'SetStorageClass', storageClass: 'COLDLINE'), condition: aged),
        LifecycleRule(action: LifecycleRuleAction(type: 'AbortIncompleteMultipartUpload'), condition: aged),
      ]));
    final rules = (await b.metadata()).lifecycle!.rule!;
    eq([for (final r in rules) r.action!.type], ['Delete', 'SetStorageClass', 'AbortIncompleteMultipartUpload']);
    eq(rules[1].action!.storageClass, 'COLDLINE');
    final c = rules[0].condition!;
    eq([c.age, c.createdBefore, c.customTimeBefore, c.daysSinceCustomTime, c.daysSinceNoncurrentTime, c.isLive], [3, date, date, 4, 5, false]);
    eq([c.matchesPrefix, c.matchesStorageClass, c.matchesSuffix, c.noncurrentTimeBefore, c.numNewerVersions], [['p/'], ['NEARLINE'], ['.s'], date, 2]);
    await b.patch(BucketMetadataPatchBuilder()..lifecycle = null);
    eq((await b.metadata()).lifecycle?.rule ?? [], []);
  });

  feature('config.cors', () async {
    final rule = BucketCorsConfiguration(origin: ['https://a.test'], method: ['GET', 'PUT'], responseHeader: ['X-A'], maxAgeSeconds: 60);
    final b = await bucket('cors', metadata: BucketMetadata(cors: [rule]));
    final got = (await b.metadata()).cors!.single;
    eq([got.origin, got.method, got.responseHeader, got.maxAgeSeconds], [['https://a.test'], ['GET', 'PUT'], ['X-A'], 60]);
    await b.patch(BucketMetadataPatchBuilder()..cors = []);
    eq((await b.metadata()).cors ?? [], []);
  });

  feature('config.website', () async {
    final b = await bucket('website');
    await b.patch(BucketMetadataPatchBuilder()..website = BucketWebsiteConfiguration(mainPageSuffix: 'index.html', notFoundPage: '404.html'));
    final got = (await b.metadata()).website!;
    eq((got.mainPageSuffix, got.notFoundPage), ('index.html', '404.html'));
    await b.patch(BucketMetadataPatchBuilder()..website = null);
    eq((await b.metadata()).website, null);
  });

  feature('config.logging', () async {
    final b = await bucket('logging');
    await b.patch(BucketMetadataPatchBuilder()..logging = BucketLoggingConfiguration(logBucket: 'dart-logs', logObjectPrefix: 'pre'));
    final got = (await b.metadata()).logging!;
    eq((got.logBucket, got.logObjectPrefix), ('dart-logs', 'pre'));
    await b.patch(BucketMetadataPatchBuilder()..logging = null);
    eq((await b.metadata()).logging, null);
  });

  feature('config.default_storage_class', () async {
    final b = await bucket('defclass', metadata: BucketMetadata(storageClass: 'COLDLINE'));
    eq((await b.metadata()).storageClass, 'COLDLINE');
    eq((await b.object('o').upload(small)).storageClass, 'COLDLINE');
  }, note: 'set at creation, BucketMetadataPatchBuilder has no storageClass');

  feature('config.default_event_hold', () async {
    final b = await bucket('defhold', metadata: BucketMetadata(defaultEventBasedHold: true));
    eq((await b.metadata()).defaultEventBasedHold, true);
    eq((await b.object('o').upload(small)).eventBasedHold, true);
  });

  feature('config.default_kms', () async {
    final b = await bucket('defkms', metadata: BucketMetadata(encryption: BucketEncryption(defaultKmsKeyName: kms)));
    eq((await b.metadata()).encryption!.defaultKmsKeyName, kms);
    check((await b.object('o').upload(small)).kmsKeyName!.startsWith(kms));
  });

  na('config.encryption_enforcement', 'BucketEncryption has only defaultKmsKeyName');

  feature('config.retention_policy', () async {
    final b = await bucket('retpol', metadata: BucketMetadata(retentionPolicy: BucketRetentionPolicy(retentionPeriod: 3600)));
    final got = (await b.metadata()).retentionPolicy!;
    eq((got.retentionPeriod, got.isLocked ?? false), (3600, false));
    check(got.effectiveTime != null);
    final o = b.object('o');
    check((await o.upload(small)).retentionExpirationTime!.toDateTime().isAfter(now()));
    await raises<ForbiddenException>(o.delete);
    await b.patch(BucketMetadataPatchBuilder()..retentionPolicy = null);
    await o.delete();
  });

  na('config.retention_lock', 'no method for buckets.lockRetentionPolicy; BucketRetentionPolicy.isLocked is output only');

  feature('config.object_retention', () async {
    eq((await (await bucket('objret', enableObjectRetention: true)).metadata()).objectRetention!.mode, 'Enabled');
  });

  feature('config.uniform_access', () async {
    final b = await bucket('ubla', metadata: uniform());
    final got = (await b.metadata()).iamConfiguration!.uniformBucketLevelAccess!;
    eq(got.enabled, true);
    check(got.lockedTime!.toDateTime().isAfter(now()));
    await raises<BadRequestException>(() => storage.listBucketAcl(b.name));
    await raises<BadRequestException>(() => storage.insertBucketAcl(b.name, 'allUsers', 'READER'));
  }, note: 'set at creation, BucketMetadataPatchBuilder has no iamConfiguration');

  feature('config.public_access_prevention', () async {
    for (final mode in ['enforced', 'inherited']) {
      final b = await bucket('pap-$mode', metadata: BucketMetadata(iamConfiguration: BucketIamConfiguration(publicAccessPrevention: mode)));
      eq((await b.metadata()).iamConfiguration!.publicAccessPrevention, mode);
    }
  }, note: 'set at creation, BucketMetadataPatchBuilder has no iamConfiguration');

  feature('config.autoclass', () async {
    final b = await bucket('autoclass', metadata: BucketMetadata(autoclass: BucketAutoclass(enabled: true)));
    await b.patch(BucketMetadataPatchBuilder()..autoclass = BucketAutoclass(enabled: true, terminalStorageClass: 'ARCHIVE'));
    final got = (await b.metadata()).autoclass!;
    eq((got.enabled, got.terminalStorageClass), (true, 'ARCHIVE'));
    check(got.toggleTime != null && got.terminalStorageClassUpdateTime != null, '$got');
  });

  feature('config.rpo', () async {
    final b = await bucket('rpo', metadata: BucketMetadata(location: 'NAM4', rpo: 'ASYNC_TURBO'));
    final got = await b.metadata();
    eq((got.rpo, got.locationType), ('ASYNC_TURBO', 'dual-region'));
  }, note: 'set at creation, BucketMetadataPatchBuilder has no rpo');

  feature('config.custom_placement', () async {
    final b = await bucket('placement',
        metadata: BucketMetadata(location: 'US', customPlacementConfig: BucketCustomPlacementConfig(dataLocations: ['US-EAST1', 'US-WEST1'])));
    final got = await b.metadata();
    eq([got.customPlacementConfig!.dataLocations, got.locationType], [['US-EAST1', 'US-WEST1'], 'dual-region']);
  });

  feature('config.soft_delete_policy', () async {
    final b = await bucket('softpol');
    eq((await b.metadata()).softDeletePolicy!.retentionDurationSeconds, 7 * day.inSeconds);
    BucketMetadataPatchBuilder keep(int seconds) =>
        BucketMetadataPatchBuilder()..softDeletePolicy = BucketSoftDeletePolicy(retentionDurationSeconds: seconds);
    await b.patch(keep(10 * day.inSeconds));
    final got = (await b.metadata()).softDeletePolicy!;
    eq(got.retentionDurationSeconds, 10 * day.inSeconds);
    check(got.effectiveTime != null);
    await b.patch(keep(0));
    await b.object('o').upload(small);
    await b.object('o').delete();
    eq(await names(storage.listObjects(b.name, softDeleted: true)), []);
  });

  feature('config.hierarchical_namespace', () async {
    final hns = BucketMetadata(hierarchicalNamespace: BucketHierarchicalNamespace(enabled: true), iamConfiguration: uniform().iamConfiguration);
    eq((await (await bucket('hns', metadata: hns)).metadata()).hierarchicalNamespace!.enabled, true);
  });

  feature('config.ip_filter', () async {
    final filter = BucketIpFilter(
      mode: 'Disabled',
      allowAllServiceAgentAccess: true,
      allowCrossOrgVpcs: false,
      publicNetworkSource: BucketPublicNetworkSource(allowedIpCidrRanges: ['203.0.113.5/32']),
    );
    final b = await bucket('ipfilter', metadata: BucketMetadata(ipFilter: filter));
    var got = (await b.metadata()).ipFilter!;
    eq((got.mode, got.allowAllServiceAgentAccess, got.allowCrossOrgVpcs), ('Disabled', true, false));
    eq(got.publicNetworkSource!.allowedIpCidrRanges, ['203.0.113.5/32']);
    await b.patch(BucketMetadataPatchBuilder()
      ..ipFilter = filter.copyWith(publicNetworkSource: BucketPublicNetworkSource(allowedIpCidrRanges: ['198.51.100.0/24'])));
    got = (await b.metadata()).ipFilter!;
    eq(got.publicNetworkSource!.allowedIpCidrRanges, ['198.51.100.0/24']);
  }, note: 'public ranges only; the VPC sources of BucketIpFilter have no network name');
}

BucketMetadata uniform() =>
    BucketMetadata(iamConfiguration: BucketIamConfiguration(uniformBucketLevelAccess: UniformBucketLevelAccess(enabled: true)));

void uploads() {
  feature('upload.bytes', () async {
    final o = await storage.uploadObject((await bucket('up')).name, 'o', utf8.encode('hello'));
    // crc32c of "hello", computed independently of the SDK
    eq((o.size, o.md5Hash, o.crc32c), (big(5), base64Encode(md5.convert(utf8.encode('hello')).bytes), 'mnG7TA=='));
    eq(utf8.decode(await storage.downloadObject('dart-up', 'o')), 'hello');
  });

  feature('upload.empty', () async {
    final o = (await bucket('up-empty')).object('o');
    eq((await o.upload([])).size, BigInt.zero);
    eq(await o.download(), <int>[]);
    eq((await storage.uploadObjectFromSink('dart-up-empty', 'sink').close()).size, BigInt.zero);
  });

  feature('upload.text_unicode', () async {
    final b = await bucket('up-unicode');
    const n = 'dir/ű név+100%?#&=日本.txt';
    final o = b.object(n);
    eq((await o.uploadAsString('szöveg')).contentType, 'text/plain');
    eq((await o.metadata()).name, n);
    eq(await names(storage.listObjects(b.name)), [n]);
    eq(utf8.decode(await o.download()), 'szöveg');
    eq((o.name, o.bucketName, o.storage), (n, b.name, storage));
  });

  feature('upload.file', () async {
    final b = await bucket('up-file');
    final dir = await Directory.systemTemp.createTemp();
    final file = await File('${dir.path}/f').writeAsBytes(data);
    await file.openRead().pipe(storage.uploadObjectFromSink(b.name, 'o'));
    eq(await b.object('o').download(), data);
    await dir.delete(recursive: true);
  }, note: 'no file helper; File.openRead().pipe(sink) with the SDK\'s StreamSink');

  feature('upload.stream', () async {
    final b = await bucket('up-stream');
    Stream<List<int>> source() async* {
      for (var i = 0; i < data.length; i += 100000) {
        yield Uint8List.sublistView(data, i, (i + 100000).clamp(0, data.length));
      }
    }

    final sink = storage.uploadObjectFromSink(b.name, 'o', metadata: ObjectMetadata(contentType: 'a/b'), ifGenerationMatch: BigInt.zero);
    await sink.addStream(source());
    final done = await sink.close();
    eq((done.contentType, sink.metadata, await sink.done), ('a/b', done, done));
    eq(await b.object('o').download(), data);
    await raises<StateError>(() async => sink.add([1]));
    await raises<UnsupportedError>(() async => storage.uploadObjectFromSink(b.name, 'p').addError('e'));
  });

  feature('upload.resumable_chunked', () async {
    final b = await bucket('up-chunked');
    final spy = Spy();
    final sink = spy.storage.uploadObjectFromSink(b.name, 'o');
    // addStream sends every full multiple of 256 KiB at once, so this gives the smallest chunks.
    await sink.addStream(Stream.fromIterable([for (var i = 0; i < data.length; i += 256 * 1024) data.sublist(i, (i + 256 * 1024).clamp(0, data.length))]));
    eq((await sink.close()).size, big(data.length));
    eq(await b.object('o').download(), data);
    final ranges = [for (final r in spy.matching('PUT', 'upload_id=')) r.headers['Content-Range']];
    eq((ranges.length, ranges.first, ranges.last), (13, 'bytes 0-262143/*', 'bytes ${3 * mb}-${3 * mb + 3}/${3 * mb + 4}'));
  });

  na('upload.resume', 'ResumableUploadSink neither exposes its session URI nor accepts one');
  na('upload.session_uri', 'uploadObjectFromSink keeps the session URI private');

  feature('upload.metadata', () async {
    final b = await bucket('up-meta');
    final when = DateTime.utc(2024, 5, 6, 7, 8, 9);
    final want = ObjectMetadata(
      contentType: 'a/b',
      cacheControl: 'no-cache',
      contentDisposition: 'inline',
      contentEncoding: 'identity',
      contentLanguage: 'hu',
      metadata: {'k': 'v'},
      customTime: ts(when),
      eventBasedHold: true,
      temporaryHold: true,
      acl: [ObjectAccessControl(entity: 'allUsers', role: 'READER')],
    );
    await b.object('o').upload(small, metadata: want);
    await storage.uploadObjectFromSink(b.name, 'sink', metadata: want).close();
    for (final n in ['o', 'sink']) {
      final got = await b.object(n).metadata(projection: 'full');
      eq([got.contentType, got.cacheControl, got.contentDisposition, got.contentEncoding, got.contentLanguage, got.metadata],
          ['a/b', 'no-cache', 'inline', 'identity', 'hu', {'k': 'v'}]);
      eq((got.customTime!.toDateTime(), got.eventBasedHold, got.temporaryHold), (when, true, true));
      check(got.acl!.any((e) => e.entity == 'allUsers'), '$n: ${got.acl}');
    }
  });

  feature('upload.storage_class', () async {
    final o = (await bucket('up-class')).object('o');
    await o.upload(small, metadata: ObjectMetadata(storageClass: 'COLDLINE'));
    eq((await o.metadata()).storageClass, 'COLDLINE');
  });

  feature('upload.predefined_acl', () async {
    final o = (await bucket('up-acl')).object('o');
    final got = await o.upload(small, predefinedAcl: 'publicRead', projection: 'full');
    check(got.acl!.any((e) => e.entity == 'allUsers' && e.role == 'READER'), '${got.acl}');
    await o.uploadAsString('x', predefinedAcl: 'authenticatedRead');
    eq((await storage.getObjectAcl(o.bucketName, 'o', 'allAuthenticatedUsers')).role, 'READER');
  });

  na('upload.kms', 'no kmsKeyName parameter in uploadObject; the field of ObjectMetadata is documented as rejected when sent');

  feature('upload.checksum_ok', () async {
    final b = await bucket('up-sum');
    // Without metadata the SDK computes both hashes itself, also for the sink.
    final o = await b.object('auto').upload(data);
    final given = ObjectMetadata(md5Hash: base64Encode(md5.convert(data).bytes), crc32c: o.crc32c);
    eq((await b.object('given').upload(data, metadata: given)).md5Hash, given.md5Hash);
    final spy = Spy();
    final sink = spy.storage.uploadObjectFromSink(b.name, 'sink')..add(data);
    eq((await sink.close()).crc32c, o.crc32c);
    eq(spy.sent.last.headers['x-goog-hash'], 'crc32c=${o.crc32c},md5=${given.md5Hash}');
  });

  feature('upload.checksum_mismatch', () async {
    final o = (await bucket('up-badsum')).object('o');
    await raises<BadRequestException>(() => o.upload(small, metadata: ObjectMetadata(md5Hash: base64Encode(List.filled(16, 48)))));
    await raises<BadRequestException>(() => o.upload(small, metadata: ObjectMetadata(crc32c: 'AAAAAA==')));
    await raises<NotFoundException>(o.metadata);
  });

  feature('upload.precondition_create', () async {
    final o = (await bucket('up-create')).object('o');
    await o.upload(small, ifGenerationMatch: BigInt.zero);
    await raises<PreconditionFailedException>(() => o.upload(small, ifGenerationMatch: BigInt.zero));
    await raises<PreconditionFailedException>(() => o.uploadAsString('x', ifGenerationMatch: BigInt.zero));
    final sink = storage.uploadObjectFromSink(o.bucketName, 'o', ifGenerationMatch: BigInt.zero);
    await raises<PreconditionFailedException>(sink.close);
  });

  feature('upload.precondition_overwrite', () async {
    final o = (await bucket('up-cas')).object('o');
    final old = (await o.upload(small)).generation;
    final current = await o.upload(small, ifGenerationMatch: old);
    await raises<PreconditionFailedException>(() => o.upload(small, ifGenerationMatch: old));
    // 304: https://docs.cloud.google.com/storage/docs/request-preconditions and the SDK's upload_object_test.dart
    await raises<NotModifiedException>(() => storage.uploadObject(o.bucketName, 'o', small, ifMetagenerationNotMatch: current.metageneration));
    await raises<NotModifiedException>(() => storage.uploadObjectFromString(o.bucketName, 'o', 'x', ifMetagenerationNotMatch: current.metageneration));
  });

  feature('upload.gzip', () async {
    final o = (await bucket('up-gzip')).object('o');
    await o.upload(gzip.encode(data), metadata: ObjectMetadata(contentType: 'text/plain', contentEncoding: 'gzip'));
    final got = await o.metadata();
    eq(got.contentEncoding, 'gzip');
    check(got.size! < big(data.length));
  }, note: 'no compression option; compressed by the test');

  feature('upload.overwrite', () async {
    final o = (await bucket('up-over')).object('o');
    final first = await o.uploadAsString('1');
    check((await o.uploadAsString('2')).generation! > first.generation!);
    eq(utf8.decode(await o.download()), '2');
  });
}

void downloads() {
  feature('download.bytes', () async {
    final o = (await bucket('down')).object('o');
    await o.upload(data);
    eq(await o.download(), data);
  });

  na('download.file', 'download and downloadObject return a Uint8List, no file target');
  na('download.stream', 'download and downloadObject return a complete Uint8List, no stream');
  na('download.range', 'no range parameter in download or downloadObject');
  na('download.suffix', 'no range parameter in download or downloadObject');
  na('download.chunked', 'no chunked or seekable reader');

  feature('download.generation', () async {
    final o = (await bucket('down-gen', metadata: versioned)).object('o');
    final old = await o.uploadAsString('old');
    await o.uploadAsString('new');
    eq(utf8.decode(await o.download(generation: old.generation)), 'old');
  });

  feature('download.gzip_transcoded', () async {
    final o = (await bucket('down-gz')).object('o');
    await o.upload(gzip.encode(data), metadata: ObjectMetadata(contentEncoding: 'gzip'));
    eq(await o.download(), data);
  }, note: 'the SDK accepts gzip and the HTTP client inflates it, so the server does not transcode');

  feature('download.gzip_raw', () async {
    final o = (await bucket('down-gzraw')).object('o');
    final raw = gzip.encode(data);
    await o.upload(raw, metadata: ObjectMetadata(contentEncoding: 'gzip'));
    final s = Storage(projectId: project, client: IOClient(HttpClient()..autoUncompress = false));
    eq(await s.downloadObject(o.bucketName, 'o'), raw);
  }, note: 'no option on the call; through Storage(client:) with a client that has autoUncompress off');

  feature('download.checksum', () async {
    final o = (await bucket('down-sum')).object('o');
    await o.upload(data);
    eq(await o.download(), data);
    final broken = Spy(alter: (chunk) => [chunk.first ^ 1, ...chunk.skip(1)]).storage;
    final e = await raises<ChecksumValidationException>(() => broken.downloadObject(o.bucketName, 'o', retry: noRetry));
    check(e.message.contains('crc32c'), e.message);
  });

  feature('download.precondition', () async {
    final o = (await bucket('down-cond')).object('o');
    final md = await o.upload(small);
    eq(await o.download(ifGenerationMatch: md.generation, ifMetagenerationMatch: big(1)), small);
    await raises<PreconditionFailedException>(() => o.download(ifGenerationMatch: big(1)));
    await raises<PreconditionFailedException>(() => o.download(ifMetagenerationMatch: big(9)));
  });

  feature('download.missing', () async {
    final b = await bucket('down-missing');
    await raises<NotFoundException>(b.object('o').download);
  });
}

void objects() {
  feature('object.get', () async {
    final b = await filled('obj-get', ['o']);
    final o = await b.object('o').metadata(projection: 'full');
    eq((o.id, o.bucket, o.metageneration, o.size, o.storageClass), ('${b.name}/o/${o.generation}', b.name, big(1), big(4), 'STANDARD'));
    check([o.etag, o.timeCreated, o.updated, o.timeStorageClassUpdated, o.selfLink, o.owner?.entity].every((v) => v != null), '$o');
    check('${o.mediaLink}'.contains('generation=${o.generation}'), '${o.mediaLink}');
    eq((o.kind, (await b.object('o').metadata(projection: 'noAcl')).owner), ('storage#object', null));

    // Fields the SDK reads but has no operation for; plain HTTP creates the objects.
    final key = List.filled(32, 107), hash = base64Encode(sha256.convert(key).bytes);
    await http.post(Uri.parse('$host/upload/storage/v1/b/${b.name}/o?uploadType=media&name=csek'), body: small, headers: {
      'x-goog-encryption-algorithm': 'AES256',
      'x-goog-encryption-key': base64Encode(key),
      'x-goog-encryption-key-sha256': hash,
    });
    final encrypted = (await b.object('csek').metadata()).customerEncryption!;
    eq((encrypted.encryptionAlgorithm, encrypted.keySha256), ('AES256', hash));
    await http.post(Uri.parse('$host/storage/v1/b/${b.name}/o/composed/compose'), body: '{"sourceObjects":[{"name":"o"},{"name":"o"}]}', headers: {
      'content-type': 'application/json',
    });
    eq((await b.object('composed').metadata()).componentCount, 2);
  });

  feature('object.exists', () async {
    final b = await filled('obj-exists', ['o']);
    eq((await b.object('o').metadata()).name, 'o');
    await raises<NotFoundException>(b.object('p').metadata);
  }, note: 'no exists method; metadata() throws NotFoundException');

  feature('object.update', () async {
    final o = (await filled('obj-update', ['o'])).object('o');
    await o.patch(ObjectMetadataPatchBuilder()
      ..contentType = 'x/y'
      ..cacheControl = 'no-store'
      ..contentDisposition = 'inline'
      ..contentEncoding = 'identity'
      ..contentLanguage = 'hu'
      ..metadata = {'k': 'v'}
      ..acl = [ObjectAccessControl(entity: 'allUsers', role: 'READER')]);
    var got = await o.metadata(projection: 'full');
    eq([got.contentType, got.cacheControl, got.contentDisposition, got.contentEncoding, got.contentLanguage, got.metadata, got.metageneration],
        ['x/y', 'no-store', 'inline', 'identity', 'hu', {'k': 'v'}, big(2)]);
    check(got.acl!.any((e) => e.entity == 'allUsers'), '${got.acl}');
    got = await o.patch(ObjectMetadataPatchBuilder()..cacheControl = null, predefinedAcl: 'private', projection: 'full', generation: got.generation);
    eq((got.cacheControl, got.acl!.any((e) => e.entity == 'allUsers')), (null, false));
  });

  feature('object.metadata_remove', () async {
    final o = (await bucket('obj-unset')).object('o');
    await o.upload(small, metadata: ObjectMetadata(metadata: {'a': '1', 'b': '2'}));
    await o.patch(ObjectMetadataPatchBuilder()..metadata = {'a': null});
    eq((await o.metadata()).metadata, {'b': '2'});
    await o.patch(ObjectMetadataPatchBuilder()..metadata = null);
    eq((await o.metadata()).metadata, null);
  });

  feature('object.precondition', () async {
    final o = (await bucket('obj-cond')).object('o');
    final md = await o.upload(small);
    final patch = ObjectMetadataPatchBuilder()..contentType = 'x/y';
    await raises<PreconditionFailedException>(() => o.patch(patch, ifMetagenerationMatch: big(9)));
    await raises<PreconditionFailedException>(() => o.patch(patch, ifGenerationMatch: big(9)));
    eq((await storage.patchObject(o.bucketName, 'o', patch, ifMetagenerationMatch: big(1), ifGenerationMatch: md.generation)).metageneration, big(2));
    await raises<PreconditionFailedException>(() => o.metadata(ifMetagenerationMatch: big(1)));
    eq((await o.metadata(ifMetagenerationMatch: big(2), ifGenerationMatch: md.generation, generation: md.generation)).contentType, 'x/y');
  });

  feature('object.storage_class', () async {
    final o = (await filled('obj-class', ['o'])).object('o');
    await o.rewrite('o', metadata: ObjectMetadata(storageClass: 'NEARLINE'));
    eq((await o.metadata()).storageClass, 'NEARLINE');
  });

  feature('object.custom_time', () async {
    final o = (await filled('obj-time', ['o'])).object('o');
    final when = DateTime.utc(2024, 1, 2);
    await o.patch(ObjectMetadataPatchBuilder()..customTime = ts(when));
    eq((await o.metadata()).customTime!.toDateTime(), when);
    await raises<BadRequestException>(() => o.patch(ObjectMetadataPatchBuilder()..customTime = ts(when.subtract(day))));
  });

  feature('object.contexts', () async {
    final o = (await bucket('obj-ctx')).object('o');
    ObjectMetadata contexts(Map<String, String> kv) =>
        ObjectMetadata(contexts: ObjectContexts(custom: kv.map((k, v) => MapEntry(k, ObjectCustomContextPayload(value: v)))));
    await o.upload(small, metadata: contexts({'dept': 'hr', 'tier': '1'}));
    final got = (await o.metadata()).contexts!.custom!;
    eq(got.map((k, v) => MapEntry(k, v.value)), {'dept': 'hr', 'tier': '1'});
    check(got['dept']!.createTime != null && got['dept']!.updateTime != null);
    await o.rewrite('o', metadata: contexts({'dept': 'it'}));
    eq((await o.metadata()).contexts!.custom!.map((k, v) => MapEntry(k, v.value)), {'dept': 'it'});
    await o.upload(small);
    eq((await o.metadata()).contexts?.custom ?? {}, {});
  }, note: 'changed by rewriting the object, ObjectMetadataPatchBuilder has no contexts');

  feature('object.delete', () async {
    final o = (await filled('obj-del', ['o'])).object('o');
    await o.delete();
    await raises<NotFoundException>(o.metadata);
    await raises<NotFoundException>(() => storage.deleteObject(o.bucketName, 'o'));
  });

  feature('object.delete_precondition', () async {
    final o = (await bucket('obj-delcond')).object('o');
    final md = await o.upload(small);
    await raises<PreconditionFailedException>(() => o.delete(ifGenerationMatch: big(1)));
    await raises<PreconditionFailedException>(() => o.delete(ifMetagenerationMatch: big(9)));
    await o.delete(ifGenerationMatch: md.generation, ifMetagenerationMatch: big(1));
  });
}

void listing() {
  feature('list.all', () async {
    final b = await filled('ls', ['b', 'a/2', 'a/1', 'A']);
    eq(await names(storage.listObjects(b.name)), ['A', 'a/1', 'a/2', 'b']);
    check((await storage.listObjects(b.name, projection: 'full').first).acl!.isNotEmpty);
  });

  feature('list.prefix', () async {
    eq(await names(storage.listObjects((await filled('ls-prefix', ['a/1', 'a/2', 'b'])).name, prefix: 'a/')), ['a/1', 'a/2']);
  });

  feature('list.delimiter', () async {
    final b = await filled('ls-delim', ['a/1', 'a/2', 'b', 'c/d/e']);
    eq(await names(storage.listObjects(b.name, delimiter: '/')), ['b']);
    eq(await names(storage.listObjects(b.name, delimiter: '/', prefix: 'a/')), ['a/1', 'a/2']);
  }, note: 'items only; listObjects drops the common prefixes of the response');

  feature('list.trailing_delimiter', () async {
    final b = await filled('ls-trail', ['dir/', 'dir/x', 'z']);
    eq(await names(storage.listObjects(b.name, delimiter: '/')), ['z']);
    eq(await names(storage.listObjects(b.name, delimiter: '/', includeTrailingDelimiter: true)), ['dir/', 'z']);
  }, note: 'items only; listObjects drops the common prefixes of the response');

  feature('list.paged', () async {
    final b = await filled('ls-page', ['a', 'b', 'c', 'd', 'e']);
    final spy = Spy();
    eq(await names(spy.storage.listObjects(b.name, maxResults: 2)), ['a', 'b', 'c', 'd', 'e']);
    eq([for (final r in spy.sent) r.url.queryParameters.containsKey('pageToken')], [false, true, true]);
  }, note: 'maxResults is the page size; a page token can be neither read nor passed');

  na('list.offsets', 'no startOffset or endOffset in listObjects');
  na('list.glob', 'no matchGlob in listObjects');

  feature('list.versions', () async {
    final b = await filled('ls-ver', ['o', 'o'], metadata: versioned);
    final got = await storage.listObjects(b.name, versions: true).toList();
    eq([for (final o in got) (o.name, o.timeDeleted != null)], [('o', true), ('o', false)]);
  });

  feature('list.soft_deleted', () async {
    final b = await filled('ls-soft', ['o']);
    await b.object('o').delete();
    final got = await storage.listObjects(b.name, softDeleted: true).single;
    check(got.name == 'o' && got.softDeleteTime != null && got.hardDeleteTime != null, '$got');
  });

  na('list.fields', 'no fields parameter in any method');
  na('list.folders_as_prefixes', 'no includeFoldersAsPrefixes in listObjects, which also drops prefixes');
  na('list.context_filter', 'no filter in listObjects');
}

void copies() {
  feature('copy.same_bucket', () async {
    final b = await bucket('cp');
    await b.object('o').upload(small, metadata: ObjectMetadata(contentType: 'a/b', metadata: {'k': 'v'}));
    await b.object('o').rewrite('c');
    final got = await b.object('c').metadata();
    eq([got.contentType, got.metadata, await b.object('c').download()], ['a/b', {'k': 'v'}, small]);
  });

  feature('copy.cross_bucket', () async {
    final a = await filled('cp-from', ['o']), b = await bucket('cp-to');
    await a.object('o').rewrite('c', destinationBucket: b.name, destinationPredefinedAcl: 'publicRead', projection: 'full');
    eq(await b.object('c').download(), small);
    eq((await storage.getObjectAcl(b.name, 'c', 'allUsers')).role, 'READER');
  });

  feature('copy.override_metadata', () async {
    final b = await bucket('cp-meta');
    await b.object('o').upload(small, metadata: ObjectMetadata(contentType: 'a/b', metadata: {'old': '1'}));
    await storage.rewriteObject(b.name, 'o', b.name, 'c', metadata: ObjectMetadata(contentType: 'c/d', metadata: {'new': '2'}));
    final got = await b.object('c').metadata();
    eq([got.contentType, got.metadata], ['c/d', {'new': '2'}]);
  });

  feature('copy.precondition', () async {
    final b = await filled('cp-cond', ['o', 'c']);
    final o = b.object('o');
    await raises<PreconditionFailedException>(() => o.rewrite('c', ifGenerationMatch: BigInt.zero));
    await raises<PreconditionFailedException>(() => o.rewrite('d', ifSourceGenerationMatch: big(1)));
    await o.rewrite('d', ifGenerationMatch: BigInt.zero, ifSourceGenerationMatch: (await o.metadata()).generation);
  });

  feature('copy.generation', () async {
    final o = (await bucket('cp-gen', metadata: versioned)).object('o');
    final old = await o.uploadAsString('old');
    await o.uploadAsString('new');
    await o.rewrite('o', sourceGeneration: old.generation);
    eq(utf8.decode(await o.download()), 'old');
  });

  feature('rewrite.multi_call', () async {
    final b = await bucket('rewrite');
    await b.object('o').upload(data);
    final spy = Spy();
    // The SDK sends the metadata with the first call only, which the API allows (see rewriteToken in its reference).
    final got = await spy.storage.rewriteObject(b.name, 'o', b.name, 'c',
        metadata: ObjectMetadata(contentType: 'c/d', storageClass: 'NEARLINE'), maxBytesRewrittenPerCall: big(mb));
    eq([for (final r in spy.sent) r.url.queryParameters.containsKey('rewriteToken')], [false, true, true, true]);
    eq(await b.object('c').download(), data);
    eq((got.contentType, got.storageClass, got.size), ('c/d', 'NEARLINE', big(data.length)));
  });

  na('compose.basic', 'no method for objects.compose');
  na('compose.precondition', 'no method for objects.compose');
  na('compose.delete_sources', 'no method for objects.compose');

  feature('move.object', () async {
    final b = await filled('move', ['o', 'x']);
    final o = b.object('o');
    await raises<PreconditionFailedException>(() => o.move('x', ifGenerationMatch: BigInt.zero));
    await raises<PreconditionFailedException>(() => o.move('m', ifSourceGenerationMatch: big(1)));
    eq((await o.move('m', ifGenerationMatch: BigInt.zero, projection: 'full')).name, 'm');
    eq(await names(storage.listObjects(b.name)), ['m', 'x']);
    eq(await b.object('m').download(), small);
    eq((await storage.moveObject(b.name, 'm', 'n')).name, 'n');
  });
}

void versionsAndHolds() {
  feature('version.lifecycle', () async {
    final b = await bucket('ver', metadata: versioned);
    final o = b.object('o');
    final gen = (await o.upload(small)).generation;
    await o.delete();
    await raises<NotFoundException>(o.metadata);
    check((await o.metadata(generation: gen)).timeDeleted != null);
    eq(await o.download(generation: gen), small);
    await o.delete(generation: gen);
    eq(await names(storage.listObjects(b.name, versions: true)), []);
  });

  na('soft.restore', 'no method for objects.restore and no softDeleted in objectMetadata');

  Future<void> hold(String name, ObjectMetadataPatchBuilder Function(bool) set) async {
    final o = (await filled(name, ['o'])).object('o');
    await o.patch(set(true));
    await raises<ForbiddenException>(o.delete);
    await o.patch(set(false));
    await o.delete();
  }

  feature('hold.temporary', () => hold('hold-t', (v) => ObjectMetadataPatchBuilder()..temporaryHold = v));
  feature('hold.event_based', () => hold('hold-e', (v) => ObjectMetadataPatchBuilder()..eventBasedHold = v));

  feature('retention.object', () async {
    final b = await bucket('retention', enableObjectRetention: true);
    final until = DateTime.fromMillisecondsSinceEpoch(now().millisecondsSinceEpoch, isUtc: true).add(const Duration(hours: 1));
    ObjectMetadataPatchBuilder keep(String mode, DateTime t) =>
        ObjectMetadataPatchBuilder()..retention = ObjectRetention(mode: mode, retainUntilTime: ts(t));
    final o = b.object('o');
    await o.upload(small);
    await o.patch(keep('Unlocked', until));
    final got = await o.metadata();
    eq((got.retention!.mode, got.retention!.retainUntilTime!.toDateTime(), got.retentionExpirationTime != null), ('Unlocked', until, true));
    await raises<ForbiddenException>(o.delete);
    await raises<ForbiddenException>(() => o.patch(ObjectMetadataPatchBuilder()..retention = null));
    final p = b.object('p');
    await p.upload(small, metadata: ObjectMetadata(retention: ObjectRetention(mode: 'Locked', retainUntilTime: ts(until))));
    await raises<ForbiddenException>(() => p.patch(keep('Locked', until.subtract(const Duration(minutes: 30)))));
    await p.patch(keep('Locked', until.add(day)));
  }, note: 'no overrideUnlockedRetention, so an Unlocked retention cannot be removed');
}

void encryptionAndAccess() {
  for (final f in ['roundtrip', 'wrong_key', 'rotate', 'resumable', 'compose_copy']) {
    na('csek.$f', 'no parameter for an encryption key; ObjectMetadata.customerEncryption is output only');
  }

  feature('acl.bucket', () async {
    final b = (await bucket('acl')).name;
    const e = 'user-a@b.c';
    final got = await storage.insertBucketAcl(b, e, 'READER');
    eq((got.entity, got.role, got.email, got.bucket, got.kind), (e, 'READER', 'a@b.c', b, 'storage#bucketAccessControl'));
    check(got.etag != null && got.id != null && got.selfLink != null, '$got');
    eq((await storage.getBucketAcl(b, e)).role, 'READER');
    eq((await storage.patchBucketAcl(b, e, 'WRITER')).role, 'WRITER');
    eq((await storage.updateBucketAcl(b, e, 'OWNER')).role, 'OWNER');
    final project = (await storage.listBucketAcl(b)).firstWhere((a) => a.entity!.startsWith('project-owners-'));
    eq(('project-owners-${project.projectTeam!.projectNumber}', project.projectTeam!.team), (project.entity, 'owners'));
    check((await storage.listBucketAcl(b)).any((a) => a.entity == e));
    await storage.deleteBucketAcl(b, e);
    await raises<NotFoundException>(() => storage.getBucketAcl(b, e));
    await storage.patchBucket(b, BucketMetadataPatchBuilder()..acl = [BucketAccessControl(entity: 'allUsers', role: 'READER')]);
    eq((await storage.getBucketAcl(b, 'allUsers')).role, 'READER');
  });

  feature('acl.default_object', () async {
    final b = await bucket('acl-default', metadata: BucketMetadata(defaultObjectAcl: [ObjectAccessControl(entity: 'user-a@b.c', role: 'READER')]));
    check((await b.metadata(projection: 'full')).defaultObjectAcl!.any((a) => a.entity == 'user-a@b.c'));
    await b.object('o').upload(small);
    eq((await storage.getObjectAcl(b.name, 'o', 'user-a@b.c')).role, 'READER');
  }, note: 'set at creation; no methods for defaultObjectAccessControls');

  feature('acl.object', () async {
    final b = (await bucket('acl-obj', metadata: versioned)).name;
    const e = 'user-a@b.c';
    final gen = (await storage.uploadObject(b, 'o', small)).generation;
    final got = await storage.insertObjectAcl(b, 'o', e, 'READER');
    eq((got.entity, got.role, got.email, got.bucket, got.object, got.generation, got.kind),
        (e, 'READER', 'a@b.c', b, 'o', '$gen', 'storage#objectAccessControl'));
    check(got.etag != null && got.id != null && got.selfLink != null, '$got');
    eq((await storage.getObjectAcl(b, 'o', e, generation: gen)).role, 'READER');
    eq((await storage.patchObjectAcl(b, 'o', e, 'OWNER')).role, 'OWNER');
    eq((await storage.updateObjectAcl(b, 'o', e, 'READER', generation: gen)).role, 'READER');
    await storage.deleteObjectAcl(b, 'o', e, generation: gen);
    check(!(await storage.listObjectAcl(b, 'o')).any((a) => a.entity == e));
    await storage.bucket(b).object('o').makePublic();
    eq((await http.get(Uri.parse('$host/$b/o'))).body, 'data');
    await storage.deleteObjectAcl(b, 'o', 'allUsers');
    await storage.makeObjectPublic(b, 'o', retry: defaultRetry);
    check((await storage.listObjectAcl(b, 'o', generation: gen)).any((a) => a.entity == 'allUsers'));
  });

  feature('acl.entities', () async {
    final b = await bucket('acl-kinds');
    final number = (await b.metadata()).projectNumber;
    final want = {'user-u@b.c', 'group-g@b.c', 'domain-b.c', 'project-viewers-$number', 'allUsers', 'allAuthenticatedUsers'};
    for (final e in want) {
      await storage.insertBucketAcl(b.name, e, 'READER');
    }
    final got = {for (final a in await storage.listBucketAcl(b.name)) a.entity!: a};
    check(got.keys.toSet().containsAll(want), '${got.keys}');
    eq((got['domain-b.c']!.domain, got['group-g@b.c']!.email, got['project-viewers-$number']!.projectTeam!.team), ('b.c', 'g@b.c', 'viewers'));
  });

  for (final f in ['get_set', 'etag_conflict', 'conditions', 'test_permissions']) {
    na('iam.$f', 'no IAM methods on Storage or Bucket');
  }
  for (final f in ['v4_get', 'v4_put', 'v4_headers_query', 'v4_resumable', 'v4_delete', 'v2_get', 'expired', 'url_styles', 'post_policy']) {
    na('signed.$f', 'no URL or policy signing in the package');
  }
}

void others() {
  na('notification.crud', 'no notification methods on Storage or Bucket');
  na('hmac.crud', 'no HMAC key methods on Storage');
  na('project.service_account', 'no method for projects.serviceAccount.get');
  na('batch.requests', 'no batch support');
  for (final f in ['upload_many', 'download_many', 'chunked_upload', 'chunked_download']) {
    na('transfer.$f', 'no transfer helpers');
  }
  for (final f in ['folder.crud', 'folder.rename', 'managed_folder.crud']) {
    na(f, 'no folder methods on Storage or Bucket, and no storage control package for Dart on pub.dev');
  }
  na('folder.storage_layout', 'no storageLayout method on Storage or Bucket, and no storage control package for Dart on pub.dev');
  for (final f in ['append.upload', 'append.takeover', 'read.multi_range']) {
    na(f, 'no gRPC transport in google_cloud_storage, and no gRPC storage package for Dart on pub.dev');
  }

  feature('client.emulator_env', () async {
    final s = Storage();
    final b = await bucket('env');
    await s.uploadObjectFromString(b.name, 'o', 'env');
    eq(utf8.decode(await s.downloadObject(b.name, 'o')), 'env');
    s.close();
  });

  feature('client.endpoint_option', () async {
    final s = Storage(projectId: project, apiEndpoint: Uri.parse(host).authority, useAuthWithCustomEndpoint: false);
    await s.createBucket(BucketMetadata(name: 'dart-endpoint'));
    await s.uploadObject('dart-endpoint', 'o', small);
    eq(await s.downloadObject('dart-endpoint', 'o'), small);
    s.close();
    // Not clientViaServiceAccount with the fixture: googleapis_auth insists on an https token_uri.
    final token = AccessCredentials(AccessToken('Bearer', 'matrix', now().add(day)), null, []);
    final authorized = Storage(projectId: project, client: authenticatedClient(http.Client(), token));
    eq(await authorized.downloadObject('dart-endpoint', 'o'), small);
  }, note: 'plain HTTP needs useAuthWithCustomEndpoint: false, the default forces https; credentials go through Storage(client:)');

  feature('client.error_details', () async {
    final e = await raises<ServiceException>(() => storage.bucketMetadata('dart-nope'));
    eq((e.statusCode, e.status!.code, e.message.contains('does not exist')), (404, 404, true));
  }, note: 'code and message; ServiceException drops the reason');

  feature('client.retry', () async {
    final b = await filled('retry', ['retry-me']);
    await fault({'method': 'GET', 'path': 'dart-retry/o/retry-me', 'status': 503, 'times': 2});
    eq((await b.object('retry-me').metadata()).size, big(4));
    await fault({'method': 'POST', 'path': 'dart-retry/o?uploadType=multipart', 'status': 503, 'times': 2});
    await b.object('o').upload(small, ifGenerationMatch: BigInt.zero);

    // Without a precondition an upload is not idempotent, so only an explicit policy retries it.
    await fault({'method': 'POST', 'path': 'dart-retry/o?', 'status': 503});
    await raises<ServiceUnavailableException>(() => b.object('plain').upload(small));
    final quick = ExponentialRetry(
      retryIf: isTransientError,
      maxRetries: 1,
      initialDelay: const Duration(milliseconds: 10),
      maxDelay: const Duration(milliseconds: 50),
      delayMultiplier: 3,
      maxRetryInterval: const Duration(seconds: 5),
    );
    eq((quick.delays().length, quick.isRetryable(http.ClientException('')), noRetry.isRetryable(http.ClientException(''))), (1, true, false));
    await fault({'method': 'POST', 'path': 'dart-retry/o?', 'status': 503});
    await b.object('plain').upload(small, retry: quick);
    await fault({'method': 'GET', 'path': 'dart-retry/o/plain', 'status': 503, 'times': 2});
    await raises<ServiceUnavailableException>(() => b.object('plain').metadata(retry: quick));
    await fault({'method': 'GET', 'path': 'dart-retry/o/plain', 'status': 429});
    await b.object('plain').metadata(retry: const ExponentialRetry.onCodes([Code.resourceExhausted], initialDelay: Duration.zero));

    // A chunk of a resumable upload fails, the sink asks for the persisted range and goes on.
    await fault({'method': 'PUT', 'path': 'dart-retry/o?', 'status': 503});
    final sink = storage.uploadObjectFromSink(b.name, 'chunks');
    await sink.addStream(Stream.value(data));
    eq((await sink.close()).size, big(data.length));
    eq(await b.object('chunks').download(), data);
  });

  feature('client.retry_download', () async {
    final b = await bucket('retry-down');
    await b.object('broken').upload(data);
    await fault({'method': 'GET', 'path': 'dart-retry-down/o/broken', 'truncate': mb});
    eq(await b.object('broken').download(), data);
  }, note: 'the SDK downloads again from the start instead of resuming');

  feature('client.concurrency', () async {
    final b = await bucket('parallel');
    Future<String> one(int i) async {
      await b.object('o$i').uploadAsString('$i');
      return utf8.decode(await b.object('o$i').download());
    }

    eq(await Future.wait([for (var i = 0; i < 20; i++) one(i)]), [for (var i = 0; i < 20; i++) '$i']);
  });
}

Future<void> main() async {
  print(File('surface.txt').readAsStringSync().trim());
  buckets();
  configuration();
  uploads();
  downloads();
  objects();
  listing();
  copies();
  versionsAndHolds();
  encryptionAndAccess();
  others();
  await run();
  exit(0); // idle connections of the clients would keep the process alive
}
