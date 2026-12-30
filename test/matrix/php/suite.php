<?php
// google/cloud-storage and google/cloud-storage-control (PHP) against the emulator.

require 'vendor/autoload.php';
require 'harness.php';

use Google\ApiCore\InsecureCredentialsWrapper;
use Google\Auth\HttpHandler\HttpHandlerFactory;
use Google\Cloud\Core\AnonymousCredentials;
use Google\Cloud\Core\Exception as Gx;
use Google\Cloud\Core\Iam\{Iam, PolicyBuilder};
use Google\Cloud\Core\Upload\{MultipartUploader, ResumableUploader, SignedUrlUploader, StreamableUploader};
use Google\Cloud\Storage\{Acl, Bucket, BucketIterator, CreatedHmacKey, HashValidatingStream, HmacKey, Lifecycle, Notification,
    ObjectIterator, ObjectPageIterator, SigningHelper, StorageClient, StorageObject, StreamWrapper};
use Google\Cloud\Iam\V1\{Binding, GetIamPolicyRequest, SetIamPolicyRequest, TestIamPermissionsRequest};
use Google\Cloud\Storage\Control\V2 as Control;
use Google\Cloud\Storage\Control\V2\Client\StorageControlClient;
use Google\Cloud\Storage\Control\V2\ManagedFolder\RapidCacheConfig;
use Google\Protobuf\FieldMask;
use Google\Rpc\Code;
use Grpc\ChannelCredentials;
use GuzzleHttp\Promise\Utils as Promises;
use GuzzleHttp\Psr7\{BufferStream, PumpStream, Uri, Utils};
use Psr\Http\Message\{RequestInterface, ResponseInterface};

define('HOST', getenv('STORAGE_EMULATOR_HOST'));
const PROJECT = 'php-project';
define('MAJOR', (int) StorageClient::VERSION);
const SA = '/fixtures/service-account.json';
const MB = 1 << 20;
const KIB256 = 1 << 18;
const KMS = 'projects/p/locations/us/keyRings/r/cryptoKeys/k';
define('DATA', str_repeat(implode('', array_map('chr', range(0, 255))), 3 * MB / 256) . 'tail');

function client(array $config = []): StorageClient
{
    return new StorageClient($config + ['projectId' => PROJECT, 'apiEndpoint' => HOST, 'credentialsFetcher' => new AnonymousCredentials()]);
}

function control(): StorageControlClient
{
    static $control = new StorageControlClient([
        'apiEndpoint' => preg_replace('|^http://|', '', HOST),
        'credentials' => new InsecureCredentialsWrapper(),
        'transportConfig' => ['grpc' => ['stubOpts' => ['credentials' => ChannelCredentials::createInsecure()]]],
    ]);
    return $control;
}

$client = client();
$client->registerStreamWrapper();

function bucket(string $name, array $options = []): Bucket
{
    return $GLOBALS['client']->createBucket("php-$name", $options);
}

function put(Bucket $b, string $name, mixed $data = 'data', array $options = []): StorageObject
{
    return $b->upload($data, $options + ['name' => $name]);
}

function filled(string $name, string ...$objects): Bucket
{
    $b = bucket($name);
    foreach ($objects as $o) {
        put($b, $o);
    }
    return $b;
}

/** Metadata as stored on the server, read through a new object. */
function fresh(Bucket|StorageObject $x, array $options = []): array
{
    $b = $GLOBALS['client']->bucket($x instanceof Bucket ? $x->name() : $x->identity()['bucket']);
    return ($x instanceof Bucket ? $b : $b->object($x->name()))->reload($options);
}

function names(iterable $it): array
{
    return array_map(fn($x) => $x->name(), iterator_to_array($it, false));
}

/** Points a request at the emulator, whatever host it was generated for; the original host stays in the Host header. */
function reroute(RequestInterface $r): RequestInterface
{
    $uri = $r->getUri();
    $to = new Uri(HOST);
    return $r->withUri($uri->withScheme($to->getScheme())->withHost($to->getHost())->withPort($to->getPort()), true)
        ->withHeader('Host', $uri->getAuthority())->withHeader('X-Forwarded-Proto', $uri->getScheme());
}

/** Plain HTTP. */
function http(string $method, string $url, mixed $body = null, array $headers = [], array $options = []): ResponseInterface
{
    static $http = new GuzzleHttp\Client(['http_errors' => false]);
    return $http->send(reroute(new GuzzleHttp\Psr7\Request($method, $url, $headers, $body)), $options);
}

function fault(array $rule): void
{
    eq(http('POST', HOST . '/_emulator/faults', json_encode($rule))->getStatusCode(), 204);
}

function tmp(string $data = ''): string
{
    $f = tempnam(sys_get_temp_dir(), 'gcs');
    file_put_contents($f, $data);
    return $f;
}

function crc32c(string $data): string
{
    return base64_encode(hash('crc32c', $data, true));
}

function range_(string $spec): array
{
    return ['restOptions' => ['headers' => ['Range' => "bytes=$spec"]]];
}

// ---- buckets ----

feature('bucket.create', function () {
    $b = bucket('create');
    $i = $b->info();
    eq([$b->name(), $i['name'], $i['location'], $i['storageClass'], $i['metageneration']], ['php-create', 'php-create', 'US', 'STANDARD', '1']);
    eq(mkdir('gs://php-create-wrapper'), true);
    eq(fresh($GLOBALS['client']->bucket('php-create-wrapper'))['location'], 'US');
});

feature('bucket.create_options', function () {
    $i = fresh(bucket('options', ['location' => 'EU', 'storageClass' => 'NEARLINE', 'labels' => ['a' => 'b']]));
    eq([$i['location'], $i['locationType'], $i['storageClass'], $i['labels']], ['EU', 'multi-region', 'NEARLINE', ['a' => 'b']]);
});

feature('bucket.create_duplicate', function () {
    bucket('dup');
    ok(raises(409, fn() => bucket('dup')) instanceof Gx\ConflictException, 'ConflictException');
});

feature('bucket.create_predefined_acl', function () {
    $b = bucket('predef', ['predefinedAcl' => 'publicRead', 'predefinedDefaultObjectAcl' => 'authenticatedRead', 'projection' => 'full']);
    ok(in_array('allUsers', array_column($b->info()['acl'], 'entity')), 'projection=full returns the ACL');
    ok(in_array('allUsers', array_column($b->acl()->get(), 'entity')), 'bucket ACL');
    ok(in_array('allAuthenticatedUsers', array_column($b->defaultAcl()->get(), 'entity')), 'default object ACL');
});

feature('bucket.get', function () {
    $i = fresh(bucket('get'));
    ok($i['id'] && $i['etag'] && $i['projectNumber'] && $i['selfLink'] && $i['generation'] && $i['updated'], 'fields');
    ok(abs(time() - strtotime($i['timeCreated'])) < 60, 'timeCreated');
    eq(fresh($GLOBALS['client']->bucket('php-get'), ['fields' => 'name,location']), ['name' => 'php-get', 'location' => 'US']);
});

feature('bucket.missing', function () {
    $b = $GLOBALS['client']->bucket('php-missing');
    eq($b->exists(), false);
    ok(raises(404, fn() => $b->info()) instanceof Gx\NotFoundException, 'NotFoundException');
});

feature('bucket.list', function () {
    global $client;
    bucket('list-a');
    bucket('list-b');
    $it = $client->buckets(['prefix' => 'php-list-', 'returnPartialSuccess' => true]);
    eq([names($it), $it->unreachable()], [['php-list-a', 'php-list-b'], []]);
    ok(in_array('php-list-a', names($client->buckets())), 'listed without a prefix');
    eq(names($client->buckets(['prefix' => 'php-list-', 'resultLimit' => 1])), ['php-list-a']);
    eq(names($client->buckets(['project' => 'other-project'])), []);
});

feature('bucket.list_paged', function () {
    foreach (['a', 'b', 'c'] as $n) {
        bucket("page-$n");
    }
    $pages = [];
    foreach ($GLOBALS['client']->buckets(['prefix' => 'php-page-', 'maxResults' => 1])->iterateByPage() as $page) {
        $pages[] = names($page);
    }
    eq($pages, [['php-page-a'], ['php-page-b'], ['php-page-c']]);
});

feature('bucket.update_labels', function () {
    $b = bucket('labels', ['labels' => ['keep' => '1', 'drop' => '1', 'change' => '1']]);
    $b->update(['labels' => ['new' => '2', 'change' => '2', 'drop' => null]]);
    eq(fresh($b)['labels'], ['change' => '2', 'keep' => '1', 'new' => '2']);
});

feature('bucket.precondition', function () {
    $b = bucket('precond');
    ok(raises(412, fn() => $b->update(['labels' => ['a' => 'b'], 'ifMetagenerationMatch' => 99])) instanceof Gx\FailedPreconditionException, 'class');
    eq($b->update(['labels' => ['a' => 'b'], 'ifMetagenerationMatch' => 1])['metageneration'], '2');
    $b->update(['labels' => ['c' => 'd'], 'ifMetagenerationNotMatch' => 2]); // refused with a 304, which is no exception for the HTTP client
    eq(fresh($b)['labels'], ['a' => 'b']);
    raises(412, fn() => $b->reload(['ifMetagenerationMatch' => 1]));
    raises(412, fn() => $b->delete(['ifMetagenerationMatch' => 1]));
});

feature('bucket.delete', function () {
    $b = bucket('delete');
    $o = put($b, 'o');
    raises(409, fn() => $b->delete());
    eq(@rmdir('gs://php-delete'), false);
    $o->delete();
    $b->delete();
    eq($b->exists(), false);
    bucket('delete-wrapper');
    eq([rmdir('gs://php-delete-wrapper'), $GLOBALS['client']->bucket('php-delete-wrapper')->exists()], [true, false]);
});

feature('bucket.soft_deleted', function () {
    global $client;
    $b = bucket('softdel');
    $gen = $b->info()['generation'];
    $b->delete();
    eq(names($client->buckets(['prefix' => 'php-softdel', 'softDeleted' => true])), ['php-softdel']);
    $i = $client->bucket('php-softdel')->reload(['softDeleted' => true, 'generation' => $gen]);
    ok($i['softDeleteTime'] && $i['hardDeleteTime'] > $i['softDeleteTime'], 'delete times');
    eq($client->restore('php-softdel', $gen, ['projection' => 'full'])->info()['generation'], $gen);
    eq($b->exists(), true);
});

feature('bucket.user_project', function () {
    global $client;
    $b = bucket('userproject', ['billing' => ['requesterPays' => true]]);
    eq(fresh($b)['billing'], ['requesterPays' => true]);
    $payer = $client->bucket('php-userproject', 'payer-project');
    $o = put($payer, 'o');
    eq($payer->object('o')->identity()['userProject'], 'payer-project');
    eq([$payer->object('o')->downloadAsString(), names($payer->objects())], ['data', ['o']]);
    eq($client->bucket('php-userproject', true)->object('o')->identity()['userProject'], PROJECT);
    eq(names($client->buckets(['prefix' => 'php-userproject', 'userProject' => 'payer-project', 'bucketUserProject' => false])), ['php-userproject']);
    $b->update(['billing' => ['requesterPays' => false]]);
    eq(fresh($b)['billing']['requesterPays'], false);
});

// ---- configuration ----

feature('config.versioning', function () {
    $b = bucket('versioning', ['versioning' => ['enabled' => true]]);
    eq(fresh($b)['versioning']['enabled'], true);
    $b->update(['versioning' => ['enabled' => false]]);
    eq(fresh($b)['versioning']['enabled'], false);
});

feature('config.lifecycle', function () {
    $day = new DateTime('2024-01-02');
    $l = Bucket::lifecycle()
        ->addDeleteRule(['age' => 3, 'createdBefore' => $day, 'isLive' => false, 'numNewerVersions' => 2, 'matchesPrefix' => ['p/'], 'matchesSuffix' => ['.s'],
            'matchesStorageClass' => ['NEARLINE'], 'daysSinceCustomTime' => 4, 'customTimeBefore' => $day, 'daysSinceNoncurrentTime' => 5, 'noncurrentTimeBefore' => $day])
        ->addSetStorageClassRule('COLDLINE', ['age' => 1])
        ->addAbortIncompleteMultipartUploadRule(['age' => 1]);
    $b = bucket('lifecycle', ['lifecycle' => $l]);
    $got = $GLOBALS['client']->bucket('php-lifecycle')->currentLifecycle();
    eq(array_map(fn($r) => $r['action'], iterator_to_array($got)),
        [['type' => 'Delete'], ['type' => 'SetStorageClass', 'storageClass' => 'COLDLINE'], ['type' => 'AbortIncompleteMultipartUpload']]);
    $want = ['age' => 3, 'createdBefore' => '2024-01-02', 'isLive' => false, 'numNewerVersions' => 2, 'matchesPrefix' => ['p/'], 'matchesSuffix' => ['.s'],
        'matchesStorageClass' => ['NEARLINE'], 'daysSinceCustomTime' => 4, 'customTimeBefore' => '2024-01-02', 'daysSinceNoncurrentTime' => 5, 'noncurrentTimeBefore' => '2024-01-02'];
    eq($got[0]['condition'], $want);
    $got->clearRules('AbortIncompleteMultipartUpload');
    unset($got[1]);
    eq([isset($got[0]), isset($got[1])], [true, false]);
    $got[1] = ['action' => ['type' => 'Delete'], 'condition' => ['age' => 50]];
    $b->update(['lifecycle' => $got]);
    eq(array_column(fresh($b)['lifecycle']['rule'], 'action'), [['type' => 'Delete'], ['type' => 'Delete']]);
    eq($b->currentLifecycle()->clearRules(fn($r) => $r['condition']['age'] !== 50)->toArray(), ['rule' => [$b->currentLifecycle()[0]]]);
    $b->update(['lifecycle' => $b->currentLifecycle()->clearRules()]);
    eq($GLOBALS['client']->bucket('php-lifecycle')->currentLifecycle()->toArray(), []);
});

feature('config.cors', function () {
    $rule = ['origin' => ['https://a.test'], 'method' => ['GET', 'PUT'], 'responseHeader' => ['X-A'], 'maxAgeSeconds' => 60];
    $b = bucket('cors', ['cors' => [$rule]]);
    eq(array_map(fn($k) => fresh($b)['cors'][0][$k], array_keys($rule)), array_values($rule));
    $b->update(['cors' => []]);
    eq(fresh($b)['cors'] ?? [], []);
});

feature('config.website', function () {
    $b = bucket('website');
    $b->update(['website' => ['mainPageSuffix' => 'index.html', 'notFoundPage' => '404.html']]);
    eq(fresh($b)['website'], ['mainPageSuffix' => 'index.html', 'notFoundPage' => '404.html']);
    $b->update(['website' => null]);
    eq(isset(fresh($b)['website']), false);
});

feature('config.logging', function () {
    $b = bucket('logging');
    $b->update(['logging' => ['logBucket' => 'php-logs', 'logObjectPrefix' => 'pre']]);
    eq(fresh($b)['logging'], ['logBucket' => 'php-logs', 'logObjectPrefix' => 'pre']);
    $b->update(['logging' => null]);
    eq(isset(fresh($b)['logging']), false);
});

feature('config.default_storage_class', function () {
    $b = bucket('defclass');
    $b->update(['storageClass' => 'COLDLINE']);
    eq([fresh($b)['storageClass'], put($b, 'o')->info()['storageClass']], ['COLDLINE', 'COLDLINE']);
});

feature('config.default_event_hold', function () {
    $b = bucket('defhold', ['defaultEventBasedHold' => true]);
    eq([fresh($b)['defaultEventBasedHold'], put($b, 'o')->info()['eventBasedHold']], [true, true]);
});

feature('config.default_kms', function () {
    $b = bucket('defkms', ['encryption' => ['defaultKmsKeyName' => KMS]]);
    eq(fresh($b)['encryption']['defaultKmsKeyName'], KMS);
    ok(str_starts_with(put($b, 'o')->info()['kmsKeyName'], KMS), 'kmsKeyName');
});

feature('config.encryption_enforcement', function () {
    $want = ['googleManagedEncryptionEnforcementConfig' => 'NotRestricted', 'customerManagedEncryptionEnforcementConfig' => 'NotRestricted',
        'customerSuppliedEncryptionEnforcementConfig' => 'FullyRestricted'];
    $b = bucket('enforce');
    $b->update(['encryption' => array_map(fn($m) => ['restrictionMode' => $m], $want)]);
    $got = fresh($b)['encryption'];
    eq(array_map(fn($k) => $got[$k]['restrictionMode'], array_keys($want)), array_values($want));
    ok($got['customerSuppliedEncryptionEnforcementConfig']['effectiveTime'], 'effectiveTime');
});

feature('config.retention_policy', function () {
    $b = bucket('retpol', ['retentionPolicy' => ['retentionPeriod' => 3600]]);
    $p = fresh($b)['retentionPolicy'];
    eq([$p['retentionPeriod'], $p['isLocked'] ?? false], ['3600', false]);
    ok($p['effectiveTime'], 'effectiveTime');
    $o = put($b, 'o');
    ok(strtotime($o->info()['retentionExpirationTime']) > time(), 'retentionExpirationTime');
    raises(403, fn() => $o->delete());
    $b->update(['retentionPolicy' => null]);
    $o->delete();
});

feature('config.retention_lock', function () {
    $b = bucket('retlock', ['retentionPolicy' => ['retentionPeriod' => 10]]);
    throws(BadMethodCallException::class, fn() => $GLOBALS['client']->bucket('php-retlock')->lockRetentionPolicy());
    raises(412, fn() => $b->lockRetentionPolicy(['ifMetagenerationMatch' => 99]));
    eq($b->lockRetentionPolicy()['retentionPolicy']['isLocked'], true);
    eq(fresh($b)['retentionPolicy']['isLocked'], true);
    raises(403, fn() => $b->update(['retentionPolicy' => ['retentionPeriod' => 5]]));
});

feature('config.object_retention', function () {
    eq(fresh(bucket('objret', ['enableObjectRetention' => true]))['objectRetention'], ['mode' => 'Enabled']);
});

feature('config.uniform_access', function () {
    $b = bucket('ubla');
    $b->update(['iamConfiguration' => ['uniformBucketLevelAccess' => ['enabled' => true]]]);
    $c = fresh($b)['iamConfiguration'];
    eq([$c['uniformBucketLevelAccess']['enabled'], $c['bucketPolicyOnly']['enabled']], [true, true]);
    ok($c['uniformBucketLevelAccess']['lockedTime'] && $c['bucketPolicyOnly']['lockedTime'], 'lockedTime');
    ok(raises(400, fn() => $b->acl()->get()) instanceof Gx\BadRequestException, 'BadRequestException');
    raises(400, fn() => $b->defaultAcl()->add('allUsers', Acl::ROLE_READER));
    eq(mkdir('gs://php-ubla/dir'), true); // sends no ACL to such a bucket
});

feature('config.public_access_prevention', function () {
    $b = bucket('pap');
    foreach (['enforced', 'inherited'] as $mode) {
        $b->update(['iamConfiguration' => ['publicAccessPrevention' => $mode]]);
        eq(fresh($b)['iamConfiguration']['publicAccessPrevention'], $mode);
    }
});

feature('config.autoclass', function () {
    $a = fresh(bucket('autoclass', ['autoclass' => ['enabled' => true, 'terminalStorageClass' => 'ARCHIVE']]))['autoclass'];
    eq([$a['enabled'], $a['terminalStorageClass']], [true, 'ARCHIVE']);
    ok($a['toggleTime'] && $a['terminalStorageClassUpdateTime'], 'times');
});

feature('config.rpo', function () {
    $b = bucket('rpo', ['location' => 'NAM4', 'rpo' => 'ASYNC_TURBO']);
    eq([fresh($b)['rpo'], $b->info()['locationType']], ['ASYNC_TURBO', 'dual-region']);
    $b->update(['rpo' => 'DEFAULT']);
    eq(fresh($b)['rpo'], 'DEFAULT');
});

feature('config.custom_placement', function () {
    $i = fresh(bucket('placement', ['location' => 'US', 'customPlacementConfig' => ['dataLocations' => ['US-EAST1', 'US-WEST1']]]));
    eq([$i['customPlacementConfig'], $i['locationType']], [['dataLocations' => ['US-EAST1', 'US-WEST1']], 'dual-region']);
});

feature('config.soft_delete_policy', function () {
    $b = bucket('softpol');
    eq($b->info()['softDeletePolicy']['retentionDurationSeconds'], (string) (7 * 86400));
    $b->update(['softDeletePolicy' => ['retentionDurationSeconds' => 10 * 86400]]);
    $p = fresh($b)['softDeletePolicy'];
    eq($p['retentionDurationSeconds'], (string) (10 * 86400));
    ok($p['effectiveTime'], 'effectiveTime');
    $b->update(['softDeletePolicy' => ['retentionDurationSeconds' => 0]]);
    put($b, 'o')->delete();
    eq(names($b->objects(['softDeleted' => true])), []);
}, 'softDeletePolicy is not in the phpdoc, but passed through by the service definition');

function hns(string $name): Bucket
{
    return bucket($name, ['hierarchicalNamespace' => ['enabled' => true], 'iamConfiguration' => ['uniformBucketLevelAccess' => ['enabled' => true]]]);
}

feature('config.hierarchical_namespace', function () {
    eq(fresh(hns('hns'))['hierarchicalNamespace'], ['enabled' => true]);
});

feature('config.ip_filter', function () {
    MAJOR < 2 && throw new NotAvailable('not in 1.x: its Bucket schema (ServiceDefinition/storage-v1.json) has no ipFilter, and createBucket() drops unknown fields');
    $f = ['mode' => 'Disabled', 'publicNetworkSource' => ['allowedIpCidrRanges' => ['203.0.113.5/32']],
        'vpcNetworkSources' => [['network' => 'projects/p/global/networks/n', 'allowedIpCidrRanges' => ['10.0.0.0/8']]],
        'allowCrossOrgVpcs' => true, 'allowAllServiceAgentAccess' => true];
    $b = bucket('ipfilter', ['ipFilter' => $f]);
    foreach ($f as $k => $v) {
        eq(fresh($b)['ipFilter'][$k], $v);
    }
    $b->update(['ipFilter' => ['mode' => 'Disabled', 'publicNetworkSource' => ['allowedIpCidrRanges' => ['198.51.100.0/24']]]]);
    eq(fresh($b)['ipFilter']['publicNetworkSource']['allowedIpCidrRanges'], ['198.51.100.0/24']);
});

// ---- uploads ----

feature('upload.bytes', function () {
    $o = put(bucket('up'), 'o', 'hello');
    $i = $o->info();
    eq([$i['size'], $i['md5Hash'], $i['crc32c'], $o->downloadAsString()], ['5', base64_encode(md5('hello', true)), crc32c('hello'), 'hello']);
});

feature('upload.empty', function () {
    $b = bucket('up-empty');
    foreach (['string' => '', 'null' => null] as $name => $data) {
        eq([put($b, $name, $data)->info()['size'], $b->object($name)->downloadAsString()], ['0', '']);
    }
    eq([touch('gs://php-up-empty/touched'), filesize('gs://php-up-empty/touched')], [true, 0]);
});

feature('upload.text_unicode', function () {
    $b = bucket('up-unicode');
    $n = 'dir/ű név+100%?#&=日本.txt';
    $o = put($b, $n, 'szöveg');
    eq([$o->name(), $o->gcsUri(), names($b->objects())], [$n, "gs://php-up-unicode/$n", [$n]]);
    eq([fresh($o)['name'], $b->object($n)->exists(), $b->object($n)->downloadAsString()], [$n, true, 'szöveg']);
});

feature('upload.file', function () {
    $b = bucket('up-file');
    $f = tmp(DATA) . '.txt';
    file_put_contents($f, DATA);
    $o = $b->upload(fopen($f, 'r')); // named after the file
    eq([$o->name(), $o->info()['contentType'], $o->downloadAsString()], [basename($f), 'text/plain', DATA]);
});

feature('upload.stream', function () {
    $b = bucket('up-stream');
    $parts = str_split(DATA, 100_000);
    $pump = new PumpStream(function () use (&$parts) { return array_shift($parts) ?? false; });
    eq($pump->getSize(), null);
    eq(put($b, 'pumped', $pump, ['validate' => false])->downloadAsString(), DATA);
    // Every upload() sends a part of the data buffered so far.
    $buffer = new BufferStream(MB);
    $up = $b->getStreamableUploader($buffer, ['name' => 'streamed']);
    ok($up instanceof StreamableUploader && $up->getResumeUri(), 'StreamableUploader');
    foreach (str_split(DATA, KIB256) as $part) {
        $buffer->write($part);
        strlen($part) === KIB256 ? $up->upload(KIB256) : $up->upload();
    }
    eq($b->object('streamed')->downloadAsString(), DATA);
    // The stream wrapper.
    $gs = fn($options) => stream_context_create(['gs' => $options]);
    $w = fopen('gs://php-up-stream/written', 'w', false, $gs(['metadata' => ['contentType' => 'a/b'], 'chunkSize' => 2 * KIB256]));
    foreach (str_split(DATA, 100_000) as $part) {
        fwrite($w, $part);
    }
    eq(fstat($w)['mode'], StreamWrapper::FILE_WRITABLE_MODE);
    fclose($w);
    eq([$b->object('written')->info()['contentType'], $b->object('written')->downloadAsString()], ['a/b', DATA]);
    eq([copy(tmp('x'), 'gs://php-up-stream/copy'), file_get_contents('gs://php-up-stream/copy')], [true, 'x']);
    if (MAJOR < 2) {
        eq(@fopen('gs://php-up-stream/new', 'x'), false);
    } else {
        $x = fopen('gs://php-up-stream/new', 'x');
        fwrite($x, 'n');
        fclose($x);
        eq(file_get_contents('gs://php-up-stream/new'), 'n');
    }
    // Appending composes the object with a temporary one; the option flush makes every fflush() visible.
    $key = $gs((MAJOR < 2 ? [] : key_('k')) + ['flush' => true]);
    $a = fopen('gs://php-up-stream/log', 'a', false, $key);
    fwrite($a, 'one,');
    fflush($a);
    eq(file_get_contents('gs://php-up-stream/log', false, $key), 'one,');
    fwrite($a, 'two,');
    fclose($a);
    file_put_contents('gs://php-up-stream/log', 'three', FILE_APPEND, $key);
    eq([file_get_contents('gs://php-up-stream/log', false, $key), names($b->objects(['prefix' => 'log']))], ['one,two,three', ['log']]);
}, MAJOR < 2 ? 'the stream wrapper has no mode x, and mode a does not work with a customer key: compose() does not send it' : null);

feature('upload.resumable_chunked', function () {
    $b = bucket('up-chunked');
    $sent = [];
    $o = put($b, 'o', DATA, ['resumable' => true, 'chunkSize' => KIB256, 'uploadProgressCallback' => function ($n) use (&$sent) { $sent[] = $n; }]);
    eq([$o->downloadAsString(), $sent], [DATA, [...array_fill(0, 12, KIB256), 4]]);
});

feature('upload.resume', function () {
    $b = bucket('up-resume');
    $calls = 0;
    $up = $b->getResumableUploader(DATA, ['name' => 'o', 'chunkSize' => KIB256, 'uploadProgressCallback' => function () use (&$calls) {
        if (++$calls === 2) {
            throw new LogicException('interrupted');
        }
    }]);
    throws(LogicException::class, fn() => $up->upload());
    $sent = 0;
    $again = client()->bucket('php-up-resume')->getResumableUploader(DATA, ['name' => 'o', 'uploadProgressCallback' => function ($n) use (&$sent) { $sent += $n; }]);
    ok($again instanceof ResumableUploader, 'ResumableUploader');
    $res = $again->resume($up->getResumeUri());
    eq([$res['name'], $sent, $b->object('o')->downloadAsString()], ['o', strlen(DATA) - 2 * KIB256, DATA]);
    throws(Gx\GoogleException::class, fn() => $again->uploadAsync());
});

feature('upload.session_uri', function () {
    $b = bucket('up-session');
    eq($b->isWritable('probe'), true); // starts a session which is never finished
    $url = $b->getResumableUploader('abc', ['name' => 'o', 'metadata' => ['contentType' => 'a/b']])->getResumeUri();
    eq(http('PUT', $url, 'abc')->getStatusCode(), 200);
    eq([$b->object('o')->info()['contentType'], $b->object('o')->downloadAsString(), names($b->objects())], ['a/b', 'abc', ['o']]);
});

feature('upload.metadata', function () {
    $b = bucket('up-meta');
    $want = ['contentType' => 'a/b', 'cacheControl' => 'no-cache', 'contentDisposition' => 'inline', 'contentEncoding' => 'identity', 'contentLanguage' => 'hu',
        'metadata' => ['k' => 'v'], 'customTime' => '2024-05-06T07:08:09Z'];
    foreach ([false, true] as $resumable) {
        $got = array_intersect_key(fresh(put($b, 'o', 'x', ['metadata' => $want, 'resumable' => $resumable])), $want);
        $got['customTime'] = gmdate('Y-m-d\TH:i:s\Z', strtotime($got['customTime']));
        eq($got, $want);
    }
});

feature('upload.storage_class', function () {
    eq(fresh(put(bucket('up-class'), 'o', 'x', ['metadata' => ['storageClass' => 'COLDLINE']]))['storageClass'], 'COLDLINE');
});

feature('upload.predefined_acl', function () {
    $acl = put(bucket('up-acl'), 'o', 'x', ['predefinedAcl' => 'publicRead'])->acl()->get(['entity' => 'allUsers']);
    eq([$acl['entity'], $acl['role']], ['allUsers', Acl::ROLE_READER]);
});

feature('upload.kms', function () {
    ok(str_starts_with(fresh(put(bucket('up-kms'), 'o', 'x', ['metadata' => ['kmsKeyName' => KMS]]))['kmsKeyName'], KMS), 'kmsKeyName');
});

/** Upload options for own checksums; 1.x silently ignores the options md5 and crc32c. */
function sums(array $sums): array
{
    return MAJOR < 2 ? ['metadata' => array_combine(array_map(fn($k) => ['md5' => 'md5Hash'][$k] ?? $k, array_keys($sums)), $sums)] : $sums;
}

feature('upload.checksum_ok', function () {
    $b = bucket('up-sum');
    $variants = array_map(fn($v) => ['validate' => $v], [true, false, 'md5', 'crc32', 'crc32c']);
    $md5 = base64_encode(md5(DATA, true));
    array_push($variants, sums(['md5' => $md5]), sums(['crc32c' => crc32c(DATA)]), sums(['md5' => $md5, 'crc32c' => crc32c(DATA)]));
    foreach ($variants as $v) {
        foreach ([['resumable' => false], ['resumable' => true, 'chunkSize' => MB]] as $how) {
            eq(put($b, 'o', DATA, $v + $how)->info()['crc32c'], crc32c(DATA));
        }
    }
});

feature('upload.checksum_mismatch', function () {
    $b = bucket('up-badsum');
    foreach ([['md5' => base64_encode(str_repeat('0', 16))], ['crc32c' => 'AAAAAA==']] as $bad) {
        foreach ([false, true] as $resumable) {
            raises(400, fn() => put($b, 'o', 'x', sums($bad) + ['resumable' => $resumable]));
            eq($b->object('o')->exists(), false);
        }
    }
}, MAJOR < 2 ? 'checksums only as metadata md5Hash and crc32c; the options md5 and crc32c are ignored' : null);

feature('upload.precondition_create', function () {
    $b = bucket('up-create');
    put($b, 'o', 'x', ['ifGenerationMatch' => 0]);
    raises(412, fn() => put($b, 'o', 'y', ['ifGenerationMatch' => 0]));
    raises(412, fn() => put($b, 'o', 'y', ['ifGenerationMatch' => 0, 'resumable' => true]));
    eq([@fopen('gs://php-up-create/o', 'x'), $b->object('o')->downloadAsString()], [false, 'x']); // mode x: only a new file
});

feature('upload.precondition_overwrite', function () {
    $b = bucket('up-cas');
    $old = put($b, 'o')->info()['generation'];
    $new = put($b, 'o', 'x', ['ifGenerationMatch' => $old])->info()['generation'];
    raises(412, fn() => put($b, 'o', 'y', ['ifGenerationMatch' => $old]));
    throws(InvalidArgumentException::class, fn() => put($b, 'o', 'y', ['ifGenerationNotMatch' => $new])); // the SDK parses the empty 304 as JSON
    eq($b->object('o')->downloadAsString(), 'x');
});

feature('upload.gzip', function () {
    $i = fresh(put(bucket('up-gzip'), 'o', gzencode(DATA), ['metadata' => ['contentEncoding' => 'gzip', 'contentType' => 'text/plain']]));
    eq([$i['contentEncoding'], $i['contentType'], $i['size']], ['gzip', 'text/plain', (string) strlen(gzencode(DATA))]);
}, 'no compression option; compressed by the test');

feature('upload.overwrite', function () {
    $b = bucket('up-over');
    $first = put($b, 'o', '1')->info()['generation'];
    ok(put($b, 'o', '2')->info()['generation'] > $first, 'generation grows');
    eq($b->object('o')->downloadAsString(), '2');
});

// ---- downloads ----

feature('download.bytes', function () {
    $o = put(bucket('down'), 'o', DATA);
    eq($o->downloadAsString(), DATA);
    eq($o->downloadAsStream()->getContents(), DATA);
    eq(file_get_contents('gs://php-down/o'), DATA);
});

feature('download.file', function () {
    $o = put(bucket('down-file'), 'o', DATA);
    $f = tmp();
    eq([$o->downloadToFile($f)->getMetadata('uri'), md5_file($f)], [$f, md5(DATA)]); // returns the file, open for writing only
    eq([copy('gs://php-down-file/o', $f), md5_file($f)], [true, md5(DATA)]);
});

feature('download.stream', function () {
    $o = put(bucket('down-stream'), 'o', DATA);
    $s = $o->downloadAsStream(['restOptions' => ['stream' => true]]);
    for ($got = ''; !$s->eof();) {
        $got .= $s->read(100_000);
    }
    eq($got, DATA);
    $r = fopen('gs://php-down-stream/o', 'r');
    eq(fstat($r)['size'], strlen(DATA));
    for ($got = ''; !feof($r);) {
        $got .= fread($r, 100_000);
    }
    eq([$got, ftell($r)], [DATA, strlen(DATA)]);
    fclose($r);
});

feature('download.range', function () {
    $o = put(bucket('down-range'), 'o', '0123456789');
    eq([$o->downloadAsString(range_('2-4')), $o->downloadAsString(range_('7-')), $o->downloadAsStreamAsync(range_('0-1'))->wait()->getContents()], ['234', '789', '01']);
    raises(416, fn() => $o->downloadAsString(range_('20-')));
}, 'no option of its own; the documented way is a Range header in restOptions');

feature('download.suffix', function () {
    eq(put(bucket('down-suffix'), 'o', '0123456789')->downloadAsString(range_('-3')), '789');
});

feature('download.chunked', function () {
    $o = put(bucket('down-chunked'), 'o', DATA);
    $s = $o->downloadAsStream(['validate' => false]);
    $s->seek(MB + 5);
    eq([$s->isSeekable(), $s->read(10)], [true, substr(DATA, MB + 5, 10)]);
    for ($got = '', $i = 0; $i < strlen(DATA); $i += MB) {
        $got .= $o->downloadAsString(range_($i . '-' . ($i + MB - 1)));
    }
    eq($got, DATA);
    eq(fseek(fopen('gs://php-down-chunked/o', 'r'), 5), -1);
}, 'no chunked download; seekable only with validate=false, on a stream buffered in full; gs:// files cannot seek');

feature('download.generation', function () {
    $b = bucket('down-gen', ['versioning' => ['enabled' => true]]);
    $old = put($b, 'o', 'old')->info()['generation'];
    put($b, 'o', 'new');
    $o = $b->object('o', ['generation' => $old]);
    eq([$o->identity()['generation'], $o->downloadAsString(), $b->object('o')->downloadAsString()], [$old, 'old', 'new']);
});

function gzipped(string $bucket): StorageObject
{
    return put(bucket($bucket), 'o', gzencode(DATA), ['metadata' => ['contentEncoding' => 'gzip']]);
}

feature('download.gzip_transcoded', function () {
    $o = gzipped('down-gz');
    eq($o->downloadAsString(), DATA);
    eq($o->downloadAsStreamAsync()->wait()->getContents(), DATA);
});

feature('download.gzip_raw', function () {
    eq(gzipped('down-gzraw')->downloadAsString(['restOptions' => ['headers' => ['Accept-Encoding' => 'gzip'], 'decode_content' => false]]), gzencode(DATA));
}, 'with the HTTP client\'s options in restOptions');

feature('download.checksum', function () {
    MAJOR < 2 && throw new NotAvailable('not in 1.x: Connection\Rest::downloadObject() never looks at X-Goog-Hash, there is no option validate and no HashValidatingStream');
    put(bucket('down-sum'), 'o', DATA);
    $object = function (?string $corrupt = null) {
        $send = HttpHandlerFactory::build();
        $handler = function ($r, $options = []) use ($send, $corrupt) {
            $res = $send($r, $options)->withoutHeader('X-Goog-Stored-Content-Encoding');
            return $corrupt ? $res->withBody(Utils::streamFor($corrupt)) : $res;
        };
        return client(['httpHandler' => $handler])->bucket('php-down-sum')->object('o');
    };
    foreach ([[], ['validate' => true], ['validate' => 'crc32'], ['validate' => 'crc32c'], ['validate' => 'md5']] as $v) {
        $s = $object()->downloadAsStream($v);
        eq([$s instanceof HashValidatingStream, $s->getContents()], [true, DATA]);
    }
    foreach ([false, 'none'] as $v) {
        eq($object()->downloadAsStream(['validate' => $v]) instanceof HashValidatingStream, false);
    }
    throws(UnexpectedValueException::class, fn() => $object('corrupt')->downloadAsStream()->getContents());
    throws(UnexpectedValueException::class, fn() => $object('corrupt')->downloadAsString(['validate' => 'md5']));
}, 'the SDK skips its validation if the response has X-Goog-Stored-Content-Encoding, even "identity"; the test removes this header in a custom httpHandler');

feature('download.precondition', function () {
    $o = put(bucket('down-cond'), 'o');
    $gen = $o->info()['generation'];
    $if = fn($cond) => ['restOptions' => ['query' => ['alt' => 'media'] + $cond]];
    eq($o->downloadAsString($if(['ifGenerationMatch' => $gen, 'ifMetagenerationMatch' => 1])), 'data');
    raises(412, fn() => $o->downloadAsString($if(['ifGenerationMatch' => 1])));
    raises(412, fn() => $o->downloadAsString($if(['ifMetagenerationMatch' => 9])));
    eq($o->downloadAsString($if(['ifGenerationNotMatch' => $gen])), ''); // 304 is no exception for the HTTP client
}, 'downloads ignore the ifGenerationMatch options, so the query is set with restOptions; a 304 is an empty result, not an error');

feature('download.missing', function () {
    $o = bucket('down-missing')->object('o');
    ok(raises(404, fn() => $o->downloadAsString()) instanceof Gx\NotFoundException, 'NotFoundException');
    raises(404, fn() => $o->downloadAsStreamAsync()->wait());
    eq(@file_get_contents('gs://php-down-missing/o'), false);
});

// ---- metadata ----

feature('object.get', function () {
    $o = put(bucket('obj-get'), 'o');
    $i = fresh($o);
    eq([$i['id'], $i['metageneration'], $i['size'], $i['storageClass']], ["php-obj-get/o/{$i['generation']}", '1', '4', 'STANDARD']);
    ok($i['etag'] && $i['timeCreated'] && $i['updated'] && $i['selfLink'], 'fields');
    ok(str_contains($i['mediaLink'], "generation={$i['generation']}"), 'mediaLink');
    ok(!isset($i['owner']) && fresh($o, ['projection' => 'full'])['owner']['entity'], 'owner only with projection=full');
    $s = stat('gs://php-obj-get/o');
    eq([$s['size'], $s['mtime'], $s['mode'], is_file('gs://php-obj-get/o')], [4, strtotime($i['updated']), StreamWrapper::FILE_WRITABLE_MODE, true]);
});

feature('object.exists', function () {
    $b = filled('obj-exists', 'o', 'dir/x');
    eq([$b->object('o')->exists(), $b->object('p')->exists()], [true, false]);
    eq(array_map(fn($p) => file_exists("gs://php-obj-exists/$p"), ['o', 'p', 'dir']), [true, false, true]);
    eq([is_dir('gs://php-obj-exists/dir'), is_dir('gs://php-obj-exists/o')], [true, false]);
});

feature('object.update', function () {
    $o = put(bucket('obj-update'), 'o');
    $o->update(['metadata' => ['k' => 'v'], 'cacheControl' => 'no-store', 'contentType' => 'x/y']);
    $i = fresh($o);
    eq([$i['metadata'], $i['cacheControl'], $i['contentType'], $i['metageneration']], [['k' => 'v'], 'no-store', 'x/y', '2']);
    $i = $o->update([], ['predefinedAcl' => 'publicRead', 'projection' => 'full']);
    ok(in_array('allUsers', array_column($i['acl'], 'entity')), 'predefinedAcl');
});

feature('object.metadata_remove', function () {
    $o = put(bucket('obj-unset'), 'o', 'x', ['metadata' => ['metadata' => ['a' => '1', 'b' => '2']]]);
    $o->update(['metadata' => ['a' => null]]);
    eq(fresh($o)['metadata'], ['b' => '2']);
    $o->update(['metadata' => null]);
    eq(isset(fresh($o)['metadata']), false);
});

feature('object.precondition', function () {
    $o = put(bucket('obj-cond'), 'o');
    raises(412, fn() => $o->update(['contentType' => 'x/y'], ['ifMetagenerationMatch' => 9]));
    $o->update(['contentType' => 'x/y'], ['ifMetagenerationMatch' => 1, 'ifGenerationMatch' => $o->info()['generation']]);
    $o->update(['contentType' => 'z/z'], ['ifMetagenerationNotMatch' => 2]); // refused with a 304, which is no exception for the HTTP client
    raises(412, fn() => $o->reload(['ifMetagenerationMatch' => 1]));
    raises(412, fn() => $o->exists(['ifGenerationMatch' => 1]));
    eq(fresh($o)['contentType'], 'x/y');
});

feature('object.storage_class', function () {
    $b = bucket('obj-class');
    put($b, 'o')->rewrite($b, ['storageClass' => 'NEARLINE']);
    eq(fresh($b->object('o'))['storageClass'], 'NEARLINE');
});

feature('object.custom_time', function () {
    $o = put(bucket('obj-time'), 'o');
    $o->update(['customTime' => '2024-01-02T00:00:00Z']);
    eq(strtotime(fresh($o)['customTime']), strtotime('2024-01-02 UTC'));
    raises(400, fn() => $o->update(['customTime' => '2024-01-01T00:00:00Z']));
});

feature('object.contexts', function () {
    MAJOR < 2 && throw new NotAvailable('not in 1.x: its Object schema (ServiceDefinition/storage-v1.json) has no contexts, and upload() ignores the option');
    $o = put(bucket('obj-ctx'), 'o', 'x', ['contexts' => ['custom' => ['dept' => ['value' => 'hr'], 'tier' => ['value' => '1']]]]);
    $got = fresh($o)['contexts']['custom'];
    eq([$got['dept']['value'], $got['tier']['value']], ['hr', '1']);
    ok($got['dept']['createTime'] && $got['dept']['updateTime'], 'times');
    $full = control()->viewObjectFullContext(Control\ViewObjectFullContextRequest::build(StorageControlClient::objectName('_', 'php-obj-ctx', 'o'), 'dept'));
    eq([$full->getType(), $full->getKey(), $full->getValue(), $full->hasCreateTime()], [Control\ObjectFullContext\Type::CUSTOM, 'dept', 'hr', true]);
    $o->update(['contexts' => ['custom' => ['dept' => ['value' => 'it'], 'tier' => null]]]);
    eq(array_map(fn($c) => $c['value'], fresh($o)['contexts']['custom']), ['dept' => 'it']);
    $o->update(['contexts' => null]);
    eq(fresh($o)['contexts']['custom'] ?? [], []);
});

feature('object.delete', function () {
    $b = filled('obj-del', 'o', 'p');
    $b->object('o')->delete();
    eq($b->object('o')->exists(), false);
    raises(404, fn() => $b->object('o')->delete());
    eq([unlink('gs://php-obj-del/p'), @unlink('gs://php-obj-del/p'), names($b->objects())], [true, false, []]);
});

feature('object.delete_precondition', function () {
    $o = put($b = bucket('obj-delcond'), 'o');
    raises(412, fn() => $b->object('o')->delete(['ifGenerationMatch' => 1]));
    raises(412, fn() => $b->object('o')->delete(['ifMetagenerationMatch' => 9]));
    $b->object('o')->delete(['ifGenerationMatch' => $o->info()['generation']]);
    eq($o->exists(), false);
});

// ---- listing ----

feature('list.all', function () {
    $b = filled('ls', 'b', 'a/2', 'a/1', 'A');
    $it = $b->objects();
    ok($it instanceof ObjectIterator, 'ObjectIterator');
    eq(names($it), ['A', 'a/1', 'a/2', 'b']);
    eq(names($b->objects(['resultLimit' => 3, 'maxResults' => 2])), ['A', 'a/1', 'a/2']);
    $dir = opendir('gs://php-ls');
    eq([readdir($dir), readdir($dir), readdir($dir), readdir($dir)], ['A', 'a', 'b', false]);
    rewinddir($dir);
    eq(readdir($dir), 'A');
    closedir($dir);
});

feature('list.prefix', function () {
    eq(names(filled('ls-prefix', 'a/1', 'a/2', 'b')->objects(['prefix' => 'a/'])), ['a/1', 'a/2']);
    eq(scandir('gs://php-ls-prefix/a'), ['1', '2']);
});

feature('list.delimiter', function () {
    $it = filled('ls-delim', 'a/1', 'a/2', 'b', 'c/d/e')->objects(['delimiter' => '/']);
    eq([names($it), $it->prefixes()], [['b'], ['a/', 'c/']]);
});

feature('list.trailing_delimiter', function () {
    $b = filled('ls-trail', 'dir/x', 'z');
    mkdir('gs://php-ls-trail/dir'); // creates the object 'dir/'
    $it = $b->objects(['delimiter' => '/', 'includeTrailingDelimiter' => true]);
    eq([names($it), $it->prefixes()], [['dir/', 'z'], ['dir/']]);
    rmdir('gs://php-ls-trail/dir');
    eq(names($b->objects()), ['dir/x', 'z']);
});

feature('list.paged', function () {
    $b = filled('ls-page', 'a', 'b', 'c', 'd', 'e');
    $it = $b->objects(['maxResults' => 2])->iterateByPage();
    ok($it instanceof ObjectPageIterator, 'ObjectPageIterator');
    $pages = $tokens = [];
    foreach ($it as $n => $page) {
        $pages[$n] = names($page);
        $tokens[] = $it->nextResultToken();
    }
    eq([$pages, count(array_filter($tokens))], [[['a', 'b'], ['c', 'd'], ['e']], 2]);
    eq(names($b->objects(['pageToken' => $tokens[0]])), ['c', 'd', 'e']);
    $it = $b->objects(['maxResults' => 2]);
    eq([$it->current()->name(), $it->nextResultToken()], ['a', $tokens[0]]);
});

feature('list.offsets', function () {
    eq(names(filled('ls-off', 'a', 'b', 'c', 'd', 'e')->objects(['startOffset' => 'b', 'endOffset' => 'd'])), ['b', 'c']);
}, 'not in the phpdoc, but passed through by the service definition');

feature('list.glob', function () {
    eq(names(filled('ls-glob', 'a.txt', 'd/b.txt', 'd/c.jpg')->objects(['matchGlob' => '**/*.txt'])), ['a.txt', 'd/b.txt']);
});

feature('list.versions', function () {
    $b = bucket('ls-ver', ['versioning' => ['enabled' => true]]);
    put($b, 'o');
    put($b, 'o');
    $got = iterator_to_array($b->objects(['versions' => true]));
    eq(names($got), ['o', 'o']);
    eq([isset($got[0]->info()['timeDeleted']), isset($got[1]->info()['timeDeleted'])], [true, false]);
});

feature('list.soft_deleted', function () {
    $b = filled('ls-soft', 'o');
    $b->object('o')->delete();
    [$o] = iterator_to_array($b->objects(['softDeleted' => true]));
    eq($o->name(), 'o');
    ok($o->info()['softDeleteTime'] && $o->info()['hardDeleteTime'], 'times');
});

feature('list.fields', function () {
    [$o] = iterator_to_array(filled('ls-fields', 'o')->objects(['fields' => 'items(name,size),nextPageToken']));
    eq($o->info(), ['name' => 'o', 'size' => '4']);
});

feature('list.folders_as_prefixes', function () {
    $b = hns('ls-folders');
    control()->createFolder(new Control\CreateFolderRequest(['parent' => StorageControlClient::bucketName('_', 'php-ls-folders'), 'folder_id' => 'empty/']));
    $it = $b->objects(['delimiter' => '/', 'includeFoldersAsPrefixes' => true]);
    eq([names($it), $it->prefixes()], [[], ['empty/']]);
});

feature('list.context_filter', function () {
    MAJOR < 2 && throw new NotAvailable('not in 1.x: objects.list has no parameter filter in ServiceDefinition/storage-v1.json, so objects() drops it');
    $b = filled('ls-ctx', 'b');
    put($b, 'a', 'x', ['contexts' => ['custom' => ['k' => ['value' => 'v']]]]);
    eq(names($b->objects(['filter' => 'contexts."k"="v"'])), ['a']);
});

// ---- copy, compose, move ----

feature('copy.same_bucket', function () {
    $b = bucket('cp');
    $o = put($b, 'o', 'x', ['metadata' => ['contentType' => 'a/b', 'metadata' => ['k' => 'v']]]);
    $c = $o->copy($b, ['name' => 'c', 'predefinedAcl' => 'publicRead']);
    $i = fresh($c, ['projection' => 'full']);
    eq([$c->downloadAsString(), $i['metadata'], $i['contentType'], in_array('allUsers', array_column($i['acl'], 'entity'))], ['x', ['k' => 'v'], 'a/b', true]);
});

feature('copy.cross_bucket', function () {
    $to = bucket('cp-to');
    $o = put(bucket('cp-from'), 'o');
    eq([$o->copy('php-cp-to')->identity()['bucket'], $to->object('o')->downloadAsString()], ['php-cp-to', 'data']);
    eq($o->rewrite($to, ['name' => 'r'])->downloadAsString(), 'data');
    $o->rename('renamed', ['destinationBucket' => 'php-cp-to']);
    eq([$o->exists(), $to->object('renamed')->exists()], [false, true]);
});

feature('copy.override_metadata', function () {
    $b = bucket('cp-meta');
    $o = put($b, 'o', 'x', ['metadata' => ['contentType' => 'a/b', 'metadata' => ['old' => '1']]]);
    foreach (['copy', 'rewrite'] as $method) {
        $i = fresh($o->$method($b, ['name' => $method, 'contentType' => 'c/d', 'metadata' => ['new' => '2']]));
        eq([$i['metadata'], $i['contentType']], [['new' => '2'], 'c/d']);
    }
}, 'not in the phpdoc, but passed through by the service definition');

feature('copy.precondition', function () {
    $b = filled('cp-cond', 'o', 'c');
    foreach (['copy', 'rewrite'] as $method) {
        raises(412, fn() => $b->object('o')->$method($b, ['name' => 'c', 'ifGenerationMatch' => 0]));
        raises(412, fn() => $b->object('o')->$method($b, ['name' => 'd', 'ifSourceGenerationMatch' => 1]));
        raises(412, fn() => $b->object('o')->$method($b, ['name' => 'd', 'ifSourceMetagenerationMatch' => 9]));
    }
});

feature('copy.generation', function () {
    $b = bucket('cp-gen', ['versioning' => ['enabled' => true]]);
    $old = put($b, 'o', 'old')->info()['generation'];
    put($b, 'o', 'new');
    $b->object('o', ['generation' => $old])->copy($b);
    eq($b->object('o')->downloadAsString(), 'old');
});

feature('rewrite.multi_call', function () {
    $tokens = [];
    $send = HttpHandlerFactory::build();
    $c = client(['httpHandler' => function ($r, $options = []) use ($send, &$tokens) {
        $res = $send($r, $options);
        if (str_contains($r->getUri()->getPath(), '/rewriteTo/')) {
            parse_str($r->getUri()->getQuery(), $q);
            $tokens[] = $q['rewriteToken'] ?? null;
        }
        return $res;
    }]);
    $b = $c->bucket(bucket('rewrite')->name());
    $o = put($b, 'o', DATA)->rewrite($b, ['name' => 'c', 'maxBytesRewrittenPerCall' => MB, 'storageClass' => 'NEARLINE', 'destinationKmsKeyName' => KMS]);
    eq([$o->downloadAsString(), count($tokens) >= 3, $tokens[0], count(array_filter($tokens))], [DATA, true, null, count($tokens) - 1]);
    ok(str_starts_with(fresh($o)['kmsKeyName'], KMS), 'kmsKeyName');
});

feature('compose.basic', function () {
    $b = bucket('compose');
    $o = $b->compose([put($b, '1', 'a'), put($b, '2', 'b')], 'c', ['metadata' => ['contentType' => 'a/b', 'metadata' => ['k' => 'v']], 'predefinedAcl' => 'publicRead', 'kmsKeyName' => KMS]);
    $i = fresh($o, ['projection' => 'full']);
    eq([$o->downloadAsString(), $i['componentCount'], isset($i['md5Hash']), $i['contentType'], $i['metadata']], ['ab', 2, false, 'a/b', ['k' => 'v']]);
    ok(in_array('allUsers', array_column($i['acl'], 'entity')) && str_starts_with($i['kmsKeyName'], KMS), 'ACL and KMS key');
    eq($b->compose(['1', '2', 'c'], 'names.txt')->info()['contentType'], 'text/plain');
});

feature('compose.precondition', function () {
    $b = bucket('compose-cond');
    $o = put($b, 'o');
    $p = put($b, 'p');
    $c = $b->compose([$o, $p], 'c', ['metadata' => ['contentType' => 'a/b']]);
    $src = fn($gen) => ['metadata' => ['contentType' => 'a/b'], 'sourceObjects' => [['name' => 'o', 'objectPreconditions' => ['ifGenerationMatch' => $gen]], ['name' => 'p']]];
    $c = $b->compose([$o, $p], 'c', $src($o->info()['generation']) + ['ifGenerationMatch' => $c->info()['generation'], 'ifMetagenerationMatch' => 1]);
    raises(412, fn() => $b->compose([$o, $p], 'd', $src(1)));
    raises(412, fn() => $b->compose([$o, $p], 'c', $src($o->info()['generation']) + ['ifGenerationMatch' => 1]));
    eq($b->object('d')->exists(), false);
}, 'source preconditions only by passing the raw sourceObjects; ifGenerationMatch=0 is silently dropped by the SDK (array_filter)');

feature('compose.delete_sources', function () {
    MAJOR < 2 && throw new NotAvailable('not in 1.x: ComposeRequest has no deleteSourceObjects in ServiceDefinition/storage-v1.json, so compose() drops it');
    $b = filled('compose-del', '1', '2');
    $b->compose(['1', '2'], 'c.txt', ['deleteSourceObjects' => true]);
    eq(names($b->objects()), ['c.txt']);
});

feature('move.object', function () {
    $b = filled('move', 'o', 'dir/1', 'dir/2');
    raises(412, fn() => $b->object('o')->move('dir/1', ['ifGenerationMatch' => 0]));
    $m = $b->object('o')->move('m', ['ifGenerationMatch' => 0, 'ifSourceMetagenerationMatch' => 1]);
    eq([$m->name(), names($b->objects()), $m->downloadAsString()], ['m', ['dir/1', 'dir/2', 'm'], 'data']);
    // rename() and the wrapper copy and delete; the wrapper also does it for directories.
    $b->object('m')->rename('n');
    rename('gs://php-move/n', 'gs://php-move/k');
    rename('gs://php-move/dir', 'gs://php-move/new');
    eq(names($b->objects()), ['k', 'new/1', 'new/2']);
});

// ---- versions, soft delete, holds ----

feature('version.lifecycle', function () {
    $b = bucket('ver', ['versioning' => ['enabled' => true]]);
    $gen = put($b, 'o')->info()['generation'];
    $b->object('o')->delete();
    eq($b->object('o')->exists(), false);
    $old = $b->object('o', ['generation' => $gen]);
    eq([$old->downloadAsString(), isset($old->info()['timeDeleted'])], ['data', true]);
    $old->delete();
    eq(names($b->objects(['versions' => true])), []);
});

feature('soft.restore', function () {
    $b = bucket('soft');
    $gen = put($b, 'o', 'data', ['predefinedAcl' => 'publicRead'])->info()['generation'];
    $b->object('o')->delete();
    $gone = $b->object('o', ['generation' => $gen]);
    ok($gone->reload(['softDeleted' => true])['softDeleteTime'], 'softDeleteTime');
    raises(412, fn() => $b->restore('o', $gen, ['ifMetagenerationMatch' => 9]));
    $new = $b->restore('o', $gen, ['copySourceAcl' => true]);
    ok($new->info()['generation'] !== $gen, 'new generation');
    eq([$b->object('o')->downloadAsString(), $new->acl()->get(['entity' => 'allUsers'])['role']], ['data', 'READER']);
});

function holds(string $field): void
{
    $o = put(bucket('hold-' . strtolower($field)), 'o');
    $o->update([$field => true]);
    eq(fresh($o)[$field], true);
    raises(403, fn() => $o->delete());
    $o->update([$field => false]);
    $o->delete();
}

feature('hold.temporary', fn() => holds('temporaryHold'));
feature('hold.event_based', fn() => holds('eventBasedHold'));

feature('retention.object', function () {
    $b = bucket('retention', ['enableObjectRetention' => true]);
    $at = fn($minutes) => gmdate('Y-m-d\TH:i:s\Z', time() + 60 * $minutes);
    $o = put($b, 'o', 'x', ['retention' => ['mode' => 'Unlocked', 'retainUntilTime' => $at(60)]]);
    $i = fresh($o);
    eq([$i['retention']['mode'], isset($i['retentionExpirationTime'])], ['Unlocked', true]);
    raises(403, fn() => $o->delete());
    raises(403, fn() => $o->update(['retention' => null]));
    $o->update(['retention' => null], ['overrideUnlockedRetention' => true]);
    $o->delete();
    $p = put($b, 'p');
    $p->update(['retention' => ['mode' => 'Locked', 'retainUntilTime' => $at(60)]]);
    raises(403, fn() => $p->update(['retention' => ['mode' => 'Locked', 'retainUntilTime' => $at(30)]], ['overrideUnlockedRetention' => true]));
});

// ---- encryption ----

function key_(string $char): array
{
    $raw = str_repeat($char, 32);
    return ['encryptionKey' => base64_encode($raw), 'encryptionKeySHA256' => base64_encode(hash('sha256', $raw, true))];
}

feature('csek.roundtrip', function () {
    $b = bucket('csek');
    $key = key_('k');
    put($b, 'o', 'secret', $key);
    $o = $b->object('o', $key);
    eq([$o->downloadAsString(), $b->object('o')->downloadAsString($key)], ['secret', 'secret']);
    eq($o->info()['customerEncryption'], ['encryptionAlgorithm' => 'AES256', 'keySha256' => $key['encryptionKeySHA256']]);
    eq(put($b, 'p', 'x', ['encryptionKey' => $key['encryptionKey']])->downloadAsString(), 'x'); // the hash is optional
    eq(file_get_contents('gs://php-csek/o', false, stream_context_create(['gs' => $key])), 'secret');
    eq([isset($o->reload()['md5Hash']), isset(fresh($o)['md5Hash'])], [true, false]); // hashes only for those who have the key
});

feature('csek.wrong_key', function () {
    $b = bucket('csek-wrong');
    put($b, 'o', 'secret', key_('k'));
    raises(400, fn() => $b->object('o')->downloadAsString());
    raises(400, fn() => $b->object('o', key_('K'))->downloadAsString());
});

feature('csek.rotate', function () {
    $b = bucket('csek-rotate');
    ['encryptionKey' => $new, 'encryptionKeySHA256' => $sha] = key_('K');
    $o = put($b, 'o', 'secret', key_('k'))->rewrite($b, ['destinationEncryptionKey' => $new, 'destinationEncryptionKeySHA256' => $sha]);
    eq([$o->downloadAsString(), $b->object('o', key_('K'))->downloadAsString()], ['secret', 'secret']);
    raises(400, fn() => $b->object('o', key_('k'))->downloadAsString());
});

feature('csek.resumable', function () {
    $o = put(bucket('csek-res'), 'o', DATA, key_('k') + ['resumable' => true, 'chunkSize' => KIB256]);
    eq([$o->downloadAsString(range_('5-9')), $o->downloadAsString()], [substr(DATA, 5, 5), DATA]);
});

feature('csek.compose_copy', function () {
    $b = bucket('csek-compose');
    $o = put($b, '1', 'a', key_('k'));
    eq($o->rewrite($b, ['name' => 'plain'])->downloadAsString(), 'a');
    $compose = fn() => $b->compose([$o, put($b, '2', 'b', key_('k'))], 'c.txt', key_('k'));
    if (MAJOR < 2) {
        raises(400, $compose);
        return;
    }
    $c = $compose();
    eq([$c->downloadAsString(), $b->object('c.txt', key_('k'))->info()['customerEncryption']['keySha256']], ['ab', key_('k')['encryptionKeySHA256']]);
    raises(400, fn() => $b->object('c.txt')->downloadAsString());
}, MAJOR < 2 ? 'copy only; Bucket.compose does not send the customer key' : null);

// ---- access control ----

function acl(Acl $acl): void
{
    $who = 'user-a@b.c';
    eq($acl->add($who, Acl::ROLE_READER)['role'], 'READER');
    $entry = $acl->get(['entity' => $who]);
    eq([$entry['entity'], $entry['email'], $entry['role']], [$who, 'a@b.c', 'READER']);
    eq($acl->update($who, Acl::ROLE_OWNER)['role'], 'OWNER');
    eq(array_column($acl->get(), 'role', 'entity')[$who], 'OWNER');
    $acl->delete($who);
    raises(404, fn() => $acl->get(['entity' => $who]));
}

feature('acl.bucket', function () {
    $b = bucket('acl');
    acl($b->acl());
    eq($b->acl()->add('user-w@b.c', Acl::ROLE_WRITER)['role'], 'WRITER');
    $b->update(['acl' => [], 'predefinedAcl' => 'publicRead']);
    ok(in_array('allUsers', array_column($b->acl()->get(), 'entity')), 'predefinedAcl');
});

feature('acl.default_object', function () {
    $b = bucket('acl-default');
    acl($b->defaultAcl());
    $b->defaultAcl()->add('user-a@b.c', Acl::ROLE_READER);
    eq(put($b, 'o')->acl()->get(['entity' => 'user-a@b.c'])['role'], 'READER');
});

feature('acl.object', function () {
    $o = put(bucket('acl-obj'), 'o');
    acl($o->acl());
    $o->update([], ['predefinedAcl' => 'publicRead']);
    ok(in_array('allUsers', array_column($o->acl()->get(), 'entity')), 'public');
    eq(http('GET', HOST . '/php-acl-obj/o')->getBody()->getContents(), 'data');
    $o->update([], ['predefinedAcl' => 'private']);
    eq(in_array('allUsers', array_column($o->acl()->get(), 'entity')), false);
}, 'public and private by predefinedAcl, there is no helper');

feature('acl.entities', function () {
    $acl = bucket('acl-kinds')->acl();
    foreach (['user-u@b.c', 'group-g@b.c', 'domain-b.c', 'project-viewers-123', 'allUsers', 'allAuthenticatedUsers'] as $e) {
        $acl->add($e, Acl::ROLE_READER);
        eq($acl->get(['entity' => $e])['entity'], $e);
    }
    ok(array_filter(array_column($acl->get(), 'entity'), fn($e) => str_starts_with($e, 'project-owners-')), 'project team default');
});

feature('iam.get_set', function () {
    $iam = bucket('iam')->iam();
    $role = 'roles/storage.objectViewer';
    $policy = new PolicyBuilder($iam->policy());
    $iam->setPolicy($policy->addBinding($role, ['allUsers', 'user:a@b.c']));
    $members = array_column($iam->reload()['bindings'], 'members', 'role');
    sort($members[$role]);
    eq($members[$role], ['allUsers', 'user:a@b.c']);
    $iam->setPolicy((new PolicyBuilder($iam->policy()))->removeBinding($role, ['allUsers', 'user:a@b.c'])->result());
    eq(isset(array_column($iam->reload()['bindings'], 'members', 'role')[$role]), false);
});

feature('iam.etag_conflict', function () {
    $iam = bucket('iam-etag')->iam();
    $old = $iam->policy();
    $new = $iam->setPolicy((new PolicyBuilder($old))->addBinding('roles/storage.objectViewer', ['allUsers']));
    ok($new['etag'] !== $old['etag'], 'etag changes');
    raises(412, fn() => $iam->setPolicy($old));
    raises(412, fn() => $iam->setPolicy((new PolicyBuilder($iam->reload()))->setEtag($old['etag'])));
});

feature('iam.conditions', function () {
    $iam = bucket('iam-cond')->iam();
    $binding = ['role' => 'roles/storage.objectViewer', 'members' => ['user:a@b.c'],
        'condition' => ['title' => 't', 'description' => 'd', 'expression' => 'resource.name.startsWith("x")']];
    $p = $iam->policy(['requestedPolicyVersion' => 3]);
    $iam->setPolicy((new PolicyBuilder($p))->setVersion(3)->setBindings([...$p['bindings'], $binding]));
    $p = $iam->reload(['requestedPolicyVersion' => 3]);
    $got = array_values(array_filter($p['bindings'], fn($x) => isset($x['condition'])));
    eq([$p['version'], $got], [3, [$binding]]);
});

feature('iam.test_permissions', function () {
    $want = ['storage.objects.get', 'storage.objects.list'];
    eq(bucket('iam-test')->iam()->testPermissions($want), $want);
});

// ---- signed URLs ----

const SIGN = ['version' => 'v4', 'keyFilePath' => SA];
define('SOON', new DateTimeImmutable('+5 minutes'));

feature('signed.v4_get', function () {
    $b = bucket('sig');
    $o = put($b, 'a b+é');
    eq((string) http('GET', $o->signedUrl(SOON, SIGN))->getBody(), 'data');
    // Other ways to give the expiry and the key: a Timestamp or seconds, a decoded key file or the credentials of the client.
    $time = $GLOBALS['client']->timestamp(new DateTime('+5 minutes'));
    eq((string) http('GET', $o->signedUrl($time, ['version' => 'v4', 'keyFile' => json_decode(file_get_contents(SA), true), 'forceOpenssl' => true]))->getBody(), 'data');
    $own = new StorageClient(['keyFilePath' => SA, 'apiEndpoint' => HOST]);
    eq((string) http('GET', $own->bucket('php-sig')->object('a b+é')->signedUrl(time() + 300, ['version' => 'v4', 'helper' => SigningHelper::getHelper()]))->getBody(), 'data');
    ok(str_contains((string) http('GET', $b->signedUrl(SOON, SIGN))->getBody(), '<Key>'), 'bucket listing');
    eq((string) http('GET', $b->object('a b+é', ['generation' => $o->info()['generation']])->signedUrl(SOON, SIGN))->getBody(), 'data');
}, 'the URL always names https://storage.googleapis.com; sent to the emulator with that Host header');

feature('signed.v4_put', function () {
    $b = bucket('sig-put');
    $md5 = base64_encode(md5('x', true));
    $url = $b->object('o')->signedUrl(SOON, SIGN + ['method' => 'PUT', 'contentType' => 'a/b', 'contentMd5' => $md5]);
    eq(http('PUT', $url, 'x', ['Content-Type' => 'a/b', 'Content-MD5' => $md5])->getStatusCode(), 200);
    eq([$b->object('o')->info()['contentType'], $b->object('o')->downloadAsString()], ['a/b', 'x']);
});

feature('signed.v4_headers_query', function () {
    $b = bucket('sig-hdr');
    $o = $b->object('o');
    $h = ['x-goog-meta-k' => 'v'];
    eq(http('PUT', $o->signedUrl(SOON, SIGN + ['method' => 'PUT', 'headers' => $h]), 'x', $h)->getStatusCode(), 200);
    eq($o->info()['metadata'], ['k' => 'v']);
    $r = http('GET', $o->signedUrl(SOON, SIGN + ['responseDisposition' => 'attachment; filename=f', 'responseType' => 'q/r', 'queryParams' => ['extra' => '1']]));
    eq([$r->getHeaderLine('Content-Disposition'), $r->getHeaderLine('Content-Type')], ['attachment; filename=f', 'q/r']);
    eq(http('GET', $o->signedUrl(SOON, SIGN + ['saveAsName' => 'a b']))->getHeaderLine('Content-Disposition'), 'attachment; filename="a b"');
});

/** A client which sends everything to the emulator, also what the SDK addresses to storage.googleapis.com. */
function rerouted(): StorageClient
{
    $send = HttpHandlerFactory::build();
    return client(['httpHandler' => fn($r, $options = []) => $send(reroute($r), $options)]);
}

feature('signed.v4_resumable', function () {
    $b = bucket('sig-res');
    $r = http('POST', $b->object('o')->signedUploadUrl(SOON, SIGN), '', ['x-goog-resumable' => 'start']);
    eq($r->getStatusCode(), 201);
    eq(http('PUT', $r->getHeaderLine('Location'), 'resumed')->getStatusCode(), 200);
    eq($b->object('o')->downloadAsString(), 'resumed');
    // The same with the uploader of the SDK.
    $c = rerouted();
    $o = $c->bucket('php-sig-res')->object('p');
    $up = $c->signedUrlUploader($o->signedUploadUrl(SOON, SIGN + ['contentType' => 'a/b']), DATA, ['contentType' => 'a/b', 'chunkSize' => MB, 'origin' => '*']);
    ok($up instanceof SignedUrlUploader, 'SignedUrlUploader');
    $up->upload();
    eq([$o->info()['contentType'], $o->downloadAsString()], ['a/b', DATA]);
    $url = $c->bucket('php-sig-res')->object('q')->beginSignedUploadSession(SIGN + ['contentType' => 'a/b', 'origin' => 'https://a.test']);
    eq(http('PUT', $url, 'q')->getStatusCode(), 200);
    eq($b->object('q')->downloadAsString(), 'q');
}, 'signedUrlUploader and beginSignedUploadSession call storage.googleapis.com, a custom httpHandler redirects them');

feature('signed.v4_delete', function () {
    $o = put(bucket('sig-del'), 'o');
    eq([http('DELETE', $o->signedUrl(SOON, SIGN + ['method' => 'DELETE']))->getStatusCode(), $o->exists()], [204, false]);
});

feature('signed.v2_get', function () {
    $b = bucket('sig-v2');
    $o = put($b, 'a b');
    eq((string) http('GET', $o->signedUrl(SOON, ['keyFilePath' => SA]))->getBody(), 'data'); // v2 is still the default
    $r = http('GET', $o->signedUrl(SOON, ['version' => 'v2', 'keyFilePath' => SA, 'responseType' => 'q/r', 'saveAsName' => 'f']));
    eq([$r->getHeaderLine('Content-Type'), $r->getHeaderLine('Content-Disposition')], ['q/r', 'attachment; filename="f"']);
});

feature('signed.expired', function () {
    $url = put(bucket('sig-exp'), 'o')->signedUrl(time() + 1, SIGN);
    sleep(3);
    $r = http('GET', $url);
    eq([$r->getStatusCode(), str_contains((string) $r->getBody(), 'ExpiredToken')], [400, true]);
});

feature('signed.url_styles', function () {
    $o = put(bucket('sig-style'), 'o');
    $urls = ['https://php-sig-style.storage.googleapis.com/o?' => ['virtualHostedStyle' => true],
        'http://php-sig-style.gcs:4443/o?' => ['bucketBoundHostname' => 'php-sig-style.gcs:4443', 'scheme' => 'http']];
    foreach ($urls as $start => $style) {
        $url = $o->signedUrl(SOON, SIGN + $style);
        ok(str_starts_with($url, $start), $url);
        eq((string) http('GET', $url)->getBody(), 'data');
    }
    $scheme = MAJOR < 2 ? 'http' : 'https';
    ok(str_starts_with($o->signedUrl(SOON, SIGN + ['bucketBoundHostname' => 'https://cdn.test']), "$scheme://cdn.test/o?"), 'custom domain');
}, 'a custom domain is only generated; it needs DNS and a load balancer to be served' . (MAJOR < 2 ? '; the scheme of bucketBoundHostname is ignored without the option scheme' : ''));

function form(array $policy, string $data): int
{
    $parts = array_map(fn($k, $v) => ['name' => $k, 'contents' => $v], array_keys($policy['fields']), $policy['fields']);
    $body = new GuzzleHttp\Psr7\MultipartStream([...$parts, ['name' => 'file', 'contents' => $data, 'filename' => 'f']]);
    return http('POST', $policy['url'], $body, ['Content-Type' => 'multipart/form-data; boundary=' . $body->getBoundary()])->getStatusCode();
}

feature('signed.post_policy', function () {
    $b = bucket('sig-post');
    $o = ['keyFilePath' => SA, 'fields' => ['x-goog-meta-k' => 'v', 'success_action_status' => '201'], 'conditions' => [['content-length-range', 0, 4]]];
    $p = $b->generateSignedPostPolicyV4('o', SOON, $o);
    eq($p['url'], 'https://storage.googleapis.com/php-sig-post/');
    eq([form($p, 'too long'), $b->object('o')->exists(), form($p, 'fine')], [400, false, 201]);
    eq([$b->object('o')->info()['metadata'], $b->object('o')->downloadAsString()], [['k' => 'v'], 'fine']);
    $p = $b->generateSignedPostPolicyV4('v', SOON, ['keyFilePath' => SA, 'virtualHostedStyle' => true]);
    eq([$p['url'], form($p, 'virtual'), $b->object('v')->downloadAsString()], ['https://php-sig-post.storage.googleapis.com/', 204, 'virtual']);
});

// ---- other resources ----

feature('notification.crud', function () {
    $b = bucket('notif');
    $n = $b->createNotification('topic', ['custom_attributes' => ['a' => 'b'], 'event_types' => ['OBJECT_FINALIZE'], 'object_name_prefix' => 'p/', 'payload_format' => 'JSON_API_V1']);
    $got = $b->notification($n->id());
    $i = $got->info();
    eq([$i['topic'], $i['custom_attributes'], $i['event_types'], $i['object_name_prefix'], $i['payload_format']],
        ['//pubsub.googleapis.com/projects/' . PROJECT . '/topics/topic', ['a' => 'b'], ['OBJECT_FINALIZE'], 'p/', 'JSON_API_V1']);
    $m = $b->createNotification('projects/other/topics/t', ['payload_format' => 'NONE']);
    eq($m->reload()['topic'], '//pubsub.googleapis.com/projects/other/topics/t');
    $ids = array_map(fn($x) => $x->identity()['notification'], iterator_to_array($b->notifications()));
    sort($ids);
    $want = [$n->id(), $m->id()];
    sort($want);
    eq($ids, $want);
    eq(count(iterator_to_array($b->notifications(['resultLimit' => 1]))), 1);
    $got->delete();
    eq([$got->exists(), $m->exists()], [false, true]);
    raises(404, fn() => $got->reload());
});

feature('hmac.crud', function () {
    global $client;
    $mail = 'php@x.iam.gserviceaccount.com';
    $created = $client->createHmacKey($mail);
    $k = $created->hmacKey();
    eq([strlen($created->secret()), $k->info()['state'], $k->info()['serviceAccountEmail'], $k->info()['projectId']], [40, 'ACTIVE', $mail, PROJECT]);
    $list = fn($options = []) => array_map(fn($x) => $x->accessId(), iterator_to_array($client->hmacKeys($options + ['serviceAccountEmail' => $mail])));
    eq($list(), [$k->accessId()]);
    raises(400, fn() => $k->delete());
    eq($k->update('INACTIVE')['state'], 'INACTIVE');
    eq($client->hmacKey($k->accessId())->info()['state'], 'INACTIVE');
    $k->delete();
    eq([$k->reload()['state'], $list(), $list(['showDeletedKeys' => true])], ['DELETED', [], [$k->accessId()]]);
    $other = $client->createHmacKey($mail, ['projectId' => 'php-other'])->hmacKey();
    eq([$client->hmacKey($other->accessId(), 'php-other')->reload()['projectId'], $list(['projectId' => 'php-other'])], ['php-other', [$other->accessId()]]);
});

feature('project.service_account', function () {
    ok(str_contains($GLOBALS['client']->getServiceAccount(), '@'), 'e-mail address');
});

na('batch.requests', 'no batch API: no method of StorageClient or Bucket combines calls, Connection\Rest sends one HTTP request per call');

// ---- transfer helpers ----

feature('transfer.upload_many', function () {
    $b = bucket('tm-up');
    $files = [];
    for ($i = 0; $i < 5; $i++) {
        $files["f$i"] = tmp("content $i");
    }
    $done = Promises::unwrap(array_map(fn($name, $f) => $b->uploadAsync(fopen($f, 'r'), ['name' => $name, 'metadata' => ['contentType' => 'a/b']]), array_keys($files), $files));
    eq([names($done), $done[4]->info()['contentType'], $b->object('f3')->downloadAsString()], [array_keys($files), 'a/b', 'content 3']);
    raises(412, fn() => $b->uploadAsync('x', ['name' => 'f0', 'ifGenerationMatch' => 0])->wait());
}, 'no bulk helper; uploadAsync() promises, the documented way for many objects');

feature('transfer.download_many', function () {
    $dir = tmp() . '.d';
    mkdir($dir);
    $all = array_map(fn($o) => $o->downloadAsStreamAsync()->then(fn($s) => Utils::copyToStream($s, Utils::streamFor(fopen("$dir/{$o->name()}", 'w')))),
        iterator_to_array(filled('tm-down', 'a', 'b', 'c')->objects()));
    Promises::unwrap($all);
    eq([scandir($dir), file_get_contents("$dir/b")], [['.', '..', 'a', 'b', 'c'], 'data']);
}, 'no bulk helper; downloadAsStreamAsync() promises, the documented way for many objects');

feature('transfer.chunked_upload', function () {
    $b = bucket('tm-parts');
    $parts = str_split(DATA, MB);
    $sources = Promises::unwrap(array_map(fn($i, $p) => $b->uploadAsync($p, ['name' => "o.part$i"]), array_keys($parts), $parts));
    $o = $b->compose($sources, 'o', ['metadata' => ['contentType' => 'a/b'], 'deleteSourceObjects' => true]);
    MAJOR < 2 && array_map(fn($s) => $s->delete(), $sources);
    eq([$o->downloadAsString(), names($b->objects())], [DATA, ['o']]);
}, 'no helper; a parallel composite upload put together from uploadAsync() and compose()' . (MAJOR < 2 ? ', which cannot delete the sources' : ''));

feature('transfer.chunked_download', function () {
    $o = put(bucket('tm-ranges'), 'o', DATA);
    $ranges = array_map(fn($i) => $i . '-' . ($i + MB - 1), range(0, strlen(DATA), MB));
    $parts = Promises::unwrap(array_map(fn($r) => $o->downloadAsStreamAsync(range_($r))->then(fn($s) => $s->getContents()), $ranges));
    eq(implode('', $parts), DATA);
}, 'no helper; Range headers with downloadAsStreamAsync()');

// ---- folders ----

function resourceNames(iterable $it): array
{
    return array_map(fn($x) => $x->getName(), iterator_to_array($it, false));
}

feature('folder.crud', function () {
    $b = hns('folders');
    $c = control();
    $parent = StorageControlClient::bucketName('_', 'php-folders');
    $path = fn($id) => StorageControlClient::folderName('_', 'php-folders', $id);
    $create = fn($id, $recursive = false) => $c->createFolder(new Control\CreateFolderRequest(['parent' => $parent, 'folder_id' => $id, 'recursive' => $recursive]));
    $get = fn($id, $conditions = []) => $c->getFolder(new Control\GetFolderRequest(['name' => $path($id)] + $conditions));
    $list = fn($options = []) => $c->listFolders(new Control\ListFoldersRequest(['parent' => $parent] + $options));
    $f = $create('a/');
    eq([$f->getName(), (int) $f->getMetageneration(), $f->hasCreateTime()], ['projects/_/buckets/php-folders/folders/a/', 1, true]);
    raises(Code::ALREADY_EXISTS, fn() => $create('a/'));
    throws(Google\ApiCore\ApiException::class, fn() => $create('b/c/'));
    $create('b/c/', true);
    eq($get('b/c/', ['if_metageneration_match' => 1])->getName(), $path('b/c/'));
    raises(Code::FAILED_PRECONDITION, fn() => $get('b/c/', ['if_metageneration_match' => 9]));
    raises(Code::ABORTED, fn() => $get('b/c/', ['if_metageneration_not_match' => 1]));

    eq(resourceNames($list()), array_map($path, ['a/', 'b/', 'b/c/']));
    eq(resourceNames($list(['prefix' => 'b/'])), array_map($path, ['b/', 'b/c/']));
    eq(resourceNames($list(['delimiter' => '/'])), array_map($path, ['a/', 'b/']));
    eq(resourceNames($list(['lexicographic_start' => 'b/', 'lexicographic_end' => 'b/c/'])), [$path('b/')]);
    $page = $list(['page_size' => 2])->getPage();
    eq([resourceNames($page), resourceNames($page->getNextPage())], [array_map($path, ['a/', 'b/']), [$path('b/c/')]]);
    eq(resourceNames($list(['page_size' => 1])->iterateAllElements()), array_map($path, ['a/', 'b/', 'b/c/']));

    raises(Code::FAILED_PRECONDITION, fn() => $c->deleteFolder(Control\DeleteFolderRequest::build($path('b/'))));
    $c->deleteFolder(Control\DeleteFolderRequest::build($path('a/')));
    raises(Code::NOT_FOUND, fn() => $get('a/'));
    put($b, 'b/c/o');
    $op = $c->deleteFolderRecursive(Control\DeleteFolderRecursiveRequest::build($path('b/')));
    $op->pollUntilComplete();
    eq([$op->operationSucceeded(), resourceNames($list()), names($b->objects())], [true, [], []]);
});

feature('folder.rename', function () {
    $b = hns('rename');
    $c = control();
    $path = fn($id) => StorageControlClient::folderName('_', 'php-rename', $id);
    $c->createFolder(Control\CreateFolderRequest::build(StorageControlClient::bucketName('_', 'php-rename'), new Control\Folder(), 'old/'));
    put($b, 'old/x');
    $op = $c->renameFolder(Control\RenameFolderRequest::build($path('old/'), 'new/'));
    $op->pollUntilComplete();
    eq([$op->operationSucceeded(), $op->getResult()?->getName()], [true, $path('new/')]);
    eq([$op->getMetadata()->getSourceFolderId(), $op->getMetadata()->getDestinationFolderId()], ['old/', 'new/']);
    eq([names($b->objects()), $b->object('new/x')->downloadAsString()], [['new/x'], 'data']);
    raises(Code::NOT_FOUND, fn() => $c->getFolder(Control\GetFolderRequest::build($path('old/'))));

    // The operation can be looked up again by its name.
    $again = $c->resumeOperation($op->getName(), 'RenameFolder');
    $again->reload();
    eq([$again->isDone(), $again->getResult()?->getName()], [true, $path('new/')]);
});

feature('managed_folder.crud', function () {
    $b = bucket('managed', ['iamConfiguration' => ['uniformBucketLevelAccess' => ['enabled' => true]]]);
    $c = control();
    $parent = StorageControlClient::bucketName('_', 'php-managed');
    $path = fn($id) => StorageControlClient::managedFolderName('_', 'php-managed', $id);
    $name = $path('a/');
    $create = fn($id) => $c->createManagedFolder(Control\CreateManagedFolderRequest::build($parent, new Control\ManagedFolder(), $id));
    $get = fn() => $c->getManagedFolder(Control\GetManagedFolderRequest::build($name));
    $list = fn($options = []) => $c->listManagedFolders(new Control\ListManagedFoldersRequest(['parent' => $parent] + $options));
    $f = $create('a/');
    eq([$f->getName(), (int) $f->getMetageneration(), $f->hasCreateTime()], ['projects/_/buckets/php-managed/managedFolders/a/', 1, true]);
    raises(Code::ALREADY_EXISTS, fn() => $create('a/'));
    $create('b/');
    eq([$get()->getName(), StorageControlClient::parseName($name, 'managedFolder')], [$name, ['project' => '_', 'bucket' => 'php-managed', 'managed_folder' => 'a/']]);
    eq(resourceNames($list(['page_size' => 1])), [$path('a/'), $path('b/')]);
    eq(resourceNames($list(['prefix' => 'b'])), [$path('b/')]);

    $policy = $c->getIamPolicy(new GetIamPolicyRequest(['resource' => $name]));
    $policy->setBindings([new Binding(['role' => 'roles/storage.objectViewer', 'members' => ['allUsers']])]);
    $c->setIamPolicy(new SetIamPolicyRequest(['resource' => $name, 'policy' => $policy]));
    $bindings = $c->getIamPolicy(new GetIamPolicyRequest(['resource' => $name]))->getBindings();
    eq([count($bindings), $bindings[0]->getRole(), [...$bindings[0]->getMembers()]], [1, 'roles/storage.objectViewer', ['allUsers']]);
    eq([...$c->testIamPermissions(new TestIamPermissionsRequest(['resource' => $name, 'permissions' => ['storage.objects.get']]))->getPermissions()], ['storage.objects.get']);
    $cache = new RapidCacheConfig\RapidCachePolicy(['rapid_cache_id' => 'us-central1-a', 'ingest_on_write' => RapidCacheConfig\RapidCachePolicy\IngestOnWrite::INGEST_ON_WRITE_ENABLED]);
    $change = new Control\ManagedFolder(['name' => $name, 'rapid_cache_config' => new RapidCacheConfig(['policies' => ['us-central1-a' => $cache]])]);
    $c->updateManagedFolder(Control\UpdateManagedFolderRequest::build($change, new FieldMask(['paths' => ['rapid_cache_config']])));
    eq($get()->getRapidCacheConfig()?->serializeToJsonString(), $change->getRapidCacheConfig()->serializeToJsonString());

    put($b, 'a/x');
    raises(Code::FAILED_PRECONDITION, fn() => $c->deleteManagedFolder(Control\DeleteManagedFolderRequest::build($name)));
    $c->deleteManagedFolder(new Control\DeleteManagedFolderRequest(['name' => $name, 'allow_non_empty' => true]));
    raises(Code::NOT_FOUND, $get);
    eq(names($b->objects()), ['a/x']);
});

feature('folder.storage_layout', function () {
    $get = fn($bucket) => control()->getStorageLayout(Control\GetStorageLayoutRequest::build(StorageControlClient::storageLayoutName('_', $bucket)));
    bucket('layout', ['location' => 'EUROPE-WEST1', 'hierarchicalNamespace' => ['enabled' => true], 'iamConfiguration' => ['uniformBucketLevelAccess' => ['enabled' => true]]]);
    $l = $get('php-layout');
    eq([$l->getName(), $l->getLocation(), $l->getLocationType(), $l->getHierarchicalNamespace()?->getEnabled()], ['projects/_/buckets/php-layout/storageLayout', 'EUROPE-WEST1', 'region', true]);
    bucket('layout-flat');
    $l = control()->getStorageLayoutAsync(Control\GetStorageLayoutRequest::build(StorageControlClient::storageLayoutName('_', 'php-layout-flat')))->wait();
    eq([$l->getLocation(), $l->getLocationType(), $l->getHierarchicalNamespace()?->getEnabled() ?? false], ['US', 'multi-region', false]);
    raises(Code::NOT_FOUND, fn() => $get('php-nope'));
});

const NO_OBJECTS = 'no gRPC transport in google/cloud-storage, and google/cloud-storage-control has no object methods';
na('append.upload', NO_OBJECTS);
na('append.takeover', NO_OBJECTS);
na('read.multi_range', NO_OBJECTS);

// ---- client behaviour ----

na('client.emulator_env', 'STORAGE_EMULATOR_HOST is not read anywhere in google/cloud-storage or cloud-core; the endpoint must be passed as apiEndpoint');

feature('client.endpoint_option', function () {
    $c = new StorageClient(['apiEndpoint' => HOST, 'keyFilePath' => SA, 'requestTimeout' => 10, 'quotaProject' => 'q', 'scopes' => [StorageClient::READ_WRITE_SCOPE]]);
    $b = $c->createBucket('php-endpoint');
    eq([put($b, 'o')->downloadAsString(), put($b, 'r', DATA, ['resumable' => true])->info()['size']], ['data', (string) strlen(DATA)]);
    $c->registerStreamWrapper('gs2');
    eq([$c->registerStreamWrapper('gs2'), StreamWrapper::getClient('gs2'), file_get_contents('gs2://php-endpoint/o')], [false, $c, 'data']);
    $c->unregisterStreamWrapper('gs2');
    eq(in_array('gs2', stream_get_wrappers()), false);
});

feature('client.error_details', function () {
    $e = raises(404, fn() => $GLOBALS['client']->bucket('php-nope')->reload());
    $error = json_decode($e->getMessage(), true)['error'];
    eq([$error['code'], $error['errors'][0]['reason'], str_contains($error['message'], 'does not exist')], [404, 'notFound', true]);
    eq([$e->hasServiceException(), $e->getServiceException()->getResponse()->getStatusCode()], [true, 404]);
}, 'reason and message only inside the JSON text of getMessage(); getReason() needs error.details, which this API does not send');

feature('client.retry', function () {
    $b = bucket('retry');
    put($b, 'retry-me');
    $seen = [];
    $fast = ['restCalcDelayFunction' => fn($attempt) => 1000 * $attempt];
    $c = client($fast + ['restRetryListener' => function ($e, $attempt) use (&$seen) { $seen[] = [$e->getCode(), $attempt]; }]);
    fault(['method' => 'GET', 'path' => 'php-retry/o/retry-me', 'status' => 503, 'times' => 2]);
    eq([$c->bucket('php-retry')->object('retry-me')->info()['size'], $seen], ['4', [[503, 1], [503, 2]]]);
    fault(['method' => 'POST', 'path' => 'php-retry/o?', 'status' => 503, 'times' => 2]);
    eq(put($b, 'o', 'x', ['ifGenerationMatch' => 0])->downloadAsString(), 'x'); // with the default delays
    // Not idempotent, so only the strategy "always" retries; "never" and retries=0 give up at once.
    $call = fn($strategy) => MAJOR < 2 ? ['retryStrategy' => $strategy] : [];
    $acl = fn($strategy) => client($fast + ['retryStrategy' => $strategy])->bucket('php-retry')->acl()->add('allUsers', Acl::ROLE_READER, $call($strategy));
    $fail = ['method' => 'POST', 'path' => 'php-retry/acl', 'status' => 503, 'times' => 1];
    fault($fail);
    raises(503, fn() => $acl(StorageClient::RETRY_IDEMPOTENT));
    fault($fail);
    eq($acl(StorageClient::RETRY_ALWAYS)['role'], 'READER');
    $fail = ['method' => 'GET', 'path' => 'php-retry/o/retry-me', 'status' => 503, 'times' => 1];
    fault($fail);
    $never = client($fast + ['retryStrategy' => StorageClient::RETRY_NEVER])->bucket('php-retry')->object('retry-me');
    if (MAJOR < 2) {
        eq($never->reload()['size'], '4');
        fault($fail);
    }
    raises(503, fn() => $never->reload($call(StorageClient::RETRY_NEVER)));
    fault($fail);
    raises(503, fn() => client(['retries' => 0])->bucket('php-retry')->object('retry-me')->info());
}, MAJOR < 2 ? 'the client option retryStrategy is ignored for all but uploads and downloads; it works as an option of a call' : null);

feature('client.retry_download', function () {
    $b = bucket('retry-down');
    put($b, 'broken', DATA);
    fault(['method' => 'GET', 'path' => 'php-retry-down/o/broken', 'truncate' => MB]);
    if (MAJOR < 2) {
        throws(Error::class, fn() => $b->object('broken')->downloadAsString());
        eq($b->object('broken')->downloadAsString(), DATA);
        throw new NotAvailable('1.x does not resume with Guzzle 8, although it allows it: its listener calls hasResponse(), which the exception no longer has');
    }
    eq($b->object('broken')->downloadAsString(), DATA);
});

feature('client.concurrency', function () {
    $b = bucket('parallel');
    $up = Promises::unwrap(array_map(fn($i) => $b->uploadAsync("$i", ['name' => "o$i"]), range(0, 19)));
    $down = Promises::unwrap(array_map(fn($o) => $o->downloadAsStreamAsync()->then(fn($s) => (string) $s->getContents()), $up));
    eq($down, array_map('strval', range(0, 19)));
});

emit('sdk', ['name' => 'google/cloud-storage', 'version' => StorageClient::VERSION]);
surface(StorageClient::class, Bucket::class, BucketIterator::class, StorageObject::class, Acl::class, Lifecycle::class, Notification::class, HmacKey::class,
    CreatedHmacKey::class, StreamWrapper::class, SigningHelper::class, ObjectIterator::class, ObjectPageIterator::class, Iam::class, PolicyBuilder::class,
    MultipartUploader::class, ResumableUploader::class, StreamableUploader::class, SignedUrlUploader::class, StorageControlClient::class);
run();
control()->close();
