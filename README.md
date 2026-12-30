# Google Cloud Storage emulator

A local stand-in for Google Cloud Storage, for development and tests. It speaks the
JSON API (v1) and the XML API, so the official client libraries work against it unmodified.
One static Go binary without dependencies, shipped as a ~12 MB Docker image.

Not affiliated with Google. Do not expose it to untrusted networks: it accepts every request.

## Run

```sh
make image                                             # builds gcs-emulator:dev
docker run --rm -p 4443:4443 gcs-emulator:dev          # in memory
docker run --rm -p 4443:4443 -v gcs:/data -e GCS_EMULATOR_DATA=/data gcs-emulator:dev   # persistent
```

```yaml
# compose.yaml
services:
  gcs:
    image: gcs-emulator:dev
    ports: ["4443:4443"]
    environment:
      GCS_EMULATOR_BUCKETS: uploads,exports
  app:
    build: .
    environment:
      STORAGE_EMULATOR_HOST: http://gcs:4443
    depends_on:
      gcs: { condition: service_healthy }
```

| Variable | Default | Meaning |
|---|---|---|
| `GCS_EMULATOR_LISTEN` | `:4443` | Listen address |
| `GCS_EMULATOR_DATA` | *(empty)* | Directory for persistent data; empty keeps everything in memory |
| `GCS_EMULATOR_BUCKETS` | *(empty)* | Comma-separated buckets to create at startup |
| `GCS_EMULATOR_SEED` | *(empty)* | Directory whose `<bucket>/<object>` files are loaded at startup |
| `GCS_EMULATOR_SOFT_DELETE` | `168h` | Default soft delete retention of new buckets; `0` disables it and saves memory |
| `GCS_EMULATOR_EXTERNAL_URL` | *(request host)* | Base URL in `mediaLink`, `selfLink` and upload URLs |
| `GCS_EMULATOR_DOMAIN` | `localhost` | Enables `<bucket>.<domain>` addressing |
| `GCS_EMULATOR_VERBOSE` | `false` | Log every request |

Each has an equivalent flag (`-help`). `GET /_emulator/health` reports readiness and
`POST /_emulator/reset` deletes **all** data, which is handy between tests.

## Client setup

**Go, Python**: set `STORAGE_EMULATOR_HOST=http://localhost:4443`. Nothing else is needed.

**C++**: set `CLOUD_STORAGE_EMULATOR_ENDPOINT=http://localhost:4443`; this library has its own variable.

**Dart**: `STORAGE_EMULATOR_HOST` works, too.

**Rust**: only uploads, downloads and signing work, the rest of the library needs gRPC. The emulator must
run with `GCS_EMULATOR_EXTERNAL_URL` set to the same endpoint, because the library omits the port in `Host`.

```rust
Storage::builder().with_endpoint("http://localhost:4443").with_credentials(anonymous::Builder::new().build()).build().await?
```

**C#**: the variable is only read on request.

```csharp
new StorageClientBuilder { BaseUri = "http://localhost:4443", UnauthenticatedAccess = true }.Build();
new StorageClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build(); // STORAGE_EMULATOR_HOST
```

**Java**

```java
StorageOptions.http().setHost("http://localhost:4443").setProjectId("test-project")
    .setCredentials(NoCredentials.getInstance()).build().getService();
```

For signed URLs add `SignUrlOption.withHostName("http://localhost:4443")`.

**Node.js**: version 9 insists on credentials even with an emulator, so pass a no-op client.

```js
import {Storage} from '@google-cloud/storage';
import {PassThroughClient} from 'google-auth-library';
new Storage({apiEndpoint: 'http://localhost:4443', projectId: 'test-project', authClient: new PassThroughClient()});
```

**PHP**: include the scheme, the default is https.

```php
new StorageClient(['projectId' => 'test-project', 'apiEndpoint' => 'http://localhost:4443',
    'credentialsFetcher' => new Google\Cloud\Core\AnonymousCredentials()]);
```

**Ruby**: the slash at the end of the endpoint is required.

```ruby
token = Google::Auth::BearerTokenCredentials.make_creds token: "any"
Google::Cloud::Storage.new project_id: "test-project", endpoint: "http://localhost:4443/",
  credentials: Google::Cloud::Storage::Credentials.new(token)
```

**Signed URLs** are generated offline. Most libraries hard-code `https://storage.googleapis.com` in them:
replace scheme and host, or use the library's option for a custom host. The signature is not checked.

## Compatibility

Google publishes ten client libraries. Each has a test suite covering the same 139 features:
C++, C#, Dart, Go, Java, Node.js, PHP, Python, Ruby and Rust.

- [Results](test/matrix/RESULTS.md): every feature, every library, with the tested versions
- [Limitations](test/matrix/LIMITATIONS.md): what cannot be tested or done with an emulator, and why

Supported: buckets, objects, all upload types (simple, multipart, resumable, XML multipart, POST
forms), ranges, gzip transcoding, checksums, preconditions, versioning, soft delete, retention and holds,
compose, copy, rewrite, move, ACLs, IAM policies, folders and managed folders, HMAC keys, batch
requests, CORS, signed URLs, partial responses.

### Differences from the real service

- **No access control.** Credentials, ACLs, IAM policies and URL signatures are accepted but not
  enforced. Expired signed URLs are rejected.
- **No gRPC API.** Clients must use their HTTP transport, which is the default except in Rust: that
  library does everything but uploads, downloads and signing over gRPC, so little of it works here.
  In all libraries, the separate "storage control" client (folders) is gRPC only.
- Stored but without effect: lifecycle rules, Pub/Sub notifications, Autoclass, logging, website
  configuration, IP filters.
- Customer-supplied keys are checked on access, but content is not encrypted.
- Long-running operations finish immediately.
- `501 Not Implemented`: Anywhere Cache, Rapid Cache, bucket relocation, and XML API sub-resources
  such as `?acl` and `?lifecycle` (use the JSON API).
- The Node.js `TransferManager.uploadFileInChunks` hard-codes `https://<bucket>.<host>` without a
  port, so it cannot reach an emulator on plain HTTP.

## Development

Only Docker and make are required.

```sh
make check      # gofmt, vet, tests with the race detector
make matrix     # official clients; one of them: test/matrix/run.sh python, an old version: python@3.1.0
make discovery  # refresh the API description, then `make check` lists new methods
```

- `internal/discovery`: Google's discovery document. It drives routing, parameter validation,
  request normalization and field masks.
- `internal/store`: storage semantics, independent of HTTP.
- `internal/server`: the JSON and XML dialects.
- `test/matrix`: the client suites, see [PROTOCOL.md](test/matrix/PROTOCOL.md). `compose.yaml` has the
  emulator and one container per language. Every run also writes JUnit XML; `.github/workflows/matrix.yml`
  runs one job per language and shows the merged matrix on the page of the run.

`TestAPICoverage` fails when the discovery document has a method that is neither implemented nor
listed as unsupported.
