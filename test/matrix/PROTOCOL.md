# Client matrix: how a suite works

`features.json` lists behaviours every official client library is tested for. Each language has a
directory here with a suite that reports **exactly one result per feature**. A missing or unknown
feature fails the run, so there are no silent gaps. `python/` is the reference suite.

## Results

Print one line per feature to stdout (diagnostics such as stack traces go to stderr):

    @matrix {"feature":"copy.generation","status":"pass"}

| status | meaning | `reason` |
|---|---|---|
| `pass` | the `expect` text was asserted through the SDK's public API | |
| `fail` | anything else that was attempted | error message with the HTTP status |
| `na` | the SDK has **no public API** for it | what was looked for, e.g. "no matchGlob option in ObjectListOptions" |
| `blocked` | the SDK has it, but it cannot work here | starts with a category, see below |

Categories of `blocked`: `grpc:` needs a gRPC method the emulator does not have. `client:` the SDK itself prevents use with
an emulator (e.g. hard-coded host). `infra:` needs real Google infrastructure.
A wrong emulator response is a `fail`, never `blocked` or `na`.

## HTTP and gRPC

Libraries that can use either have two suites from the same sources and image: `go` and `go-grpc`. The second one runs
with `MATRIX_TRANSPORT=grpc`: every feature goes through the library's gRPC client, and buckets are prefixed with
`<lang>-grpc-`. What a transport lacks is `na`, e.g. "not in the gRPC client (ErrUnimplemented)" or "gRPC only, see go-grpc".
The control client (folders, storage layout) is gRPC only and tested in `<lang>-grpc`, or in the only suite of a language.
gRPC is served in plain text on the port of the HTTP API. Faults work for it as well, `path` is matched
against e.g. `/google.storage.v2.Storage/ReadObject?bucket=projects/_/buckets/go-grpc-retry`, the decoded
`x-goog-request-params` header that clients send. A `status` is mapped to a gRPC code (503: UNAVAILABLE, 429: RESOURCE_EXHAUSTED).

Never weaken an assertion to get a `pass`. When only a part of `expect` is possible, assert that part
and add a `note`: `{"feature":"…","status":"pass","note":"no createdBefore condition in this SDK"}`.
Raw HTTP is only for what a feature describes as plain HTTP, and for injecting faults.

An optional `"ms": 12.5` is the duration of the feature; it ends up in the JUnit report.

Also print the SDK version and its public methods, obtained by reflection or from its declarations:

    @sdk {"name":"google-cloud-storage","version":"3.18.2"}
    @surface Blob.download_as_bytes

The report searches the suite's sources for the part after the last dot and lists methods that are
never mentioned. `surface-ignore.txt` in the suite's directory excludes names: one regular expression
per line, then ` # reason`.

## Environment

The suite runs in a container built from `<lang>/Dockerfile`:

- `ARG SDK_VERSION` selects the library version; its default is the latest release. Dependencies are
  installed and code is compiled at build time, in cacheable layers; at run time there is no internet.
- `STORAGE_EMULATOR_HOST=http://gcs:4443`. The emulator is shared by all suites running in parallel:
  prefix bucket names with `<lang>-`, use the project `<lang>-project`, and never call `/_emulator/reset`.
- `/fixtures/service-account.json`: a throw-away service account for URL signing. Its `token_uri`
  points to the emulator, so it also works as credentials where the library honours it (not in Node.js and Ruby).
- `POST /_emulator/faults` with `{"method":"GET","path":"/substring","status":503,"times":2}` makes the
  next matching requests fail. `"truncate":1000` instead of `status` cuts the response body after that
  many bytes and closes the connection. Put the bucket name in `path`, all suites share the emulator.
- `<bucket>.gcs:4443` and `<bucket>.storage.googleapis.com` address a bucket by host name, but do not
  resolve in the container. Connect to `gcs:4443` and send the generated host in the `Host` header.
- `compose.yaml` has a service for the suite; a new language needs an entry there.
- The run should take less than a minute. Exit code 0 unless the suite itself crashed; the report
  decides about failures. One failing feature must not prevent the others from running.

Run one suite with `test/matrix/run.sh python`, a certain version with `test/matrix/run.sh python@2.19.0`.

`older.txt` lists the older major versions that belong to the matrix. They run from the same sources:

- What the old library lacks is `na`. If only a part of `expect` is missing, assert the rest and add a note.
- If it behaves differently, assert what it really does behind a small version switch and add a note.

## Reports

The suites do not write reports themselves. `report/` derives all of them from the lines above, so
every language is reported identically:

- `<suite>.xml`: JUnit XML for CI renderers. A feature is a test case named after the suite and its title, its area
  is the class. `na` and `blocked` are skipped tests with the reason, a missing result is an error.
- `RESULTS.md`, `LIMITATIONS.md`, `SURFACE.md`: the committed matrix, rewritten by a complete run.
- `$MATRIX_SUMMARY`: a Markdown summary, meant for `$GITHUB_STEP_SUMMARY`.
