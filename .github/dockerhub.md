# Google Cloud Storage emulator

A local stand-in for Google Cloud Storage, for development and tests. It speaks the JSON API (v1), the XML
API and the gRPC API (v2), so Google's official client libraries work against it unmodified.

**Source, documentation and issues: [github.com/lunogentech/google-cloud-storage-emulator](https://github.com/lunogentech/google-cloud-storage-emulator)**

Not affiliated with Google. It accepts every request without checking credentials, so do not expose it to
untrusted networks.

## Quick start

```sh
docker run --rm -p 4443:4443 sykorax/google-cloud-storage-emulator
```

With Docker Compose:

```yaml
services:
  gcs:
    image: sykorax/google-cloud-storage-emulator:0.1
    ports: ["4443:4443"]
    environment:
      GCS_EMULATOR_BUCKETS: uploads,exports   # created at startup
  app:
    build: .
    environment:
      STORAGE_EMULATOR_HOST: http://gcs:4443
    depends_on:
      gcs: { condition: service_healthy }
```

Go and Python find the emulator through `STORAGE_EMULATOR_HOST`. The other languages need one or two lines of
setup, see [Client setup](https://github.com/lunogentech/google-cloud-storage-emulator#client-setup).

Data is kept in memory. To make it persistent, mount a volume:

```sh
docker run --rm -p 4443:4443 -v gcs:/data -e GCS_EMULATOR_DATA=/data sykorax/google-cloud-storage-emulator
```

## Settings

| Variable | Default | Meaning |
|---|---|---|
| `GCS_EMULATOR_BUCKETS` | *(empty)* | Comma-separated buckets to create at startup |
| `GCS_EMULATOR_DATA` | *(empty)* | Directory for persistent data; empty keeps everything in memory |
| `GCS_EMULATOR_SEED` | *(empty)* | Directory whose `<bucket>/<object>` files are loaded at startup |
| `GCS_EMULATOR_EXTERNAL_URL` | *(request host)* | Base URL in the links the emulator returns |
| `GCS_EMULATOR_VERBOSE` | `false` | Log every request |

[All settings](https://github.com/lunogentech/google-cloud-storage-emulator#run).
`POST /_emulator/reset` deletes all data, which is handy between tests.

## Compatibility

Every change is tested with Google's libraries for C++, C#, Dart, Go, Java, Node.js, PHP, Python, Ruby and
Rust, in their current version and in the older major versions Google still supports:
[results](https://github.com/lunogentech/google-cloud-storage-emulator/blob/main/test/matrix/RESULTS.md),
[limitations](https://github.com/lunogentech/google-cloud-storage-emulator/blob/main/test/matrix/LIMITATIONS.md).

## Tags

- `0.1.0`: one release
- `0.1`: the latest release of that series, recommended
- `latest`: the latest release

For `linux/amd64` and `linux/arm64`.

## License

Apache License 2.0. The licenses of the included libraries are in `/licenses` in the image.
