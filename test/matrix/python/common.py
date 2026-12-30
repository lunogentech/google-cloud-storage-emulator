"""What the HTTP and the gRPC suite share. Buckets are always created over HTTP."""
import json
import os
import urllib.error
import urllib.request

from google.cloud import storage

from harness import eq

HOST = os.environ["STORAGE_EMULATOR_HOST"]
OVER_GRPC = os.environ.get("MATRIX_TRANSPORT") == "grpc"
PREFIX = "python-grpc-" if OVER_GRPC else "python-"
PROJECT = "python-project"
client = storage.Client(project=PROJECT)
MB = 1 << 20
DATA = bytes(range(256)) * (3 * MB // 256) + b"tail"
KMS = "projects/p/locations/us/keyRings/r/cryptoKeys/k"


def bucket(name, *, create=None, hns=False, **attrs):
    b = client.bucket(PREFIX + name)
    if hns:
        b.hierarchical_namespace_enabled = b.iam_configuration.uniform_bucket_level_access_enabled = True
    for k, v in attrs.items():
        setattr(b, k, v)
    return client.create_bucket(b, **(create or {}))


def put(b, name, data=b"data", **kw):
    blob = b.blob(name)
    blob.upload_from_string(data, **kw)
    return blob


def http(method, url, data=None, headers=None):
    """Plain HTTP; returns status, headers, body."""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, data, headers or {}, method=method)) as r:
            return r.status, r.headers, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read()


def fault(**kw):
    eq(http("POST", HOST + "/_emulator/faults", json.dumps(kw).encode())[0], 204)


def names(it):
    return [x.name for x in it]
