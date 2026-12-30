"""google-cloud-storage (Python) against the emulator."""
import base64
import concurrent.futures
import datetime as dt
import gzip
import hashlib
import io
import json
import os
import re
import tempfile
import time
import urllib.error
import urllib.request

import google_crc32c
from google.api_core import exceptions as ex
from google.cloud import storage
from google.cloud.storage import hmac_key, notification, transfer_manager
from google.cloud.storage.acl import ACL, _ACLEntity
from google.cloud.storage.batch import Batch
from google.cloud.storage.blob import ObjectContexts, ObjectCustomContextPayload
from google.cloud.storage.bucket import (EncryptionEnforcementConfig, LifecycleRuleConditions)
from google.cloud.storage.exceptions import DataCorruption
from google.cloud.storage.fileio import BlobReader, BlobWriter
from google.cloud.storage.ip_filter import IPFilter, PublicNetworkSource, VpcNetworkSource
from google.oauth2 import service_account

from harness import blocked, emit, eq, feature, raises, run, surface

HOST = os.environ["STORAGE_EMULATOR_HOST"]
PROJECT = "python-project"
SA = "/fixtures/service-account.json"
client = storage.Client(project=PROJECT)
creds = service_account.Credentials.from_service_account_file(SA)
MB = 1 << 20
UTC = dt.timezone.utc
DATA = bytes(range(256)) * (3 * MB // 256) + b"tail"
KMS = "projects/p/locations/us/keyRings/r/cryptoKeys/k"


def bucket(name, *, create=None, **attrs):
    b = client.bucket("python-" + name)
    for k, v in attrs.items():
        setattr(b, k, v)
    return client.create_bucket(b, **(create or {}))


def put(b, name, data=b"data", **kw):
    blob = b.blob(name)
    blob.upload_from_string(data, **kw)
    return blob


def fresh(b):
    return client.get_bucket(b.name)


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


# ---- buckets ----

@feature("bucket.create")
def _():
    b = bucket("create")
    eq((b.name, b.location, b.storage_class, b.metageneration), ("python-create", "US", "STANDARD", 1))


@feature("bucket.create_options")
def _():
    bucket("options", create={"location": "EU"}, storage_class="NEARLINE", labels={"a": "b"})
    b = client.get_bucket("python-options")
    eq((b.location, b.location_type, b.storage_class, b.labels), ("EU", "multi-region", "NEARLINE", {"a": "b"}))


@feature("bucket.create_duplicate")
def _():
    bucket("dup")
    raises(ex.Conflict, bucket, "dup")


@feature("bucket.create_predefined_acl")
def _():
    b = bucket("predef", create={"predefined_acl": "publicRead", "predefined_default_object_acl": "authenticatedRead"})
    b.acl.reload()
    b.default_object_acl.reload()
    assert b.acl.has_entity("allUsers")
    assert b.default_object_acl.has_entity("allAuthenticatedUsers")


@feature("bucket.get")
def _():
    b = fresh(bucket("get"))
    assert b.id and b.etag and b.project_number and b.self_link and b.generation and b.updated
    assert abs((dt.datetime.now(UTC) - b.time_created).total_seconds()) < 60
    b.reload()
    eq(storage.Bucket.from_uri("gs://python-get", client).exists(), True)
    eq(storage.Bucket.from_string("gs://python-get", client).path, "/b/python-get")


@feature("bucket.missing")
def _():
    raises(ex.NotFound, client.get_bucket, "python-missing")
    eq(client.lookup_bucket("python-missing"), None)
    eq(client.bucket("python-missing").exists(), False)


@feature("bucket.list")
def _():
    for n in "ab":
        bucket("list-" + n)
    eq(names(client.list_buckets(prefix="python-list-")), ["python-list-a", "python-list-b"])
    assert "python-list-a" in names(client.list_buckets(project=PROJECT))
    eq(names(client.list_buckets(project="other-project")), [])


@feature("bucket.list_paged")
def _():
    for n in "abc":
        bucket("page-" + n)
    pages = [names(p) for p in client.list_buckets(prefix="python-page-", page_size=1).pages]
    eq(pages, [["python-page-a"], ["python-page-b"], ["python-page-c"]])


@feature("bucket.update_labels")
def _():
    b = bucket("labels", labels={"keep": "1", "drop": "1"})
    labels = b.labels
    labels["new"] = "2"
    del labels["drop"]
    b.labels = labels
    b.patch()
    eq(fresh(b).labels, {"keep": "1", "new": "2"})
    b.update()
    eq(fresh(b).labels, {"keep": "1", "new": "2"})


@feature("bucket.precondition")
def _():
    b = bucket("precond")
    b.labels = {"a": "b"}
    raises(ex.PreconditionFailed, b.patch, if_metageneration_match=99)
    b.patch(if_metageneration_match=1)
    eq(b.metageneration, 2)


@feature("bucket.delete")
def _():
    b = bucket("delete")
    put(b, "o")
    raises(ex.Conflict, b.delete)
    b.delete(force=True)
    eq(b.exists(), False)


@feature("bucket.soft_deleted")
def _():
    b = bucket("softdel")
    gen = b.generation
    b.delete()
    eq(names(client.list_buckets(prefix="python-softdel", soft_deleted=True)), ["python-softdel"])
    got = client.get_bucket(b.name, generation=gen, soft_deleted=True)
    assert got.soft_delete_time and got.hard_delete_time > got.soft_delete_time
    client.restore_bucket(b.name, generation=gen)
    eq(b.exists(), True)


@feature("bucket.user_project")
def _():
    b = bucket("userproject", create={"requester_pays": True})
    eq(fresh(b).requester_pays, True)
    ub = client.bucket(b.name, user_project="payer-project")
    put(ub, "o")
    eq((ub.user_project, ub.get_blob("o").user_project), ("payer-project", "payer-project"))
    b.requester_pays = False
    b.patch()
    eq(fresh(b).requester_pays, False)


# ---- configuration ----

@feature("config.versioning")
def _():
    b = bucket("versioning", versioning_enabled=True)
    eq(fresh(b).versioning_enabled, True)
    b.versioning_enabled = False
    b.patch()
    eq(fresh(b).versioning_enabled, False)


@feature("config.lifecycle")
def _():
    b = bucket("lifecycle")
    day = dt.date(2024, 1, 2)
    b.add_lifecycle_delete_rule(age=3, created_before=day, is_live=False, number_of_newer_versions=2, matches_prefix=["p/"],
                                matches_suffix=[".s"], matches_storage_class=["NEARLINE"], days_since_custom_time=4,
                                custom_time_before=day, days_since_noncurrent_time=5, noncurrent_time_before=day)
    b.add_lifecycle_set_storage_class_rule("COLDLINE", age=1)
    b.add_lifecycle_abort_incomplete_multipart_upload_rule(age=1)
    b.patch()
    rules = list(fresh(b).lifecycle_rules)
    eq([r["action"]["type"] for r in rules], ["Delete", "SetStorageClass", "AbortIncompleteMultipartUpload"])
    c = LifecycleRuleConditions.from_api_repr(rules[0]["condition"])
    eq((c.age, c.created_before, c.is_live, c.number_of_newer_versions, c.matches_prefix, c.matches_suffix, c.matches_storage_class,
        c.days_since_custom_time, c.custom_time_before, c.days_since_noncurrent_time, c.noncurrent_time_before),
       (3, day, False, 2, ["p/"], [".s"], ["NEARLINE"], 4, day, 5, day))
    b.clear_lifecycle_rules()
    b.patch()
    eq(list(fresh(b).lifecycle_rules), [])


@feature("config.cors")
def _():
    rule = {"origin": ["https://a.test"], "method": ["GET", "PUT"], "responseHeader": ["X-A"], "maxAgeSeconds": 60}
    b = bucket("cors", cors=[rule])
    eq(fresh(b).cors, [rule])
    b.cors = []
    b.patch()
    eq(fresh(b).cors, [])


@feature("config.website")
def _():
    b = bucket("website")
    b.configure_website("index.html", "404.html")
    b.patch()
    eq(fresh(b)._properties["website"], {"mainPageSuffix": "index.html", "notFoundPage": "404.html"})
    b.disable_website()
    b.patch()


@feature("config.logging")
def _():
    b = bucket("logging")
    b.enable_logging("python-logs", "pre")
    b.patch()
    eq(fresh(b).get_logging(), {"logBucket": "python-logs", "logObjectPrefix": "pre"})
    b.disable_logging()
    b.patch()
    assert not fresh(b).get_logging()


@feature("config.default_storage_class")
def _():
    b = bucket("defclass")
    b.storage_class = "COLDLINE"
    b.patch()
    eq(put(b, "o").storage_class, "COLDLINE")


@feature("config.default_event_hold")
def _():
    b = bucket("defhold", default_event_based_hold=True)
    eq(fresh(b).default_event_based_hold, True)
    eq(put(b, "o").event_based_hold, True)


@feature("config.default_kms")
def _():
    b = bucket("defkms", default_kms_key_name=KMS)
    eq(fresh(b).default_kms_key_name, KMS)
    assert put(b, "o").kms_key_name.startswith(KMS)


@feature("config.encryption_enforcement")
def _():
    b = bucket("enforce")
    e = b.encryption
    e.google_managed_encryption_enforcement_config = EncryptionEnforcementConfig("NotRestricted")
    e.customer_managed_encryption_enforcement_config = EncryptionEnforcementConfig("NotRestricted")
    e.customer_supplied_encryption_enforcement_config = EncryptionEnforcementConfig("FullyRestricted")
    b.patch()
    e = fresh(b).encryption
    eq(e.customer_supplied_encryption_enforcement_config.restriction_mode, "FullyRestricted")
    eq(e.google_managed_encryption_enforcement_config.restriction_mode, "NotRestricted")
    eq(e.customer_managed_encryption_enforcement_config.restriction_mode, "NotRestricted")
    assert e.customer_supplied_encryption_enforcement_config.effective_time


@feature("config.retention_policy")
def _():
    b = bucket("retpol", retention_period=3600)
    got = fresh(b)
    eq((got.retention_period, bool(got.retention_policy_locked)), (3600, False))
    assert got.retention_policy_effective_time
    o = put(b, "o")
    o.reload()
    assert o.retention_expiration_time > dt.datetime.now(UTC)
    raises(ex.Forbidden, o.delete)
    b.retention_period = None
    b.patch()
    o.delete()


@feature("config.retention_lock")
def _():
    b = bucket("retlock", retention_period=10)
    b.lock_retention_policy()
    eq(fresh(b).retention_policy_locked, True)
    b.retention_period = 5
    raises(ex.Forbidden, b.patch)


@feature("config.object_retention")
def _():
    eq(bucket("objret", create={"enable_object_retention": True}).object_retention_mode, "Enabled")


@feature("config.uniform_access")
def _():
    b = bucket("ubla")
    b.iam_configuration.uniform_bucket_level_access_enabled = True
    b.patch()
    c = fresh(b).iam_configuration
    eq((c.uniform_bucket_level_access_enabled, c.bucket_policy_only_enabled), (True, True))
    assert c.uniform_bucket_level_access_locked_time and c.bucket_policy_only_locked_time
    raises(ex.BadRequest, b.acl.reload)


@feature("config.public_access_prevention")
def _():
    b = bucket("pap")
    for mode in ("enforced", "inherited"):
        b.iam_configuration.public_access_prevention = mode
        b.patch()
        eq(fresh(b).iam_configuration.public_access_prevention, mode)


@feature("config.autoclass")
def _():
    b = bucket("autoclass", autoclass_enabled=True)
    b.autoclass_terminal_storage_class = "ARCHIVE"
    b.patch()
    b = fresh(b)
    eq((b.autoclass_enabled, b.autoclass_terminal_storage_class), (True, "ARCHIVE"))
    assert b.autoclass_toggle_time and b.autoclass_terminal_storage_class_update_time


@feature("config.rpo")
def _():
    b = bucket("rpo", create={"location": "NAM4"})
    eq((b.rpo, b.location_type), ("DEFAULT", "dual-region"))
    b.rpo = "ASYNC_TURBO"
    b.patch()
    eq(fresh(b).rpo, "ASYNC_TURBO")


@feature("config.custom_placement")
def _():
    b = fresh(bucket("placement", create={"location": "US", "data_locations": ["US-EAST1", "US-WEST1"]}))
    eq((b.data_locations, b.location_type), (["US-EAST1", "US-WEST1"], "dual-region"))


@feature("config.soft_delete_policy")
def _():
    b = bucket("softpol")
    eq(b.soft_delete_policy.retention_duration_seconds, 7 * 86400)
    b.soft_delete_policy.retention_duration_seconds = 10 * 86400
    b.patch()
    p = fresh(b).soft_delete_policy
    eq(p.retention_duration_seconds, 10 * 86400)
    assert p.effective_time
    b.soft_delete_policy.retention_duration_seconds = 0
    b.patch()
    put(b, "o").delete()
    eq(list(b.list_blobs(soft_deleted=True)), [])


def hns(name):
    b = client.bucket("python-" + name)
    b.hierarchical_namespace_enabled = True
    b.iam_configuration.uniform_bucket_level_access_enabled = True
    return client.create_bucket(b)


@feature("config.hierarchical_namespace")
def _():
    eq(fresh(hns("hns")).hierarchical_namespace_enabled, True)


@feature("config.ip_filter")
def _():
    f = IPFilter()
    f.mode = "Disabled"
    f.public_network_source = PublicNetworkSource(allowed_ip_cidr_ranges=["203.0.113.5/32"])
    f.vpc_network_sources = [VpcNetworkSource(network="projects/p/global/networks/n", allowed_ip_cidr_ranges=["10.0.0.0/8"])]
    b = bucket("ipfilter", ip_filter=f)
    got = fresh(b).ip_filter
    eq((got.mode, got.public_network_source.allowed_ip_cidr_ranges, got.vpc_network_sources[0].allowed_ip_cidr_ranges),
       ("Disabled", ["203.0.113.5/32"], ["10.0.0.0/8"]))


# ---- uploads ----

@feature("upload.bytes")
def _():
    b = bucket("up")
    o = put(b, "o", b"hello")
    eq((o.size, o.md5_hash, o.crc32c, o.download_as_bytes()),
       (5, base64.b64encode(hashlib.md5(b"hello").digest()).decode(), base64.b64encode(google_crc32c.Checksum(b"hello").digest()).decode(), b"hello"))


@feature("upload.empty")
def _():
    o = put(bucket("up-empty"), "o", b"")
    eq((o.size, o.download_as_bytes()), (0, b""))


@feature("upload.text_unicode")
def _():
    b = bucket("up-unicode")
    n = "dir/ű név+100%?#&=日本.txt"
    put(b, n, "szöveg")
    eq((names(b.list_blobs()), b.get_blob(n).name, b.blob(n).download_as_text()), ([n], n, "szöveg"))
    eq(storage.Blob.from_uri(f"gs://{b.name}/simple", client).name, "simple")
    eq(storage.Blob.from_string(f"gs://{b.name}/simple", client).path, f"/b/{b.name}/o/simple")


@feature("upload.file")
def _():
    b = bucket("up-file")
    with tempfile.NamedTemporaryFile(suffix=".txt") as f:
        f.write(DATA)
        f.flush()
        o = b.blob("o")
        o.upload_from_filename(f.name)
    eq((o.content_type, o.download_as_bytes()), ("text/plain", DATA))


@feature("upload.stream")
def _():
    b = bucket("up-stream")
    o = b.blob("o")
    with o.open("wb", content_type="a/b") as w:
        assert isinstance(w, BlobWriter)
        for i in range(0, len(DATA), 100_000):
            w.write(DATA[i:i + 100_000])
    eq(o.download_as_bytes(), DATA)
    with b.blob("text").open("w") as w:
        w.write("sor\n")
    eq(b.blob("text").download_as_text(), "sor\n")


@feature("upload.resumable_chunked")
def _():
    b = bucket("up-chunked")
    o = b.blob("o", chunk_size=256 * 1024)
    o.upload_from_file(io.BytesIO(DATA), size=len(DATA))
    eq(b.blob("o").download_as_bytes(), DATA)
    o = b.blob("unknown", chunk_size=256 * 1024)
    o.upload_from_file(io.BytesIO(DATA))
    eq(b.blob("unknown").download_as_bytes(), DATA)


@feature("upload.resume", note="only through the low-level google.cloud.storage._media module")
def _():
    from google.auth.transport.requests import AuthorizedSession
    from google.cloud.storage._media.requests import ResumableUpload
    b = bucket("up-resume")
    url = b.blob("o").create_resumable_upload_session(size=len(DATA))
    http("PUT", url, DATA[:512 * 1024], {"Content-Range": f"bytes 0-{512 * 1024 - 1}/{len(DATA)}"})
    up = ResumableUpload(url, 256 * 1024, checksum=None)
    up._resumable_url, up._stream, up._total_bytes, up._invalid, up._content_type = url, io.BytesIO(DATA), len(DATA), True, "a/b"
    session = AuthorizedSession(client._credentials)
    up.recover(session)
    eq(up.bytes_uploaded, 512 * 1024)
    while not up.finished:
        up.transmit_next_chunk(session)
    eq(b.blob("o").download_as_bytes(), DATA)


@feature("upload.session_uri")
def _():
    b = bucket("up-session")
    url = b.blob("o").create_resumable_upload_session(content_type="a/b", size=3, origin="https://a.test")
    eq(http("PUT", url, b"abc")[0], 200)
    eq((b.get_blob("o").content_type, b.blob("o").download_as_bytes()), ("a/b", b"abc"))


@feature("upload.metadata")
def _():
    b = bucket("up-meta")
    o = b.blob("o")
    when = dt.datetime(2024, 5, 6, 7, 8, 9, tzinfo=UTC)
    want = {"cache_control": "no-cache", "content_disposition": "inline", "content_encoding": "identity", "content_language": "hu", "metadata": {"k": "v"}, "custom_time": when}
    for k, v in want.items():
        setattr(o, k, v)
    o.upload_from_string("x", content_type="a/b")
    got = b.get_blob("o")
    eq({k: getattr(got, k) for k in want}, want)
    eq(got.content_type, "a/b")


@feature("upload.storage_class")
def _():
    b = bucket("up-class")
    o = b.blob("o")
    o.storage_class = "COLDLINE"
    o.upload_from_string("x")
    eq(b.get_blob("o").storage_class, "COLDLINE")


@feature("upload.predefined_acl")
def _():
    o = put(bucket("up-acl"), "o", predefined_acl="publicRead")
    o.acl.reload()
    eq(o.acl.has_entity("allUsers"), True)


@feature("upload.kms")
def _():
    o = bucket("up-kms").blob("o", kms_key_name=KMS)
    o.upload_from_string("x")
    assert o.kms_key_name.startswith(KMS)


@feature("upload.checksum_ok")
def _():
    b = bucket("up-sum")
    for c in ("md5", "crc32c", "auto", None):
        o = put(b, f"o-{c}", DATA, checksum=c)
        o = b.blob(f"r-{c}", chunk_size=MB)
        o.upload_from_file(io.BytesIO(DATA), checksum=c)
        eq(o.size, len(DATA))


@feature("upload.checksum_mismatch")
def _():
    b = bucket("up-badsum")
    o = b.blob("o")
    o.md5_hash = base64.b64encode(b"0" * 16).decode()
    raises(ex.BadRequest, o.upload_from_string, "x", checksum=None)
    raises((ex.BadRequest, DataCorruption), b.blob("o").upload_from_file, io.BytesIO(b"x"), crc32c_checksum_value="AAAAAA==")
    eq(b.blob("o").exists(), False)


@feature("upload.precondition_create")
def _():
    b = bucket("up-create")
    put(b, "o", if_generation_match=0)
    raises(ex.PreconditionFailed, put, b, "o", if_generation_match=0)


@feature("upload.precondition_overwrite")
def _():
    b = bucket("up-cas")
    old = put(b, "o").generation
    new = put(b, "o", if_generation_match=old).generation
    raises(ex.PreconditionFailed, put, b, "o", if_generation_match=old)
    raises(ex.NotModified, put, b, "o", if_generation_not_match=new)
    raises(ex.PreconditionFailed, put, b, "o", if_metageneration_match=9)


@feature("upload.gzip", note="no compression option; compressed by the test")
def _():
    b = bucket("up-gzip")
    o = b.blob("o")
    o.content_encoding = "gzip"
    o.upload_from_string(gzip.compress(DATA), content_type="text/plain")
    got = b.get_blob("o")
    eq(got.content_encoding, "gzip")
    assert got.size < len(DATA)


@feature("upload.overwrite")
def _():
    b = bucket("up-over")
    first = put(b, "o", b"1").generation
    second = put(b, "o", b"2").generation
    assert second > first
    eq(b.blob("o").download_as_bytes(), b"2")


# ---- downloads ----

@feature("download.bytes")
def _():
    o = put(bucket("down"), "o", DATA)
    eq(o.download_as_bytes(), DATA)
    eq(put(client.bucket("python-down"), "t", "é").download_as_text(), "é")
    eq(o.download_as_string(), DATA)


@feature("download.file")
def _():
    o = put(bucket("down-file"), "o", DATA)
    with tempfile.NamedTemporaryFile() as f:
        o.download_to_filename(f.name)
        eq(f.read(), DATA)
        f.seek(0)
        f.truncate()
        client.download_blob_to_file(o, f)
        f.seek(0)
        eq(f.read(), DATA)


@feature("download.stream")
def _():
    o = put(bucket("down-stream"), "o", DATA)
    with o.open("rb", chunk_size=256 * 1024) as r:
        assert isinstance(r, BlobReader)
        parts = iter(lambda: r.read(100_000), b"")
        eq(b"".join(parts), DATA)


@feature("download.range")
def _():
    o = put(bucket("down-range"), "o", b"0123456789")
    eq((o.download_as_bytes(start=2, end=4), o.download_as_bytes(start=7), o.download_as_bytes(end=1)), (b"234", b"789", b"01"))


@feature("download.suffix")
def _():
    eq(put(bucket("down-suffix"), "o", b"0123456789").download_as_bytes(start=-3), b"789")


@feature("download.chunked")
def _():
    b = bucket("down-chunked")
    put(b, "o", DATA)
    eq(b.blob("o", chunk_size=256 * 1024).download_as_bytes(), DATA)
    with b.blob("o").open("rb") as r:
        r.seek(MB + 5)
        eq(r.read(10), DATA[MB + 5:MB + 15])


@feature("download.generation")
def _():
    b = bucket("down-gen", versioning_enabled=True)
    old = put(b, "o", b"old").generation
    put(b, "o", b"new")
    eq(b.blob("o", generation=old).download_as_bytes(), b"old")


@feature("download.gzip_transcoded")
def _():
    o = bucket("down-gz").blob("o")
    o.content_encoding = "gzip"
    o.upload_from_string(gzip.compress(DATA))
    eq(o.download_as_bytes(), DATA)


@feature("download.gzip_raw")
def _():
    o = bucket("down-gzraw").blob("o")
    o.content_encoding = "gzip"
    raw = gzip.compress(DATA)
    o.upload_from_string(raw)
    eq(o.download_as_bytes(raw_download=True), raw)


@feature("download.checksum")
def _():
    o = put(bucket("down-sum"), "o", DATA)
    for c in ("md5", "crc32c", "auto"):
        eq(o.download_as_bytes(checksum=c), DATA)


@feature("download.precondition")
def _():
    o = put(bucket("down-cond"), "o")
    eq(o.download_as_bytes(if_generation_match=o.generation, if_metageneration_match=1), b"data")
    raises(ex.PreconditionFailed, o.download_as_bytes, if_generation_match=1)
    raises(ex.NotModified, o.download_as_bytes, if_generation_not_match=o.generation)
    raises(ex.NotModified, o.download_as_bytes, if_etag_not_match=o.etag)
    raises(ex.PreconditionFailed, o.download_as_bytes, if_etag_match="nope")


@feature("download.missing")
def _():
    raises(ex.NotFound, bucket("down-missing").blob("o").download_as_bytes)


# ---- metadata ----

@feature("object.get")
def _():
    b = bucket("obj-get")
    put(b, "o")
    o = b.get_blob("o")
    eq((o.id, o.metageneration, o.size, o.storage_class), (f"{b.name}/o/{o.generation}", 1, 4, "STANDARD"))
    assert o.etag and o.time_created and o.updated and o.self_link and o.public_url
    assert f"generation={o.generation}" in o.media_link
    o.reload(projection="full")
    assert o.owner["entity"]


@feature("object.exists")
def _():
    b = bucket("obj-exists")
    eq((put(b, "o").exists(), b.blob("p").exists(), b.get_blob("p")), (True, False, None))


@feature("object.update")
def _():
    b = bucket("obj-update")
    o = put(b, "o")
    o.metadata, o.cache_control, o.content_type = {"k": "v"}, "no-store", "x/y"
    o.patch()
    got = b.get_blob("o")
    eq((got.metadata, got.cache_control, got.content_type, got.metageneration), ({"k": "v"}, "no-store", "x/y", 2))
    got.update()
    eq(b.get_blob("o").metadata, {"k": "v"})


@feature("object.metadata_remove")
def _():
    b = bucket("obj-unset")
    o = put(b, "o")
    o.metadata = {"a": "1", "b": "2"}
    o.patch()
    o.metadata = {"a": None, "b": "2"}
    o.patch()
    eq(b.get_blob("o").metadata, {"b": "2"})
    o.metadata = None
    o.patch()
    eq(b.get_blob("o").metadata, None)


@feature("object.precondition")
def _():
    o = put(bucket("obj-cond"), "o")
    o.content_type = "x/y"
    raises(ex.PreconditionFailed, o.patch, if_metageneration_match=9)
    o.patch(if_metageneration_match=1, if_generation_match=o.generation)
    raises(ex.NotModified, o.reload, if_generation_not_match=o.generation)


@feature("object.storage_class")
def _():
    o = put(bucket("obj-class"), "o")
    o.update_storage_class("NEARLINE")
    o.reload()
    eq(o.storage_class, "NEARLINE")


@feature("object.custom_time")
def _():
    o = put(bucket("obj-time"), "o")
    o.custom_time = when = dt.datetime(2024, 1, 2, tzinfo=UTC)
    o.patch()
    o.reload()
    eq(o.custom_time, when)
    o.custom_time = when - dt.timedelta(days=1)
    raises(ex.BadRequest, o.patch)


def contexts(o, **kv):
    return ObjectContexts(o, custom={k: ObjectCustomContextPayload(value=v) for k, v in kv.items()})


@feature("object.contexts")
def _():
    b = bucket("obj-ctx")
    o = b.blob("o")
    o.contexts = contexts(o, dept="hr", tier="1")
    o.upload_from_string("x")
    got = b.get_blob("o").contexts.custom
    eq({k: v.value for k, v in got.items()}, {"dept": "hr", "tier": "1"})
    assert got["dept"].create_time and got["dept"].update_time
    o.contexts = contexts(o, dept="it")
    o.patch()
    eq(b.get_blob("o").contexts.custom["dept"].value, "it")
    o.contexts = None
    o.patch()
    assert not (b.get_blob("o").contexts or {}).get("custom")


@feature("object.delete")
def _():
    b = bucket("obj-del")
    o = put(b, "o")
    o.delete()
    eq(o.exists(), False)
    raises(ex.NotFound, b.delete_blob, "o")
    missing = []
    b.delete_blobs([put(b, "p"), "q"], on_error=missing.append)
    eq((missing, names(b.list_blobs())), (["q"], []))


@feature("object.delete_precondition")
def _():
    o = put(bucket("obj-delcond"), "o")
    raises(ex.PreconditionFailed, o.delete, if_generation_match=1)
    o.delete(if_generation_match=o.generation)


# ---- listing ----

def filled(name, *objs, **attrs):
    b = bucket(name, **attrs)
    for o in objs:
        put(b, o)
    return b


@feature("list.all")
def _():
    b = filled("ls", "b", "a/2", "a/1", "A")
    eq(names(b.list_blobs()), ["A", "a/1", "a/2", "b"])
    eq(names(client.list_blobs(b.name, max_results=2)), ["A", "a/1"])


@feature("list.prefix")
def _():
    eq(names(filled("ls-prefix", "a/1", "a/2", "b").list_blobs(prefix="a/")), ["a/1", "a/2"])


@feature("list.delimiter")
def _():
    it = filled("ls-delim", "a/1", "a/2", "b", "c/d/e").list_blobs(delimiter="/")
    eq((names(it), it.prefixes), (["b"], {"a/", "c/"}))


@feature("list.trailing_delimiter")
def _():
    it = filled("ls-trail", "dir/", "dir/x", "z").list_blobs(delimiter="/", include_trailing_delimiter=True)
    eq((names(it), it.prefixes), (["dir/", "z"], {"dir/"}))


@feature("list.paged")
def _():
    b = filled("ls-page", *"abcde")
    pages = b.list_blobs(page_size=2)
    eq([names(p) for p in pages.pages], [["a", "b"], ["c", "d"], ["e"]])
    it = b.list_blobs(max_results=2)
    eq(names(next(it.pages)), ["a", "b"])
    eq(names(b.list_blobs(page_token=it.next_page_token)), ["c", "d", "e"])


@feature("list.offsets")
def _():
    eq(names(filled("ls-off", *"abcde").list_blobs(start_offset="b", end_offset="d")), ["b", "c"])


@feature("list.glob")
def _():
    eq(names(filled("ls-glob", "a.txt", "d/b.txt", "d/c.jpg").list_blobs(match_glob="**/*.txt")), ["a.txt", "d/b.txt"])


@feature("list.versions")
def _():
    b = filled("ls-ver", "o", "o", versioning_enabled=True)
    got = list(b.list_blobs(versions=True))
    eq([x.name for x in got], ["o", "o"])
    assert got[0].time_deleted and not got[1].time_deleted


@feature("list.soft_deleted")
def _():
    b = filled("ls-soft", "o")
    b.delete_blob("o")
    got = list(b.list_blobs(soft_deleted=True))
    eq(names(got), ["o"])
    assert got[0].soft_delete_time and got[0].hard_delete_time


@feature("list.fields")
def _():
    got = next(iter(filled("ls-fields", "o").list_blobs(fields="items(name,size),nextPageToken")))
    eq((got.name, got.size, got.md5_hash), ("o", 4, None))


@feature("list.folders_as_prefixes", note="the folder is created with a plain HTTP call, folders need the gRPC control client")
def _():
    b = hns("ls-folders")
    eq(http("POST", f"{HOST}/storage/v1/b/{b.name}/folders", b'{"name":"empty/"}', {"Content-Type": "application/json"})[0], 200)
    it = b.list_blobs(delimiter="/", include_folders_as_prefixes=True)
    eq((names(it), it.prefixes), ([], {"empty/"}))


@feature("list.context_filter")
def _():
    b = filled("ls-ctx", "b")
    o = b.blob("a")
    o.contexts = contexts(o, k="v")
    o.upload_from_string("x")
    eq(names(b.list_blobs(filter_='contexts."k"="v"')), ["a"])


# ---- copy, compose, move ----

@feature("copy.same_bucket")
def _():
    b = bucket("cp")
    o = b.blob("o")
    o.metadata = {"k": "v"}
    o.upload_from_string("x", content_type="a/b")
    c = b.copy_blob(o, b, "c")
    c.reload()
    eq((c.download_as_bytes(), c.metadata, c.content_type), (b"x", {"k": "v"}, "a/b"))
    eq(b.rename_blob(c, "d").exists(), True)
    eq(b.blob("c").exists(), False)


@feature("copy.cross_bucket")
def _():
    a, b = bucket("cp-from"), bucket("cp-to")
    a.copy_blob(put(a, "o"), b)
    eq(b.blob("o").download_as_bytes(), b"data")


@feature("copy.override_metadata")
def _():
    b = bucket("cp-meta")
    src = b.blob("o")
    src.metadata = {"old": "1"}
    src.upload_from_string("x", content_type="a/b")
    dst = b.blob("c")
    dst.metadata, dst.content_type = {"new": "2"}, "c/d"
    dst.rewrite(src)
    got = b.get_blob("c")
    eq((got.metadata, got.content_type), ({"new": "2"}, "c/d"))


@feature("copy.precondition")
def _():
    b = filled("cp-cond", "o", "c")
    raises(ex.PreconditionFailed, b.copy_blob, b.blob("o"), b, "c", if_generation_match=0)
    raises(ex.PreconditionFailed, b.copy_blob, b.blob("o"), b, "d", if_source_generation_match=1)


@feature("copy.generation")
def _():
    b = bucket("cp-gen", versioning_enabled=True)
    old = put(b, "o", b"old").generation
    put(b, "o", b"new")
    b.copy_blob(b.blob("o"), b, "o", source_generation=old)
    eq(b.blob("o").download_as_bytes(), b"old")


@feature("rewrite.multi_call", note="the SDK has no maxBytesRewrittenPerCall, so a single call; the token parameter is exercised with None")
def _():
    b = bucket("rewrite")
    src = put(b, "o", DATA)
    token, done, total = b.blob("c").rewrite(src, token=None)
    eq((token, done, total), (None, len(DATA), len(DATA)))


@feature("compose.basic")
def _():
    b = bucket("compose")
    c = b.blob("c")
    c.content_type = "a/b"
    c.compose([put(b, "1", b"a"), put(b, "2", b"b")])
    c.reload()
    eq((c.download_as_bytes(), c.component_count, c.md5_hash, c.content_type), (b"ab", 2, None, "a/b"))


@feature("compose.precondition")
def _():
    b = bucket("compose-cond")
    o = put(b, "o")
    c = b.blob("c")
    c.compose([o], if_source_generation_match=[o.generation], if_generation_match=0)
    raises(ex.PreconditionFailed, c.compose, [o], if_source_generation_match=[1])
    raises(ex.PreconditionFailed, c.compose, [o], if_generation_match=0)


@feature("compose.delete_sources")
def _():
    b = bucket("compose-del")
    b.blob("c").compose([put(b, "1"), put(b, "2")], delete_source_objects=True)
    eq(names(b.list_blobs()), ["c"])


@feature("move.object")
def _():
    b = filled("move", "o")
    b.move_blob(b.blob("o"), "m", if_generation_match=0)
    eq((names(b.list_blobs()), b.blob("m").download_as_bytes()), (["m"], b"data"))


# ---- versions, soft delete, holds ----

@feature("version.lifecycle")
def _():
    b = bucket("ver", versioning_enabled=True)
    gen = put(b, "o").generation
    b.delete_blob("o")
    eq(b.blob("o").exists(), False)
    old = b.get_blob("o", generation=gen)
    eq((old.download_as_bytes(), old.time_deleted is not None), (b"data", True))
    b.delete_blob("o", generation=gen)
    eq(list(b.list_blobs(versions=True)), [])


@feature("soft.restore")
def _():
    b = bucket("soft")
    gen = put(b, "o").generation
    b.delete_blob("o")
    got = b.get_blob("o", generation=gen, soft_deleted=True)
    assert got.soft_delete_time
    new = b.restore_blob("o", generation=gen)
    assert new.generation != gen
    eq(b.blob("o").download_as_bytes(), b"data")


@feature("hold.temporary")
def _():
    o = put(bucket("hold-t"), "o")
    o.temporary_hold = True
    o.patch()
    raises(ex.Forbidden, o.delete)
    o.temporary_hold = False
    o.patch()
    o.delete()


@feature("hold.event_based")
def _():
    o = put(bucket("hold-e"), "o")
    o.event_based_hold = True
    o.patch()
    raises(ex.Forbidden, o.delete)
    o.event_based_hold = False
    o.patch()
    o.delete()


@feature("retention.object")
def _():
    b = bucket("retention", create={"enable_object_retention": True})
    until = dt.datetime.now(UTC) + dt.timedelta(hours=1)
    o = put(b, "o")
    o.retention.mode, o.retention.retain_until_time = "Unlocked", until
    o.patch()
    o.reload()
    eq(o.retention.mode, "Unlocked")
    assert o.retention_expiration_time
    raises(ex.Forbidden, o.delete)
    o.retention.mode, o.retention.retain_until_time = None, None
    raises((ex.Forbidden, ex.BadRequest), o.patch)
    o.patch(override_unlocked_retention=True)
    o.delete()
    p = put(b, "p")
    p.retention.mode, p.retention.retain_until_time = "Locked", until
    p.patch()
    p.retention.retain_until_time = until - dt.timedelta(minutes=30)
    raises(ex.Forbidden, p.patch, override_unlocked_retention=True)


# ---- encryption ----

KEY, KEY2 = b"k" * 32, b"K" * 32


@feature("csek.roundtrip")
def _():
    b = bucket("csek")
    o = b.blob("o", encryption_key=KEY)
    o.upload_from_string("secret")
    eq(b.blob("o", encryption_key=KEY).download_as_bytes(), b"secret")
    eq(b.get_blob("o", encryption_key=KEY)._properties["customerEncryption"]["keySha256"], base64.b64encode(hashlib.sha256(KEY).digest()).decode())


@feature("csek.wrong_key")
def _():
    b = bucket("csek-wrong")
    b.blob("o", encryption_key=KEY).upload_from_string("secret")
    raises(ex.BadRequest, b.blob("o").download_as_bytes)
    raises(ex.BadRequest, b.blob("o", encryption_key=KEY2).download_as_bytes)


@feature("csek.rotate")
def _():
    b = bucket("csek-rotate")
    old = b.blob("o", encryption_key=KEY)
    old.upload_from_string("secret")
    new = b.blob("o", encryption_key=KEY2)
    new.rewrite(old)
    eq(new.download_as_bytes(), b"secret")
    raises(ex.BadRequest, b.blob("o", encryption_key=KEY).download_as_bytes)


@feature("csek.resumable")
def _():
    o = bucket("csek-res").blob("o", encryption_key=KEY, chunk_size=256 * 1024)
    o.upload_from_file(io.BytesIO(DATA))
    eq(o.download_as_bytes(start=5, end=9), DATA[5:10])


@feature("csek.compose_copy", note="copy only; Blob.compose does not send the customer key")
def _():
    b = bucket("csek-compose")
    src = b.blob("o", encryption_key=KEY)
    src.upload_from_string("x")
    plain = b.blob("plain")
    plain.rewrite(src)
    eq(plain.download_as_bytes(), b"x")


# ---- access control ----

def exercise(acl):
    acl.user("a@b.c").grant_read()
    acl.save()
    acl.reload()
    eq(acl.entity("user", "a@b.c").get_roles(), {"READER"})
    acl.user("a@b.c").revoke_read()
    acl.user("a@b.c").grant_owner()
    acl.save()
    acl.reload()
    eq(acl.entity("user", "a@b.c").get_roles(), {"OWNER"})
    acl.user("a@b.c").revoke_owner()
    acl.save()
    acl.reload()
    assert not any(e["entity"] == "user-a@b.c" for e in acl)


@feature("acl.bucket")
def _():
    b = bucket("acl")
    exercise(b.acl)
    b.acl.save_predefined("private")
    b.make_public()
    eq(b.acl.has_entity("allUsers"), True)
    b.make_private()


@feature("acl.default_object")
def _():
    b = bucket("acl-default")
    exercise(b.default_object_acl)
    b.default_object_acl.user("a@b.c").grant_read()
    b.default_object_acl.save()
    o = put(b, "o")
    o.acl.reload()
    eq(o.acl.has_entity("user-a@b.c"), True)
    b.default_object_acl.clear()


@feature("acl.object")
def _():
    o = put(bucket("acl-obj"), "o")
    exercise(o.acl)
    o.make_public()
    o.acl.reload()
    eq(o.acl.has_entity("allUsers"), True)
    o.make_private()
    o.acl.reload()
    eq(any(e["entity"] == "allUsers" for e in o.acl), False)


@feature("acl.entities")
def _():
    b = bucket("acl-kinds")
    b.acl.reload()
    a = b.acl
    for e in (a.group("g@b.c"), a.domain("b.c"), a.all(), a.all_authenticated(), a.user("u@b.c")):
        e.grant_read()
    a.user("w@b.c").grant_write()
    a.save()
    a.reload()
    got = {e["entity"] for e in a}
    assert {"group-g@b.c", "domain-b.c", "allUsers", "allAuthenticatedUsers", "user-u@b.c", "user-w@b.c"} <= got, got
    assert any(e.startswith("project-owners-") for e in got)
    a.user("w@b.c").revoke_write()
    eq(len(a.get_entities()) >= 6, True)


@feature("iam.get_set")
def _():
    b = bucket("iam")
    p = b.get_iam_policy()
    p["roles/storage.objectViewer"].add("allUsers")
    b.set_iam_policy(p)
    eq(b.get_iam_policy()["roles/storage.objectViewer"], {"allUsers"})


@feature("iam.etag_conflict")
def _():
    b = bucket("iam-etag")
    p = b.get_iam_policy()
    b.set_iam_policy(b.get_iam_policy())
    p["roles/storage.objectViewer"].add("allUsers")
    raises(ex.PreconditionFailed, b.set_iam_policy, p)


@feature("iam.conditions")
def _():
    b = bucket("iam-cond")
    p = b.get_iam_policy(requested_policy_version=3)
    p.version = 3
    cond = {"title": "t", "description": "d", "expression": 'resource.name.startsWith("x")'}
    p.bindings.append({"role": "roles/storage.objectViewer", "members": {"user:a@b.c"}, "condition": cond})
    b.set_iam_policy(p)
    p = b.get_iam_policy(requested_policy_version=3)
    eq((p.version, [x["condition"] for x in p.bindings if x.get("condition")]), (3, [cond]))


@feature("iam.test_permissions")
def _():
    want = ["storage.objects.get", "storage.objects.list"]
    eq(bucket("iam-test").test_iam_permissions(want), want)


# ---- signed URLs ----

SIGN = {"credentials": creds, "expiration": dt.timedelta(minutes=5), "api_access_endpoint": HOST}


@feature("signed.v4_get")
def _():
    b = bucket("sig")
    eq(http("GET", put(b, "a b+é").generate_signed_url(version="v4", **SIGN))[2], b"data")
    assert b"<Key>" in http("GET", b.generate_signed_url(version="v4", **SIGN))[2]


@feature("signed.v4_put")
def _():
    b = bucket("sig-put")
    url = b.blob("o").generate_signed_url(version="v4", method="PUT", content_type="a/b", **SIGN)
    eq(http("PUT", url, b"x", {"Content-Type": "a/b"})[0], 200)
    eq(b.get_blob("o").content_type, "a/b")


@feature("signed.v4_headers_query")
def _():
    b = bucket("sig-hdr")
    o = b.blob("o")
    h = {"x-goog-meta-k": "v"}
    eq(http("PUT", o.generate_signed_url(version="v4", method="PUT", headers=h, **SIGN), b"x", h)[0], 200)
    eq(b.get_blob("o").metadata, {"k": "v"})
    url = o.generate_signed_url(version="v4", response_disposition="attachment; filename=f", response_type="q/r",
                                query_parameters={"extra": "1"}, **SIGN)
    _, hdr, _ = http("GET", url)
    eq((hdr["Content-Disposition"], hdr["Content-Type"]), ("attachment; filename=f", "q/r"))


@feature("signed.v4_resumable")
def _():
    b = bucket("sig-res")
    url = b.blob("o").generate_signed_url(version="v4", method="RESUMABLE", **SIGN)
    code, hdr, _ = http("POST", url, b"", {"x-goog-resumable": "start"})
    eq(code, 201)
    eq(http("PUT", hdr["Location"], b"resumed")[0], 200)
    eq(b.blob("o").download_as_bytes(), b"resumed")


@feature("signed.v4_delete")
def _():
    o = put(bucket("sig-del"), "o")
    eq(http("DELETE", o.generate_signed_url(version="v4", method="DELETE", **SIGN))[0], 204)
    eq(o.exists(), False)


@feature("signed.v2_get")
def _():
    eq(http("GET", put(bucket("sig-v2"), "o").generate_signed_url(version="v2", **SIGN))[2], b"data")


@feature("signed.expired")
def _():
    url = put(bucket("sig-exp"), "o").generate_signed_url(version="v4", **{**SIGN, "expiration": dt.timedelta(seconds=1)})
    time.sleep(2.2)
    code, _, body = http("GET", url)
    eq((code, b"ExpiredToken" in body), (400, True))


@feature("signed.url_styles", note="the bucket-bound host name is only generated; it needs DNS and a load balancer to be served")
def _():
    o = put(bucket("sig-style"), "o")
    url = o.generate_signed_url(version="v4", virtual_hosted_style=True, credentials=creds, expiration=dt.timedelta(minutes=5))
    host, rest = re.fullmatch(r"http://([^/]+)(/.*)", url).groups()
    eq(host, "python-sig-style.gcs:4443")
    eq(http("GET", HOST + rest, headers={"Host": host})[2], b"data")
    bound = o.generate_signed_url(version="v4", bucket_bound_hostname="cdn.test", scheme="https", credentials=creds, expiration=dt.timedelta(minutes=5))
    assert bound.startswith("https://cdn.test/o?")


def post_form(url, fields, data):
    sep = "xyzzy"
    body = b"".join(f'--{sep}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode() for k, v in fields.items())
    body += f'--{sep}\r\nContent-Disposition: form-data; name="file"; filename="f"\r\n\r\n'.encode() + data + f"\r\n--{sep}--\r\n".encode()
    return http("POST", url, body, {"Content-Type": f"multipart/form-data; boundary={sep}"})[0]


@feature("signed.post_policy")
def _():
    b = bucket("sig-post")
    p = client.generate_signed_post_policy_v4(b.name, "o", dt.timedelta(minutes=5), conditions=[["content-length-range", 0, 4]],
                                              fields={"x-goog-meta-k": "v"}, credentials=creds)
    url = p["url"].replace("https://storage.googleapis.com", HOST)
    eq(post_form(url, p["fields"], b"too long"), 400)
    eq(post_form(url, p["fields"], b"fine"), 204)
    eq((b.get_blob("o").metadata, b.blob("o").download_as_bytes()), ({"k": "v"}, b"fine"))
    old = b.generate_upload_policy([["starts-with", "$key", ""]], client=storage.Client(project=PROJECT, credentials=creds))
    assert {"policy", "signature", "GoogleAccessId"} <= set(old)


# ---- other resources ----

@feature("notification.crud")
def _():
    b = bucket("notif")
    n = b.notification("topic", topic_project=PROJECT, custom_attributes={"a": "b"}, event_types=["OBJECT_FINALIZE"], blob_name_prefix="p/", payload_format="JSON_API_V1")
    n.create()
    got = b.get_notification(n.notification_id)
    [listed] = b.list_notifications()
    eq((listed.topic_name, listed.topic_project, got.custom_attributes, got.event_types, got.blob_name_prefix, got.payload_format),
       ("topic", PROJECT, {"a": "b"}, ["OBJECT_FINALIZE"], "p/", "JSON_API_V1"))
    assert got.etag and got.self_link
    n.reload()
    eq(n.exists(), True)
    n.delete()
    eq(n.exists(), False)


@feature("hmac.crud")
def _():
    mail = "python@x.iam.gserviceaccount.com"
    k, secret = client.create_hmac_key(mail)
    eq((len(secret), k.state, k.service_account_email, k.project), (40, "ACTIVE", mail, PROJECT))
    assert k.id and k.etag and k.time_created and k.updated
    eq([x.access_id for x in client.list_hmac_keys(service_account_email=mail)], [k.access_id])
    raises(ex.BadRequest, k.delete)
    k.state = "INACTIVE"
    k.update()
    eq(client.get_hmac_key_metadata(k.access_id).state, "INACTIVE")
    k.delete()
    k.reload()
    eq((k.state, k.exists()), ("DELETED", True))
    eq(list(client.list_hmac_keys(service_account_email=mail)), [])


@feature("project.service_account")
def _():
    assert "@" in client.get_service_account_email()


@feature("batch.requests")
def _():
    b = filled("batch", "a", "b", "c")
    c = b.get_blob("c")
    with client.batch():
        b.delete_blob("a")
        b.delete_blob("b")
        c.content_type = "x/y"
        c.patch()
    eq((names(b.list_blobs()), c.content_type), (["c"], "x/y"))
    batch = client.batch(raise_exception=False)
    with batch:
        b.delete_blob("missing")
        b.delete_blob("c")
    eq([r.status_code for r in batch._responses], [404, 204])


# ---- transfer helpers ----

@feature("transfer.upload_many")
def _():
    b = bucket("tm-up")
    with tempfile.TemporaryDirectory() as d:
        fs = [f"f{i}" for i in range(5)]
        for f in fs:
            open(os.path.join(d, f), "w").write(f)
        eq(transfer_manager.upload_many_from_filenames(b, fs, source_directory=d, worker_type="thread"), [None] * 5)
        transfer_manager.upload_many([(os.path.join(d, "f0"), b.blob("g0"))], worker_type="thread")
    eq(names(b.list_blobs()), fs + ["g0"])


@feature("transfer.download_many")
def _():
    b = filled("tm-down", "a", "b")
    with tempfile.TemporaryDirectory() as d:
        eq(transfer_manager.download_many_to_path(b, ["a", "b"], destination_directory=d, worker_type="thread"), [None, None])
        eq(open(os.path.join(d, "b")).read(), "data")
        transfer_manager.download_many([(b.blob("a"), os.path.join(d, "c"))], worker_type="thread")
        eq(open(os.path.join(d, "c")).read(), "data")


@feature("transfer.chunked_upload")
def _():
    data = DATA * 4
    b = bucket("tm-mpu")
    o = b.blob("o")
    o.metadata = {"k": "v"}
    with tempfile.NamedTemporaryFile() as f:
        f.write(data)
        f.flush()
        transfer_manager.upload_chunks_concurrently(f.name, o, chunk_size=5 * MB, worker_type="thread", checksum="crc32c")
    got = b.get_blob("o")
    eq((got.metadata, got.download_as_bytes()), ({"k": "v"}, data))


@feature("transfer.chunked_download")
def _():
    o = put(bucket("tm-ranges"), "o", DATA)
    with tempfile.NamedTemporaryFile() as f:
        transfer_manager.download_chunks_concurrently(o, f.name, chunk_size=MB, worker_type="thread")
        eq(f.read(), DATA)


CONTROL = "grpc: folders are in the separate google-cloud-storage-control package"
blocked("folder.crud", CONTROL)
blocked("folder.rename", CONTROL)
blocked("managed_folder.crud", CONTROL)


# ---- client behaviour ----

@feature("client.emulator_env")
def _():
    c = storage.Client()
    b = c.create_bucket("python-env")
    eq((put(b, "o").download_as_bytes(), c.api_endpoint), (b"data", HOST))


@feature("client.endpoint_option")
def _():
    c = storage.Client(project=PROJECT, credentials=creds, client_options={"api_endpoint": HOST})
    eq(put(c.create_bucket("python-endpoint"), "o").download_as_bytes(), b"data")
    c.update_user_agent("matrix")
    c.close()


@feature("client.error_details")
def _():
    e = raises(ex.NotFound, client.get_bucket, "python-nope")
    eq((e.code, e.errors[0]["reason"], "does not exist" in e.message), (404, "notFound", True))


@feature("client.retry")
def _():
    b = bucket("retry")
    put(b, "retry-me")
    fault(method="GET", path="retry-me", status=503, times=2)
    eq(b.get_blob("retry-me").size, 4)
    fault(method="POST", path="retry/o?uploadType=multipart", status=503, times=2)
    put(b, "o", if_generation_match=0)


@feature("client.retry_download")
def _():
    o = put(bucket("retry-down"), "broken", DATA)
    fault(method="GET", path="/broken", truncate=MB)
    eq(o.download_as_bytes(), DATA)


@feature("client.concurrency")
def _():
    b = bucket("parallel")

    def one(i):
        return put(b, f"o{i}", str(i)).download_as_text()
    with concurrent.futures.ThreadPoolExecutor(20) as pool:
        eq(list(pool.map(one, range(20))), [str(i) for i in range(20)])


emit("sdk", {"name": "google-cloud-storage", "version": storage.__version__})
surface(storage.Client, storage.Bucket, storage.Blob, ACL, _ACLEntity, notification.BucketNotification, hmac_key.HMACKeyMetadata, Batch)
for fn in ("upload_many", "download_many", "upload_many_from_filenames", "download_many_to_path", "upload_chunks_concurrently", "download_chunks_concurrently"):
    emit("surface", "transfer_manager." + fn)
run()
