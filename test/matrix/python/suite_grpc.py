"""The gRPC clients of google-cloud-storage and google-cloud-storage-control (Python) against the emulator.

The storage package offers an asynchronous client with get_object and delete_object, a writer for
appendable objects and a downloader for ranges. Its generated client google.cloud._storage_v2 is
private and not tested. Everything these classes lack is prepared and read back over HTTP.
"""
import asyncio
import datetime as dt
import functools
import gzip
import io
import tempfile

import google_crc32c
import grpc
from google.api_core import exceptions as ex
from google.api_core.client_options import ClientOptions
from google.api_core.retry_async import AsyncRetry
from google.auth.credentials import AnonymousCredentials
from google.cloud import storage
from google.cloud.storage.asyncio.async_appendable_object_writer import AsyncAppendableObjectWriter
from google.cloud.storage.asyncio.async_grpc_client import AsyncGrpcClient
from google.cloud.storage.asyncio.async_multi_range_downloader import AsyncMultiRangeDownloader
from google.cloud.storage.blob import ObjectContexts, ObjectCustomContextPayload
from google.cloud.storage.grpc_client import GrpcClient
from google.cloud.storage_control_v2 import StorageControlAsyncClient, StorageControlClient
from google.cloud.storage_control_v2.services.storage_control import transports

from common import DATA, HOST, KMS, MB, PREFIX, bucket, client, fault, names, put
from harness import araises, emit, eq, feature, na, raises, surface

TARGET = HOST.removeprefix("http://")
UTC = dt.timezone.utc


def connect():
    """Plain text needs anonymous credentials, and options that are no dict."""
    return AsyncGrpcClient(credentials=AnonymousCredentials(), client_options=ClientOptions(api_endpoint=TARGET))


shared = functools.cache(connect)  # must be called in the event loop


def zonal(name):
    """The kind of bucket appendable objects need."""
    return bucket(name, hns=True, storage_class="RAPID", create={"location": "US-CENTRAL1", "data_locations": ["US-CENTRAL1-A"]})


def writer(b, name, **kw):
    return AsyncAppendableObjectWriter(shared(), b.name, name, **kw)


async def write(w, data=b"data", **kw):
    """Uploads and finalizes; returns the object."""
    await w.open()
    await w.append(data)
    return await w.close(finalize_on_close=True, **kw)


async def read(b, name, *ranges, **kw):
    """The content of the ranges (offset, length), by default of the whole object."""
    bufs = [(start, length, io.BytesIO()) for start, length in ranges or [(0, 0)]]
    async with AsyncMultiRangeDownloader(shared(), b.name, name, **kw) as mrd:
        await mrd.download_ranges(bufs)
    out = [buf.getvalue() for _, _, buf in bufs]
    return out if ranges else out[0]


def get(b, name, **kw):
    return shared().get_object(b.name, name, **kw)


def delete(b, name, **kw):
    return shared().delete_object(b.name, name, **kw)


# ---- uploads ----

@feature("upload.bytes", note="appendable objects have no MD5 hash")
async def _():
    b = zonal("up")
    o = await write(writer(b, "o"), b"hello")
    eq((o.name, o.size, o.checksums.crc32c, o.checksums.md5_hash), ("o", 5, google_crc32c.value(b"hello"), b""))
    eq(await read(b, "o"), b"hello")


@feature("upload.empty")
async def _():
    b = zonal("up-empty")
    w = writer(b, "o")
    await w.open()
    eq((await w.finalize()).size, 0)
    eq(await read(b, "o"), b"")


@feature("upload.text_unicode", note="the gRPC client has no listing, that is done over HTTP")
async def _():
    b = zonal("up-unicode")
    n = "dir/ű név+100%?#&=日本.txt"
    await write(writer(b, n))
    eq(((await get(b, n)).name, await read(b, n), names(b.list_blobs())), (n, b"data", [n]))


@feature("upload.file")
async def _():
    b = zonal("up-file")
    w = writer(b, "o")
    await w.open()
    with tempfile.NamedTemporaryFile() as f:
        f.write(DATA)
        f.seek(0)
        await w.append_from_file(f)
    await w.close(finalize_on_close=True)
    eq(await read(b, "o"), DATA)


class Source:
    """Can only be read."""
    def __init__(self, data):
        self.read = io.BytesIO(data).read


@feature("upload.stream")
async def _():
    b = zonal("up-stream")
    w = writer(b, "o", writer_options={"FLUSH_INTERVAL_BYTES": 2 * MB})
    await w.open()
    await w.append_from_file(Source(DATA), block_size=100_000)
    eq(w.persisted_size, 2_100_000)  # the first block that reaches the interval is flushed
    await w.close(finalize_on_close=True)
    eq(await read(b, "o"), DATA)


@feature("upload.metadata")
async def _():
    b = zonal("up-meta")
    o = b.blob("o")
    want = {"content_type": "a/b", "cache_control": "no-cache", "content_disposition": "inline", "content_encoding": "identity", "content_language": "hu",
            "metadata": {"k": "v"}, "custom_time": dt.datetime(2024, 5, 6, 7, 8, 9, tzinfo=UTC)}
    for k, v in want.items():
        setattr(o, k, v)
    await write(AsyncAppendableObjectWriter.from_blob(shared(), o))
    got = await get(b, "o")
    eq({k: dict(got.metadata) if k == "metadata" else getattr(got, k) for k in want}, want)


@feature("upload.kms")
async def _():
    b = zonal("up-kms")
    await write(AsyncAppendableObjectWriter.from_blob(shared(), b.blob("o", kms_key_name=KMS)))
    assert (await get(b, "o")).kms_key.startswith(KMS)


@feature("upload.checksum_ok")
async def _():
    b = zonal("up-sum")
    # Every message has a CRC32C by default, the one of the whole object is optional.
    o = await write(writer(b, "o"), DATA, full_object_checksum=google_crc32c.value(DATA))
    eq(o.size, len(DATA))


@feature("upload.checksum_mismatch", note="appendable objects are visible from the start, so the object stays, unfinalized")
async def _():
    b = zonal("up-badsum")
    w = writer(b, "o")
    await w.open()
    await w.append(b"data")
    await araises(ex.InvalidArgument, w.finalize(full_object_checksum=google_crc32c.value(b"other")))
    eq((await get(b, "o")).finalize_time, None)


@feature("upload.precondition_create")
async def _():
    b = zonal("up-create")
    await write(writer(b, "o", generation=0))
    await araises(ex.FailedPrecondition, writer(b, "o", generation=0).open())


@feature("upload.gzip", note="no compression option; compressed by the test")
async def _():
    b = zonal("up-gzip")
    o = b.blob("o")
    o.content_encoding = "gzip"
    await write(AsyncAppendableObjectWriter.from_blob(shared(), o), gzip.compress(DATA))
    got = await get(b, "o")
    eq(got.content_encoding, "gzip")
    assert got.size < len(DATA)


@feature("upload.overwrite")
async def _():
    b = zonal("up-over")
    first = await write(writer(b, "o"), b"1")
    second = await write(writer(b, "o"), b"2")
    assert second.generation > first.generation
    eq(await read(b, "o"), b"2")


# ---- downloads ----

@feature("download.bytes")
async def _():
    b = bucket("down")
    put(b, "o", DATA)
    eq(await read(b, "o"), DATA)


@feature("download.file", note="no helper for files; download_ranges writes to an open file")
async def _():
    b = bucket("down-file")
    put(b, "o", DATA)
    with tempfile.TemporaryFile() as f:
        async with AsyncMultiRangeDownloader(shared(), b.name, "o") as mrd:
            await mrd.download_ranges([(0, 0, f)])
        f.seek(0)
        eq(f.read(), DATA)


@feature("download.range")
async def _():
    b = bucket("down-range")
    put(b, "o", b"0123456789")
    eq(await read(b, "o", (2, 3), (7, 0)), [b"234", b"789"])


@feature("download.chunked", note="random access over one open object, no file-like reader")
async def _():
    b = bucket("down-chunked")
    put(b, "o", DATA)
    async with AsyncMultiRangeDownloader(shared(), b.name, "o") as mrd:
        buf = io.BytesIO()
        for start in range(0, mrd.persisted_size, MB):
            await mrd.download_ranges([(start, MB, buf)])
        eq(buf.getvalue(), DATA)


@feature("download.generation")
async def _():
    b = bucket("down-gen", versioning_enabled=True)
    old = put(b, "o", b"old").generation
    put(b, "o", b"new")
    eq((await read(b, "o", generation=old), await read(b, "o")), (b"old", b"new"))


@feature("download.gzip_raw", note="no option, the stored bytes are all the gRPC API returns")
async def _():
    b = bucket("down-gzraw")
    o = b.blob("o")
    o.content_encoding = "gzip"
    raw = gzip.compress(DATA)
    o.upload_from_string(raw)
    eq(await read(b, "o"), raw)


@feature("download.checksum")
async def _():
    b = bucket("down-sum")
    put(b, "o", DATA)
    async with AsyncMultiRangeDownloader(shared(), b.name, "o") as mrd:
        for on in (True, False):
            buf = io.BytesIO()
            await mrd.download_ranges([(0, 0, buf)], enable_checksum=on)
            eq(buf.getvalue(), DATA)


@feature("download.missing")
async def _():
    b = bucket("down-missing")
    await araises(ex.NotFound, read(b, "o"))
    await araises(ex.NotFound, get(b, "o"))


# ---- metadata ----

@feature("object.get", note="the gRPC API has no id and no mediaLink")
async def _():
    b = bucket("obj-get")
    gen = put(b, "o").generation
    o = await get(b, "o")
    eq((o.name, o.bucket, o.generation, o.metageneration, o.size, o.storage_class),
       ("o", f"projects/_/buckets/{b.name}", gen, 1, 4, "STANDARD"))
    assert o.etag and o.create_time and o.update_time


@feature("object.precondition", note="on reading metadata; there is no update")
async def _():
    b = bucket("obj-cond")
    gen = put(b, "o").generation
    await araises(ex.FailedPrecondition, get(b, "o", if_metageneration_match=9))
    await araises(ex.FailedPrecondition, get(b, "o", if_generation_match=1))
    eq((await get(b, "o", if_metageneration_match=1, if_generation_match=gen, if_generation_not_match=1)).generation, gen)


@feature("object.custom_time", note="set by the writer and read; there is no update")
async def _():
    b = zonal("obj-time")
    o = b.blob("o")
    o.custom_time = dt.datetime(2024, 1, 2, tzinfo=UTC)
    await write(AsyncAppendableObjectWriter.from_blob(shared(), o))
    eq((await get(b, "o")).custom_time, o.custom_time)


@feature("object.contexts", note="set by the writer and read; there is no update")
async def _():
    b = zonal("obj-ctx")
    o = b.blob("o")
    o.contexts = ObjectContexts(o, custom={"dept": ObjectCustomContextPayload(value="hr")})
    await write(AsyncAppendableObjectWriter.from_blob(shared(), o))
    got = (await get(b, "o")).contexts.custom
    eq({k: v.value for k, v in got.items()}, {"dept": "hr"})
    assert got["dept"].create_time and got["dept"].update_time
    c = async_control()
    full = await c.view_object_full_context(request={"name": c.object_path("_", b.name, "o"), "context_key": "dept"})
    eq((full.type_.name, full.key, full.value), ("CUSTOM", "dept", "hr"))


@feature("object.delete")
async def _():
    b = bucket("obj-del")
    put(b, "o")
    await delete(b, "o")
    await araises(ex.NotFound, get(b, "o"))
    await araises(ex.NotFound, delete(b, "o"))


@feature("object.delete_precondition")
async def _():
    b = bucket("obj-delcond")
    gen = put(b, "o").generation
    await araises(ex.FailedPrecondition, delete(b, "o", if_generation_match=1))
    await araises(ex.FailedPrecondition, delete(b, "o", if_metageneration_match=9))
    await delete(b, "o", if_generation_match=gen)


# ---- versions, soft delete, holds ----

@feature("version.lifecycle")
async def _():
    b = bucket("ver", versioning_enabled=True)
    gen = put(b, "o").generation
    await delete(b, "o")
    await araises(ex.NotFound, get(b, "o"))
    assert (await get(b, "o", generation=gen)).delete_time
    eq(await read(b, "o", generation=gen), b"data")
    await delete(b, "o", generation=gen)
    await araises(ex.NotFound, get(b, "o", generation=gen))


@feature("soft.restore", note="get only, there is no restore")
async def _():
    b = bucket("soft")
    gen = put(b, "o").generation
    await delete(b, "o")
    o = await get(b, "o", generation=gen, soft_deleted=True)
    assert o.soft_delete_time and o.hard_delete_time > o.soft_delete_time


def protects(name, attr):
    @feature(name, note="set over HTTP: there is no update, and zonal buckets, the only ones the writer supports, have no holds")
    async def _():
        b = bucket(attr.replace("_", "-"))
        o = put(b, "o")
        setattr(o, attr, True)
        o.patch()
        await araises(ex.PermissionDenied, delete(b, "o"))
        setattr(o, attr, False)
        o.patch()
        await delete(b, "o")


protects("hold.temporary", "temporary_hold")
protects("hold.event_based", "event_based_hold")


@feature("retention.object", note="only that it blocks delete; set and removed over HTTP, there is no update")
async def _():
    b = bucket("retention", create={"enable_object_retention": True})
    o = put(b, "o")
    o.retention.mode, o.retention.retain_until_time = "Unlocked", dt.datetime.now(UTC) + dt.timedelta(hours=1)
    o.patch()
    await araises(ex.PermissionDenied, delete(b, "o"))
    o.retention.mode, o.retention.retain_until_time = None, None
    o.patch(override_unlocked_retention=True)
    await delete(b, "o")


# ---- appendable objects, several ranges ----

@feature("append.upload")
async def _():
    b = zonal("append")
    w = writer(b, "log")
    await w.open()
    await w.append(DATA[:MB])
    eq(await w.flush(), MB)
    o = await get(b, "log")
    eq((o.finalize_time, o.size, await read(b, "log")), (None, MB, DATA[:MB]))
    await w.append(DATA[MB:])
    await w.simple_flush()
    eq(await w.state_lookup(), len(DATA))
    o = await w.finalize()
    eq((w.is_stream_open, o.size, o.checksums.crc32c), (False, len(DATA), google_crc32c.value(DATA)))
    assert (await get(b, "log")).finalize_time
    eq(await read(b, "log"), DATA)
    # Only zonal buckets have such objects.
    await araises(ex.InvalidArgument, writer(bucket("append-not"), "o").open())


@feature("append.takeover")
async def _():
    b = zonal("takeover")
    w = writer(b, "log")
    await w.open()
    await w.append(b"one")
    await w.close()  # returns the size of the last flush, not what is stored now
    eq((await get(b, "log")).finalize_time, None)
    for part, size, handle in ((b"two", 3, None), (b"three", 6, w.write_handle)):
        x = writer(b, "log", generation=w.generation, write_handle=handle)
        await x.open()
        eq((x.persisted_size, x.generation), (size, w.generation))
        await x.append(part)
        await x.close(finalize_on_close=part == b"three")
    o = await get(b, "log")
    assert o.finalize_time
    eq((o.generation, await read(b, "log")), (w.generation, b"onetwothree"))
    await araises(ex.GoogleAPICallError, writer(b, "log", generation=w.generation).open())


@feature("read.multi_range", note="no negative offsets, see download.suffix: the range from the end is calculated from persisted_size")
async def _():
    b = bucket("ranges")
    put(b, "o", DATA)
    mrd = await AsyncMultiRangeDownloader.create_mrd(shared(), b.name, "o")
    eq((mrd.persisted_size, mrd.object_metadata.size), (len(DATA), len(DATA)))
    bufs = [io.BytesIO() for _ in range(3)]
    await mrd.download_ranges([(0, MB + 5, bufs[0]), (7, 3, bufs[1]), (mrd.persisted_size - 4, 0, bufs[2])])
    eq([x.getvalue() for x in bufs], [DATA[:MB + 5], DATA[7:10], b"tail"])
    # A handle opens the object again.
    handle = mrd.read_handle
    await mrd.close()
    eq(mrd.is_stream_open, False)
    assert handle
    eq(await read(b, "o", (5, 5), read_handle=handle), [DATA[5:10]])
    await araises(ex.OutOfRange, read(b, "o", (len(DATA) + 1, 5)))


@feature("transfer.chunked_download", note="no helper for files; parallel calls of download_ranges share one stream")
async def _():
    b = bucket("tm-ranges")
    put(b, "o", DATA)
    async with AsyncMultiRangeDownloader(shared(), b.name, "o") as mrd:
        parts = [io.BytesIO() for _ in range(0, len(DATA), MB)]
        await asyncio.gather(*(mrd.download_ranges([(i * MB, MB, p)]) for i, p in enumerate(parts)))
    eq(b"".join(p.getvalue() for p in parts), DATA)


# ---- storage control ----

control = StorageControlClient(transport=transports.StorageControlGrpcTransport(channel=grpc.insecure_channel(TARGET)))


@functools.cache
def async_control():
    return StorageControlAsyncClient(transport=transports.StorageControlGrpcAsyncIOTransport(channel=grpc.aio.insecure_channel(TARGET)))


def parent(b):
    return control.bucket_path("_", b.name)


@feature("folder.crud")
def _():
    b = bucket("folders", hns=True)
    f = control.create_folder(request={"parent": parent(b), "folder_id": "a/b/", "recursive": True})
    eq((f.name, f.metageneration), (parent(b) + "/folders/a/b/", 1))
    assert f.create_time and f.update_time
    eq(control.get_folder(name=control.folder_path("_", b.name, "a/b/")).name, f.name)
    raises(ex.AlreadyExists, control.create_folder, parent=parent(b), folder_id="a/b/")
    pages = control.list_folders(request={"parent": parent(b), "page_size": 1}).pages
    eq([names(p.folders) for p in pages], [[parent(b) + "/folders/a/"], [f.name]])
    raises(ex.FailedPrecondition, control.delete_folder, name=parent(b) + "/folders/a/")
    control.delete_folder(name=f.name)
    raises(ex.NotFound, control.get_folder, name=f.name)
    control.create_folder(parent=parent(b), folder_id="a/c/")
    control.delete_folder_recursive(name=parent(b) + "/folders/a/").result(10)
    eq(list(control.list_folders(parent=parent(b))), [])


@feature("folder.rename")
def _():
    b = bucket("folder-rename", hns=True)
    for n in ("old/x", "old/sub/y"):
        put(b, n)
    op = control.rename_folder(name=parent(b) + "/folders/old/", destination_folder_id="new/")
    eq(op.result(10).name, parent(b) + "/folders/new/")
    eq((op.metadata.source_folder_id, op.metadata.destination_folder_id), ("old/", "new/"))
    eq(names(b.list_blobs()), ["new/sub/y", "new/x"])


def grant(c, resource, **binding):
    """Adds a binding and returns the policy as read back."""
    options = {"requested_policy_version": 3}
    p = c.get_iam_policy(request={"resource": resource, "options": options})
    p.version = 3
    p.bindings.add(role="roles/storage.objectViewer", **binding)
    c.set_iam_policy(request={"resource": resource, "policy": p})
    return c.get_iam_policy(request={"resource": resource, "options": options})


@feature("managed_folder.crud")
def _():
    b = bucket("managed", hns=True)
    f = control.create_managed_folder(request={"parent": parent(b), "managed_folder_id": "m/"})
    eq(f.name, control.managed_folder_path("_", b.name, "m/"))
    eq(control.get_managed_folder(name=f.name).metageneration, 1)
    eq(names(control.list_managed_folders(parent=parent(b))), [f.name])
    eq([list(x.members) for x in grant(control, f.name, members=["allUsers"]).bindings], [["allUsers"]])
    eq(control.test_iam_permissions(resource=f.name, permissions=["storage.objects.get"]).permissions, ["storage.objects.get"])
    put(b, "m/o")
    raises(ex.FailedPrecondition, control.delete_managed_folder, name=f.name)
    control.delete_managed_folder(request={"name": f.name, "allow_non_empty": True})
    raises(ex.NotFound, control.get_managed_folder, name=f.name)


@feature("folder.storage_layout")
async def _():
    b = bucket("layout", hns=True)
    name = control.storage_layout_path("_", b.name)
    for got in (control.get_storage_layout(name=name), await async_control().get_storage_layout(name=name)):
        eq((got.name, got.location, got.location_type, got.hierarchical_namespace.enabled), (name, "US", "multi-region", True))
    flat = control.get_storage_layout(name=control.storage_layout_path("_", bucket("layout-flat").name))
    eq(flat.hierarchical_namespace.enabled, False)


@feature("iam.get_set")
def _():
    p = grant(control, parent(bucket("iam")), members=["allUsers"])
    assert ("roles/storage.objectViewer", ["allUsers"]) in [(x.role, list(x.members)) for x in p.bindings], p


@feature("iam.etag_conflict")
def _():
    r = parent(bucket("iam-etag"))
    stale = control.get_iam_policy(resource=r)
    grant(control, r, members=["allUsers"])
    raises(ex.FailedPrecondition, control.set_iam_policy, request={"resource": r, "policy": stale})


@feature("iam.conditions")
def _():
    cond = {"title": "t", "description": "d", "expression": 'resource.name.startsWith("x")'}
    p = grant(control, parent(bucket("iam-cond", hns=True)), members=["user:a@b.c"], condition=cond)
    got = [{k: getattr(x.condition, k) for k in cond} for x in p.bindings if x.condition.expression]
    eq((p.version, got), (3, [cond]))


@feature("iam.test_permissions")
def _():
    want = ["storage.objects.get", "storage.objects.list"]
    eq(control.test_iam_permissions(resource=parent(bucket("iam-test")), permissions=want).permissions, want)


# ---- client behaviour ----

@feature("client.endpoint_option")
async def _():
    b = bucket("endpoint")
    put(b, "o")
    c = connect()
    eq((c.universe_domain, (await c.get_object(b.name, "o")).size), ("googleapis.com", 4))


@feature("client.error_details", note="code and message; the status has no google.rpc.ErrorInfo for the reason, whether the real service sends one could not be verified")
async def _():
    e = await araises(ex.NotFound, get(client.bucket(PREFIX + "nope"), "o"))
    eq((e.code, e.grpc_status_code, "does not exist" in e.message), (404, grpc.StatusCode.NOT_FOUND, True))


@feature("client.retry", note="on opening streams; get_object and delete_object only retry with an explicit policy")
async def _():
    b = zonal("retry")
    await write(writer(b, "o"))
    for call, method in ((lambda: read(b, "o"), "BidiReadObject"), (lambda: write(writer(b, "p")), "BidiWriteObject"),
                         (lambda: get(b, "o", retry=AsyncRetry(initial=0.1)), "GetObject")):
        fault(path=f"/google.storage.v2.Storage/{method}?bucket=projects/_/buckets/{b.name}", status=503, times=2)
        await call()


@feature("client.retry_download")
async def _():
    b = bucket("retry-down")
    put(b, "o", DATA)
    fault(path=f"/BidiReadObject?bucket=projects/_/buckets/{b.name}", truncate=5 * MB // 2)
    eq(await read(b, "o"), DATA)


@feature("client.concurrency")
async def _():
    b = zonal("parallel")

    async def one(i):
        await write(writer(b, f"o{i}"), b"%d" % i)
        return await read(b, f"o{i}")
    eq(await asyncio.gather(*map(one, range(20))), [b"%d" % i for i in range(20)])


# ---- what the gRPC API lacks ----

CLIENT = "AsyncGrpcClient has only get_object and delete_object"
for reason, ids in {
    f"no bucket operations: {CLIENT}, the storage control client has only the layout":
        """bucket.create bucket.create_options bucket.create_duplicate bucket.create_predefined_acl bucket.get bucket.missing bucket.list
        bucket.list_paged bucket.update_labels bucket.precondition bucket.delete bucket.soft_deleted bucket.user_project
        config.versioning config.lifecycle config.cors config.website config.logging config.default_storage_class config.default_event_hold
        config.default_kms config.encryption_enforcement config.retention_policy config.retention_lock config.object_retention
        config.uniform_access config.public_access_prevention config.autoclass config.rpo config.custom_placement config.soft_delete_policy
        config.ip_filter""",
    "buckets cannot be created or configured; reading the setting is folder.storage_layout": "config.hierarchical_namespace",
    "no resumable uploads, only appendable objects; continuing those is append.takeover": "upload.resumable_chunked upload.resume upload.session_uri",
    "the storage_class of AsyncAppendableObjectWriter can only be RAPID, the class of zonal buckets": "upload.storage_class",
    "no predefined ACL in AsyncAppendableObjectWriter": "upload.predefined_acl",
    "generation=0 is the only condition of AsyncAppendableObjectWriter, another generation appends": "upload.precondition_overwrite",
    "no stream object, AsyncMultiRangeDownloader fills buffers": "download.stream",
    "AsyncMultiRangeDownloader sends a negative offset, but rejects the reply, which has the resolved one (DataCorruption: Offset mismatch)": "download.suffix",
    "no decompression in AsyncMultiRangeDownloader": "download.gzip_transcoded",
    "AsyncMultiRangeDownloader has a generation, but no conditions": "download.precondition",
    "no exists method, get_object raises NotFound": "object.exists",
    f"no update or rewrite: {CLIENT}": "object.update object.metadata_remove object.storage_class",
    f"no listing: {CLIENT}":
        """list.all list.prefix list.delimiter list.trailing_delimiter list.paged list.offsets list.glob list.versions list.soft_deleted
        list.fields list.folders_as_prefixes list.context_filter""",
    f"no copy, rewrite, compose or move: {CLIENT}":
        """copy.same_bucket copy.cross_bucket copy.override_metadata copy.precondition copy.generation rewrite.multi_call compose.basic
        compose.precondition compose.delete_sources move.object""",
    "no encryption key in AsyncAppendableObjectWriter, AsyncMultiRangeDownloader and AsyncGrpcClient":
        "csek.roundtrip csek.wrong_key csek.rotate csek.resumable csek.compose_copy",
    f"no ACL methods: {CLIENT}": "acl.bucket acl.default_object acl.object acl.entities",
    "signing is only in the HTTP client":
        """signed.v4_get signed.v4_put signed.v4_headers_query signed.v4_resumable signed.v4_delete signed.v2_get signed.expired
        signed.url_styles signed.post_policy""",
    f"not in the gRPC clients: {CLIENT}": "notification.crud hmac.crud project.service_account batch.requests",
    "transfer_manager works with the HTTP client only": "transfer.upload_many transfer.download_many transfer.chunked_upload",
    "AsyncGrpcClient does not read STORAGE_EMULATOR_HOST": "client.emulator_env",
}.items():
    for name in ids.split():
        na(name, reason)

emit("sdk", {"name": "google-cloud-storage", "version": storage.__version__})
surface(AsyncGrpcClient, AsyncAppendableObjectWriter, AsyncMultiRangeDownloader, GrpcClient, StorageControlClient, StorageControlAsyncClient)
