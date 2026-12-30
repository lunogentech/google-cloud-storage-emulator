"""Result reporting for the client matrix, see ../PROTOCOL.md."""
import asyncio
import concurrent.futures
import inspect
import json
import threading
import time
import traceback

_features = []
_loop = asyncio.new_event_loop()  # one for all coroutines, gRPC channels are bound to it
_lock = threading.Lock()


class NotAvailable(Exception):
    """The SDK has no public API for the feature."""


class Blocked(Exception):
    """The feature cannot work with an emulator."""


def feature(name, note=None):
    def register(fn):
        _features.append((name, note, fn))
        return fn
    return register


def na(name, reason):
    def fn():
        raise NotAvailable(reason)
    _features.append((name, None, fn))


def blocked(name, reason):
    def fn():
        raise Blocked(reason)
    _features.append((name, None, fn))


def emit(kind, value):
    with _lock:
        print(f"@{kind} {value if isinstance(value, str) else json.dumps(value)}", flush=True)


def _run(entry):
    name, note, fn = entry
    res = {"feature": name, "status": "pass"}
    start = time.perf_counter()
    try:
        done = fn()
        if inspect.iscoroutine(done):
            asyncio.run_coroutine_threadsafe(asyncio.wait_for(done, 30), _loop).result()
        if note:
            res["note"] = note
    except NotAvailable as e:
        res.update(status="na", reason=str(e))
    except Blocked as e:
        res.update(status="blocked", reason=str(e))
    except BaseException as e:
        traceback.print_exc()
        res.update(status="fail", reason=f"{type(e).__name__}: {e}")
    res["ms"] = round((time.perf_counter() - start) * 1000, 1)
    emit("matrix", res)


def run():
    threading.Thread(target=_loop.run_forever, daemon=True).start()
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        list(pool.map(_run, _features))


def surface(*classes):
    for c in classes:
        for n, v in inspect.getmembers(c):
            if n.startswith("_") or not (callable(v) or isinstance(v, property)):
                continue
            emit("surface", f"{c.__name__}.{n}")


def raises(kind, fn, *args, **kw):
    try:
        fn(*args, **kw)
    except kind as e:
        return e
    raise AssertionError(f"expected {kind.__name__ if isinstance(kind, type) else kind}")


async def araises(kind, awaitable):
    try:
        await awaitable
    except kind as e:
        return e
    raise AssertionError(f"expected {kind.__name__ if isinstance(kind, type) else kind}")


def eq(got, want):
    assert got == want, f"got {got!r}, want {want!r}"
