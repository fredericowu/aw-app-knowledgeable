"""fs-sync tick as a background job (card 4375bf3b): `POST /fs-sync/run`
with `wait:false` + `request_id`, `GET /fs-sync/tick/{id}`, and the
`knowledgeable-sync run` start+poll/retry client (exit 75 on exhaustion).

A NEW file: `test_fs_sync.py` pins the §7 valve contract to line ranges
that must not renumber.
"""
from __future__ import annotations

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from knowledgeable_app import routes as routes_mod  # noqa: E402
from knowledgeable_app.mcp import client  # noqa: E402

_spec = importlib.util.spec_from_file_location("knowledgeable_sync_cmd", ROOT / "commands" / "knowledgeable_sync.py")
cmd = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cmd)


import re

# Same rule as the workspace's real ctx.state.kv (src/apps/state_facade.py
# _IDENT_RE): the original ":" prefix raised StateKeyError in production.
_KV_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,127}$")


class _FakeKv:
    def __init__(self, yield_on_get=False, drop_puts=False):
        self._store = {}
        self.yield_on_get = yield_on_get
        self.drop_puts = drop_puts

    async def put(self, name, value, ttl):
        assert _KV_NAME_RE.match(name), f"invalid kv name {name!r}"
        assert ttl and ttl > 0
        if not self.drop_puts:  # the real facade swallows write failures
            self._store[name] = value

    async def get(self, name):
        assert _KV_NAME_RE.match(name), f"invalid kv name {name!r}"
        if self.yield_on_get:
            await asyncio.sleep(0.01)
        return self._store.get(name)

    async def delete(self, name):
        self._store.pop(name, None)


class _FakeLease:
    """Cross-"worker" flock stand-in: shared holder map, per-worker view."""

    def __init__(self, shared):
        self.shared, self.mine = shared, set()

    def claim(self, name):
        if name in self.mine:
            return True
        if self.shared.get(name):
            return False
        self.shared[name] = True
        self.mine.add(name)
        return True

    def release(self, name):
        if name in self.mine:
            self.mine.discard(name)
            self.shared.pop(name, None)

    def is_held(self, name):
        return bool(self.shared.get(name))


@pytest.fixture(autouse=True)
def _reset_module_state():
    routes_mod._tick_tasks.clear()
    routes_mod._tick_results.clear()
    yield
    routes_mod._tick_tasks.clear()
    routes_mod._tick_results.clear()


def _make_app(kv=None, lease_shared=None):
    ctx = SimpleNamespace(
        secrets=SimpleNamespace(read=lambda k: ""), config={},
        state=SimpleNamespace(kv=kv or _FakeKv(), lease=_FakeLease(lease_shared if lease_shared is not None else {})),
        db=object(),
    )
    client.configure(lambda: client.DEFAULT_BASE_URL, lambda: "")
    app = routes_mod.build_routes(ctx)
    app.dependency_overrides[routes_mod._require_identity] = lambda: None
    return app, ctx


def _drive(coro_fn, **mk):
    async def main():
        app, ctx = _make_app(**mk)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as ac:
            return await coro_fn(ac, ctx)
    return asyncio.new_event_loop().run_until_complete(main())


async def _wait_done(ac, tick_id):
    for _ in range(100):
        body = (await ac.get(f"/fs-sync/tick/{tick_id}")).json()
        if body["status"] != "running":
            return body
        await asyncio.sleep(0.01)
    raise AssertionError("tick never finished")


def test_wait_false_runs_once_and_same_request_id_attaches(monkeypatch):
    calls = []
    gate = {}

    async def fake_run_tick(db, lease, **kw):
        calls.append(kw)
        await gate["ev"].wait()
        return {"blocked": False, "created": 1}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    async def scenario(ac, ctx):
        gate["ev"] = asyncio.Event()
        first = (await ac.post("/fs-sync/run", json={"wait": False, "request_id": "r1"})).json()
        assert first == {"tick_id": "r1", "status": "running", "attached": False}
        await asyncio.sleep(0)
        again = (await ac.post("/fs-sync/run", json={"wait": False, "request_id": "r1"})).json()
        assert again["attached"] is True and again["status"] == "running"
        gate["ev"].set()
        done = await _wait_done(ac, "r1")
        assert done["status"] == "done" and done["result"]["created"] == 1
        late = (await ac.post("/fs-sync/run", json={"wait": False, "request_id": "r1"})).json()
        assert late["status"] == "done" and late["attached"] is True
        return (await ac.get("/fs-sync/tick/nope")).status_code

    assert _drive(scenario) == 404
    assert len(calls) == 1  # three POSTs, one tick


def test_background_tick_trips_and_keeps_the_valve_latch(monkeypatch):
    async def fake_run_tick(db, lease, **kw):
        res = {"blocked": True, "valve_tripped": True, "reason": "guard 2 tripped"}
        await kw["on_valve_trip"](res)  # real run_tick calls this inside its lease
        return res

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    async def scenario(ac, ctx):
        await ac.post("/fs-sync/run", json={"wait": False, "request_id": "v1"})
        done = await _wait_done(ac, "v1")
        assert done["result"]["valve_tripped"] is True
        assert await ctx.state.kv.get(routes_mod.FS_SYNC_VALVE_KV_NAME) == {"reason": "guard 2 tripped"}

    _drive(scenario)


def test_latched_valve_is_passed_to_background_tick_and_never_cleared(monkeypatch):
    seen = {}

    async def fake_run_tick(db, lease, **kw):
        seen.update(kw)
        seen["valve_latched"] = await kw["valve_latched"]()  # resolved inside the lease
        res = {"blocked": True, "valve_tripped": True, "reason": "still latched"}
        await kw["on_valve_trip"](res)
        return res

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    async def scenario(ac, ctx):
        await ctx.state.kv.put(routes_mod.FS_SYNC_VALVE_KV_NAME, {"reason": "old"}, ttl=60)
        await ac.post("/fs-sync/run", json={"wait": False, "request_id": "v2"})
        await _wait_done(ac, "v2")
        assert await ctx.state.kv.get(routes_mod.FS_SYNC_VALVE_KV_NAME) is not None

    _drive(scenario)
    assert seen["valve_latched"] is True


def test_background_tick_exception_is_recorded(monkeypatch):
    async def boom(db, lease, **kw):
        raise RuntimeError("db gone")

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", boom)

    async def scenario(ac, ctx):
        await ac.post("/fs-sync/run", json={"wait": False, "request_id": "e1"})
        return await _wait_done(ac, "e1")

    body = _drive(scenario)
    assert body["status"] == "error" and "db gone" in body["error"]


def test_default_post_is_still_synchronous(monkeypatch):
    async def fake_run_tick(db, lease, **kw):
        return {"blocked": False, "created": 2}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    async def scenario(ac, ctx):
        return (await ac.post("/fs-sync/run")).json()

    assert _drive(scenario) == {"blocked": False, "created": 2}


def test_invalid_request_id_is_a_400_not_a_kv_error(monkeypatch):
    async def scenario(ac, ctx):
        r = await ac.post("/fs-sync/run", json={"wait": False, "request_id": "Bad:ID"})
        return r.status_code

    assert _drive(scenario) == 400


def test_concurrent_retries_with_a_yielding_kv_start_one_tick(monkeypatch):
    calls = []

    async def fake_run_tick(db, lease, **kw):
        calls.append(1)
        await asyncio.sleep(0.05)
        return {"blocked": False}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    async def scenario(ac, ctx):
        rs = await asyncio.gather(*[
            ac.post("/fs-sync/run", json={"wait": False, "request_id": "c1"}) for _ in range(4)])
        assert sorted(r.json()["attached"] for r in rs) == [False, True, True, True]
        await _wait_done(ac, "c1")

    _drive(scenario, kv=_FakeKv(yield_on_get=True))
    assert len(calls) == 1


def test_other_worker_poll_and_retry_attach_to_the_running_tick(monkeypatch):
    """Worker A runs the tick; worker B (own task registry, shared KV+lease)
    must see it running on poll and attach, not 404 or start a second one."""
    calls = []
    gate = {}

    async def fake_run_tick(db, lease, **kw):
        calls.append(1)
        await gate["ev"].wait()
        return {"blocked": False, "created": 1}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)
    kv, shared = _FakeKv(), {}

    async def main():
        gate["ev"] = asyncio.Event()
        app_a, _ = _make_app(kv=kv, lease_shared=shared)
        app_b, _ = _make_app(kv=kv, lease_shared=shared)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app_a), base_url="http://t") as a, \
                httpx.AsyncClient(transport=httpx.ASGITransport(app=app_b), base_url="http://t") as b:
            await a.post("/fs-sync/run", json={"wait": False, "request_id": "w1"})
            await asyncio.sleep(0.01)
            held = dict(routes_mod._tick_tasks)
            routes_mod._tick_tasks.clear()  # B has its own (empty) registry
            poll = await b.get("/fs-sync/tick/w1")
            assert poll.json()["status"] == "running"
            retry = (await b.post("/fs-sync/run", json={"wait": False, "request_id": "w1"})).json()
            assert retry["attached"] is True and retry["status"] == "running"
            other = (await b.post("/fs-sync/run", json={"wait": False, "request_id": "w2"})).json()
            assert other["result"]["blocked"] is True  # overlap, still refused
            routes_mod._tick_tasks.update(held)
            gate["ev"].set()
            await _wait_done(a, "w1")

    asyncio.new_event_loop().run_until_complete(main())
    assert len(calls) == 1


def test_abandoned_running_record_is_reported_and_restartable(monkeypatch):
    async def fake_run_tick(db, lease, **kw):
        return {"blocked": False, "created": 1}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)
    kv = _FakeKv()
    kv._store["fs_sync_tick_dead"] = {"tick_id": "dead", "status": "running"}

    async def scenario(ac, ctx):
        assert (await ac.get("/fs-sync/tick/dead")).json()["status"] == "abandoned"
        again = (await ac.post("/fs-sync/run", json={"wait": False, "request_id": "dead"})).json()
        assert again["attached"] is False
        return (await _wait_done(ac, "dead"))["status"]

    assert _drive(scenario, kv=kv) == "done"


def test_dropped_kv_write_does_not_lose_the_result(monkeypatch):
    calls = []

    async def fake_run_tick(db, lease, **kw):
        calls.append(1)
        return {"blocked": False, "created": 5}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    async def scenario(ac, ctx):
        await ac.post("/fs-sync/run", json={"wait": False, "request_id": "d1"})
        done = await _wait_done(ac, "d1")
        assert done["status"] == "done" and done["result"]["created"] == 5
        retry = (await ac.post("/fs-sync/run", json={"wait": False, "request_id": "d1"})).json()
        assert retry["status"] == "done"

    _drive(scenario, kv=_FakeKv(drop_puts=True))
    assert len(calls) == 1  # never replayed


# ---------------------------------------------------------------- CLI


class _FakeLocalClient:
    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def request(self, method, path, body=None, timeout=30.0):
        self.calls.append((method, path, body))
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    @staticmethod
    def describe_error(exc):
        return f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    clock = {"t": 0.0}
    sleeps = []
    monkeypatch.setattr(cmd, "_sleep", lambda s: (sleeps.append(s), clock.__setitem__("t", clock["t"] + s)))
    monkeypatch.setattr(cmd, "_now", lambda: clock["t"])
    return sleeps


def test_timeout_then_recovery_reuses_request_id_and_exits_0(_fast, capsys):
    fc = _FakeLocalClient([
        httpx.ReadTimeout(""),
        (200, {"tick_id": "x", "status": "running", "attached": True}),
        (200, {"tick_id": "x", "status": "done", "result": {"blocked": False, "created": 1}}),
    ])
    assert cmd._run_tick({}, fc) == 0
    ids = {c[2]["request_id"] for c in fc.calls if c[0] == "POST"}
    assert len(ids) == 1 and fc.calls[0][2]["wait"] is False
    assert _fast[0] == 2  # first backoff


def test_exhaustion_exits_75_with_attempts_elapsed_cause_no_traceback(_fast, capsys):
    fc = _FakeLocalClient([httpx.ConnectError("refused")] * 4)
    assert cmd._run_tick({}, fc) == 75
    err = capsys.readouterr().err
    assert "attempts=4" in err and "elapsed=14s" in err and "ConnectError: refused" in err
    assert "Traceback" not in err
    assert _fast == [2, 4, 8]


def test_blocked_valve_keeps_exit_1(capsys):
    fc = _FakeLocalClient([
        (200, {"tick_id": "x", "status": "running"}),
        (200, {"tick_id": "x", "status": "done", "result": {"blocked": True, "valve_tripped": True, "reason": "guard"}}),
    ])
    assert cmd._run_tick({}, fc) == 1
    assert "blocked: guard" in capsys.readouterr().err


def test_old_server_inline_result_is_read_as_result(capsys):
    fc = _FakeLocalClient([(200, {"blocked": False, "created": 3})])
    assert cmd._run_tick({}, fc) == 0


def test_lost_tick_record_is_indeterminate_not_replayed(capsys):
    fc = _FakeLocalClient([
        (200, {"tick_id": "x", "status": "running"}),
        (404, {"detail": "unknown tick_id"}),
    ])
    assert cmd._run_tick({}, fc) == 75
    assert [c[0] for c in fc.calls] == ["POST", "GET"]  # no second POST
    assert "not replayed" in capsys.readouterr().err


def test_abandoned_tick_restarts_with_same_request_id(_fast):
    fc = _FakeLocalClient([
        (200, {"tick_id": "x", "status": "running"}),
        (200, {"tick_id": "x", "status": "abandoned"}),
        (200, {"tick_id": "x", "status": "running", "attached": False}),
        (200, {"tick_id": "x", "status": "done", "result": {"blocked": False}}),
    ])
    assert cmd._run_tick({}, fc) == 0
    assert len({c[2]["request_id"] for c in fc.calls if c[0] == "POST"}) == 1


def test_http_error_is_exit_1_not_retried(capsys):
    fc = _FakeLocalClient([(500, "boom")])
    assert cmd._run_tick({}, fc) == 1
    assert len(fc.calls) == 1
