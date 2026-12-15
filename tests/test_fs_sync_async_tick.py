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


class _FakeKv:
    def __init__(self):
        self._store = {}

    async def put(self, name, value, ttl):
        assert ttl and ttl > 0
        self._store[name] = value

    async def get(self, name):
        return self._store.get(name)

    async def delete(self, name):
        self._store.pop(name, None)


def _make_app():
    ctx = SimpleNamespace(
        secrets=SimpleNamespace(read=lambda k: ""), config={},
        state=SimpleNamespace(kv=_FakeKv(), lease=object()), db=object(),
    )
    client.configure(lambda: client.DEFAULT_BASE_URL, lambda: "")
    app = routes_mod.build_routes(ctx)
    app.dependency_overrides[routes_mod._require_identity] = lambda: None
    return app, ctx


def _drive(coro_fn):
    async def main():
        app, ctx = _make_app()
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
        return {"blocked": True, "valve_tripped": True, "reason": "guard 2 tripped"}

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
        return {"blocked": True, "valve_tripped": True, "reason": "still latched"}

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


def test_http_error_is_exit_1_not_retried(capsys):
    fc = _FakeLocalClient([(500, "boom")])
    assert cmd._run_tick({}, fc) == 1
    assert len(fc.calls) == 1
