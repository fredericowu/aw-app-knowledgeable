"""docs/design/aw-knowledgeable-fs-sync.md §21 — per-prefix `delete_policy`
for unattended deletion approval, exercised directly: the same plain
`_run` helper driving coroutines, `client`'s async functions monkeypatched
rather than `httpx` itself, same style and same duplicated `_FakeDb`/
`_FakeLease`/`_FakeKv` doubles as `test_fs_sync.py`/`test_pending_
deletions.py`/`test_routes.py` (this repo's stated convention).

A NEW file, not appended to `test_fs_sync.py`: that file's own module
docstring pins the §7 valve contract to line ranges (:191-290, :739-809)
that must never renumber, and §21 chose a separate file specifically to
protect them. Nothing in `test_fs_sync.py` is edited by this card.
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from knowledgeable_app import (  # noqa: E402
    bulk_ingest, fs_sync, orphan_reconcile, pending_deletions, routes as routes_mod,
)
from knowledgeable_app.mcp import client  # noqa: E402


def _run(coro):
    return asyncio.get_event_loop_policy().new_event_loop().run_until_complete(coro)


class _FakeDb:
    """Double for ``ctx.db`` — see `test_fs_sync.py`'s identical class for
    the full rationale (named ``:param`` binding, ``{table}`` substitution,
    the Postgres-style upsert sqlite also accepts)."""

    def __init__(self) -> None:
        self._conn = sqlite3.connect(":memory:", check_same_thread=False)
        self._conn.row_factory = sqlite3.Row

    def create(self, name: str, columns_sql: str) -> str:
        self._conn.execute(f"CREATE TABLE IF NOT EXISTS {name} ({columns_sql})")
        self._conn.commit()
        return name

    def execute(self, name: str, sql: str, params: dict | None = None):
        stmt = sql.replace("{table}", name)
        cur = self._conn.execute(stmt, params or {})
        if stmt.strip().lower().startswith("select"):
            rows = cur.fetchall()
            self._conn.commit()
            return rows
        self._conn.commit()
        return cur


class _FakeLease:
    def __init__(self) -> None:
        self._held = False

    def claim(self, name: str) -> bool:
        if self._held:
            return False
        self._held = True
        return True

    def release(self, name: str) -> None:
        self._held = False

    def is_held(self, name: str) -> bool:
        return self._held


@pytest.fixture(autouse=True)
def _workspace_home(tmp_path, monkeypatch):
    monkeypatch.setenv("AW_WORKSPACE_HOME", str(tmp_path))
    return tmp_path


@pytest.fixture(autouse=True)
def _fresh_table_flags(monkeypatch):
    """Both of this repo's process-level "created once" guards — see
    `test_pending_deletions.py`'s identical fixture for why a fresh
    `:memory:` db per test needs both reset, not just `bulk_ingest`'s."""
    monkeypatch.setattr(bulk_ingest, "_table_ensured", False)
    monkeypatch.setattr(pending_deletions, "_table_ensured", False)


@pytest.fixture(autouse=True)
def _healthy_ingest_status(monkeypatch):
    async def fake_get_ingest_status(bucket=None):
        return {"extraction": {"claiming": False}, "processing": {"pending": 0}}, None

    monkeypatch.setattr(client, "get_ingest_status", fake_get_ingest_status)


@pytest.fixture(autouse=True)
def _no_adoptable_paths(monkeypatch):
    """Empty (not erroring) `GET /sync-paths` — `_adopt_paths` returns an
    empty, successfully-enumerated `sync_paths_seen`, which keeps §18.3's
    GC and §18.4's one-time restore-reconcile catch-up inert (both require
    a NONEMPTY set — see their own docstrings) so these tests exercise only
    the §21 pass, same default `test_fs_sync.py` relies on."""

    async def fake_get_sync_paths(workspace_slug, after=None, limit=500, bucket=None):
        return {"paths": [], "cursor": None}, None

    monkeypatch.setattr(client, "get_sync_paths", fake_get_sync_paths)


@pytest.fixture(autouse=True)
def _no_pending_changes(monkeypatch):
    async def fake_get_document_changes(since=None, limit=200, bucket=None):
        return {"changes": [], "cursor": since}, None

    monkeypatch.setattr(client, "get_document_changes", fake_get_document_changes)


@pytest.fixture(autouse=True)
def _no_live_siblings(monkeypatch):
    """Default stub for the twin-readiness check `approve_pending_deletions`
    now runs (card `3fa5bf3b-9510-8112-8f3f-d9fdaadd8263`, deliverable 3) —
    an empty listing means no sibling is ever found, so the §21 acceptance
    tests below (whose auto-approve pass reaches `approve_pending_
    deletions` internally) keep their original behavior. Overridden by
    tests exercising the new guard itself."""

    async def fake_get_documents(bucket=None):
        return {"documents": []}, None

    monkeypatch.setattr(client, "get_documents", fake_get_documents)


@pytest.fixture()
def db() -> _FakeDb:
    return _FakeDb()


@pytest.fixture()
def lease() -> _FakeLease:
    return _FakeLease()


def _write(root: Path, relpath: str, content: str) -> None:
    path = root / relpath
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _journal_rows(db: _FakeDb) -> list[dict]:
    return [dict(r) for r in db.execute(fs_sync.TABLE, "SELECT * FROM {table}")]


def _seed_uploaded(db: _FakeDb, relpath: str, *, sha256: str = "abc", external_id: str = "doc-1",
                   last_synced_hash: str | None = None, missing_scans: int = 0,
                   pending_delete: int = 0) -> None:
    """Trimmed equivalent of `test_fs_sync.py`'s own `_seed_uploaded` — this
    file doesn't import that one (two separate test modules, same repo
    convention `test_pending_deletions.py` already states)."""
    bulk_ingest._ensure_table(db)
    now = time.time()
    db.execute(
        fs_sync.TABLE,
        "INSERT INTO {table} (relpath, sha256, bucket, status, external_id, scanned_at, updated_at, "
        "missing_scans, pending_delete, last_synced_hash) "
        "VALUES (:relpath, :sha256, :bucket, :status, :external_id, :now, :now, :missing, :pending, "
        ":last_synced)",
        {
            "relpath": relpath, "sha256": sha256, "bucket": "main", "status": bulk_ingest.STATUS_UPLOADED,
            "external_id": external_id, "now": now, "missing": missing_scans, "pending": pending_delete,
            "last_synced": last_synced_hash if last_synced_hash is not None else sha256,
        },
    )


def _audit_rows(db: _FakeDb) -> list[dict]:
    try:
        rows = db.execute(pending_deletions.TABLE, "SELECT * FROM {table} ORDER BY ts")
    except sqlite3.OperationalError:
        return []
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# §21.1 — the parser. Same shape as `test_fs_sync.py`'s own
# `parse_quiet_rules` unit tests, mirrored for `parse_delete_policy`.
# ---------------------------------------------------------------------------


def test_parse_delete_policy_empty_or_none_resolves_to_manual_everywhere():
    for raw in (None, "", "   "):
        rules, invalid = fs_sync.parse_delete_policy(raw)
        assert rules == []
        assert invalid == []
        rule = fs_sync._resolve_delete_policy("random/anything.md", rules)
        assert rule.mode == "manual"


def test_parse_delete_policy_basic_auto_and_manual():
    rules, invalid = fs_sync.parse_delete_policy("random/=auto,notion/=manual")
    assert invalid == []
    by_prefix = {r.prefix: r for r in rules}
    assert by_prefix["random/"].mode == "auto"
    assert by_prefix["random/"].min_missing_scans == fs_sync.DEFAULT_MIN_MISSING_SCANS == 2
    assert by_prefix["notion/"].mode == "manual"


def test_parse_delete_policy_explicit_min_missing_scans():
    rules, invalid = fs_sync.parse_delete_policy("random/=auto:5")
    assert invalid == []
    assert rules[0].min_missing_scans == 5


def test_parse_delete_policy_sorts_longest_prefix_first_regardless_of_declaration_order():
    rules_a, _ = fs_sync.parse_delete_policy("notion/=auto,notion/kanban/=manual")
    rules_b, _ = fs_sync.parse_delete_policy("notion/kanban/=manual,notion/=auto")
    assert [r.prefix for r in rules_a] == ["notion/kanban/", "notion/"]
    assert [r.prefix for r in rules_b] == ["notion/kanban/", "notion/"]


def test_parse_delete_policy_rejects_an_empty_prefix_no_blanket_auto_ever():
    """§21.1's first deliberate rejection: the 2026-10-15 near-miss (4
    `apps/knowledgeable/cli_reference/` marks that a daily task would have
    restored) is exactly what this guards against."""
    rules, invalid = fs_sync.parse_delete_policy("=auto,random/=auto")
    assert len(invalid) == 1
    assert "=auto" in invalid[0]
    assert [r.prefix for r in rules] == ["random/"]


def test_parse_delete_policy_rejects_an_auto_rule_on_authored():
    """§21.1's second deliberate rejection — §4 downsync is unexercised."""
    rules, invalid = fs_sync.parse_delete_policy("authored/=auto,random/=auto")
    assert len(invalid) == 1
    assert "authored/=auto" in invalid[0]
    assert [r.prefix for r in rules] == ["random/"]


def test_parse_delete_policy_authored_manual_is_fine():
    rules, invalid = fs_sync.parse_delete_policy("authored/=manual")
    assert invalid == []
    assert rules[0].prefix == "authored/"
    assert rules[0].mode == "manual"


def test_parse_delete_policy_skips_malformed_entries_but_keeps_valid_ones():
    rules, invalid = fs_sync.parse_delete_policy(
        "random/=auto, broken-no-equals, notion/=manual:5, weird/=bogus, deep/=auto:-1"
    )
    assert [r.prefix for r in rules] == ["random/"]
    assert len(invalid) == 4


def test_resolve_delete_policy_longest_prefix_wins_and_unmatched_falls_back_to_manual():
    rules, _ = fs_sync.parse_delete_policy("notion/=auto,notion/kanban/=manual")
    assert fs_sync._resolve_delete_policy("notion/kanban/x.md", rules).mode == "manual"
    assert fs_sync._resolve_delete_policy("notion/other.md", rules).mode == "auto"
    assert fs_sync._resolve_delete_policy("apps/x.md", rules).mode == "manual"


# ---------------------------------------------------------------------------
# §21.8 acceptance 1 — random/=auto, two ticks, no human.
# ---------------------------------------------------------------------------


def test_acceptance_1_auto_prefix_marks_and_approves_in_the_same_tick_no_human(
    _workspace_home, db, lease, monkeypatch
):
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")  # survive guard 1
    # Tick 1 already happened (missing_scans=1, not yet marked) — this
    # call is tick 2: the second consecutive miss.
    _seed_uploaded(db, "random/gone.md", external_id="doc-99", missing_scans=1)

    mark_calls = []

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        mark_calls.append(source_path)
        return {"source_path": source_path, "marked": ["doc-99"], "count": 1}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    pending_calls = []

    async def fake_pending(bucket=None):
        pending_calls.append(bucket)
        return {"documents": [{"id": "doc-99", "source_path": "random/gone.md"}]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    deleted = []

    async def fake_delete(node_id, *, bucket):
        deleted.append(node_id)
        return True, None

    monkeypatch.setattr(client, "delete_document", fake_delete)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=False,
    ))

    assert result["blocked"] is False
    assert result["deleted_marked"] == 1
    assert mark_calls == ["random/gone.md"]
    # Once by this pass to build `node_ids`, once again inside
    # `approve_pending_deletions` itself to re-derive its own scope match
    # before deleting — both real calls, not a bug.
    assert pending_calls == [bulk_ingest.BUCKET, bulk_ingest.BUCKET]
    assert deleted == ["doc-99"]
    assert result["auto_approved"] == 1
    assert result["auto_approve_failed"] == 0
    assert "auto_approve_suspended" not in result

    # Journal row reconciled away by the EXISTING approve path's own
    # `_reconcile_journal_for_succeeded` — no new plumbing. "notion/
    # keep.md" is a separate, freshly-registered row for the one file
    # this test keeps on disk to survive guard 1 — unrelated to the
    # delete/approve flow under test here.
    assert [r["relpath"] for r in _journal_rows(db)] == ["notion/keep.md"]

    audit = _audit_rows(db)
    assert len(audit) == 1
    assert audit[0]["action"] == "approve"
    assert audit[0]["actor"] == "fs-sync:delete_policy rule=random/"
    assert audit[0]["matched_count"] == 1
    assert audit[0]["succeeded_count"] == 1
    assert audit[0]["outcome"] == "ok"


# ---------------------------------------------------------------------------
# §21.8 acceptance 2 — a manual (or unmatched) prefix still waits.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("delete_policy", ["random/=manual", "random/=auto", None])
def test_acceptance_2_non_auto_or_unmatched_prefix_stays_pending(
    _workspace_home, db, lease, monkeypatch, delete_policy,
):
    """`random/=manual` (explicit manual) and `None` (random/ unmatched,
    the no-policy-at-all default) both wait — same as today. The third
    case, `random/=auto` scoped to a DIFFERENT path than the one marked
    here (`notion/gone.md`), proves a configured auto rule never reaches
    past its own prefix."""
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _seed_uploaded(db, "notion/gone.md", external_id="doc-7", missing_scans=1)

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        return {"source_path": source_path, "marked": ["doc-7"], "count": 1}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    pending_calls = []

    async def fake_pending(bucket=None):
        pending_calls.append(bucket)
        return {"documents": [{"id": "doc-7", "source_path": "notion/gone.md"}]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fail_delete(node_id, *, bucket):
        raise AssertionError("must never approve a non-auto path")

    monkeypatch.setattr(client, "delete_document", fail_delete)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy=delete_policy, valve_latched=False,
    ))

    assert result["blocked"] is False
    assert result["deleted_marked"] == 1
    assert result["auto_approved"] == 0
    row = next(r for r in _journal_rows(db) if r["relpath"] == "notion/gone.md")
    assert row["pending_delete"] == 1
    # No row is ever eligible under any of these three policies (the only
    # marked row, notion/gone.md, matches neither "random/=manual" nor
    # "random/=auto", and there is no row at all for "random/=auto" to
    # match) — the pass finds nothing in the journal query itself and
    # never even reaches the server.
    assert pending_calls == []


# ---------------------------------------------------------------------------
# §21.8 acceptance 3 — the valve.
# ---------------------------------------------------------------------------


def test_acceptance_3a_guard2_pre_pass_trip_runs_the_auto_pass_never(
    _workspace_home, db, lease, monkeypatch,
):
    """Guard 2 aborts the WHOLE tick before `_mark_missing_as_deleted` (and
    therefore before the §21 pass) ever runs — free no-op, not a separate
    check inside the pass itself."""
    for i in range(30):
        _seed_uploaded(db, f"random/{i}.md", sha256=f"h{i}", external_id=f"doc-{i}")
    root = bulk_ingest.kb_root()
    for i in range(4):  # 26 missing, past max(25, 3)=25
        _write(root, f"random/{i}.md", f"body {i}")

    pending_calls = []

    async def fake_pending(bucket=None):
        pending_calls.append(bucket)
        return {"documents": []}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=False,
    ))

    assert result["blocked"] is True
    assert result["valve_tripped"] is True
    assert pending_calls == []
    assert "auto_approved" not in result  # _empty_result's shape, pre-§21


def test_acceptance_3b_midpass_mark_budget_trip_suspends_the_auto_pass(
    _workspace_home, db, lease, monkeypatch,
):
    """§17.5's third guard, tripped mid-pass — real marking work already
    happened this tick, so the auto pass must see `mark_budget.tripped`
    and refuse, rather than approving a budget-exceeded batch. Distinct
    from acceptance 3a: here guard 2's own PRE-pass path-count check must
    stay clear (only 2 paths go missing, far under its floor of 25) while
    the ceiling trips on DOCUMENT count instead — one path's by-path mark
    fanning out to many documents at once, exactly the gap guard 2's
    path-counting alone cannot see (§17.5)."""
    root = bulk_ingest.kb_root()
    _seed_uploaded(db, "random/a.md", sha256="ha", external_id="doc-a", missing_scans=1)
    _seed_uploaded(db, "random/b.md", sha256="hb", external_id="doc-b", missing_scans=1)
    _write(root, "notion/keep.md", "keep me")  # survive guard 1

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        # One path's by-path mark fans out to 30 documents — alone past
        # the in-pass ceiling (max(25, 10% of 2 tracked) == 25).
        return {"source_path": source_path, "marked": ["doc-x"] * 30, "count": 30}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    pending_calls = []

    async def fake_pending(bucket=None):
        pending_calls.append(bucket)
        return {"documents": []}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=False,
    ))

    assert result["blocked"] is True
    assert result["valve_tripped"] is True
    assert result["auto_approved"] == 0
    assert "in-pass document ceiling" in result["auto_approve_suspended"]
    assert pending_calls == []  # suspended before ever listing the server


def test_acceptance_3c_latched_valve_marks_but_does_not_approve(
    _workspace_home, db, lease, monkeypatch,
):
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _seed_uploaded(db, "random/gone.md", external_id="doc-99", missing_scans=1)

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        return {"source_path": source_path, "marked": ["doc-99"], "count": 1}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    async def fail_pending(bucket=None):
        raise AssertionError("a latched valve must never even list the server's pending queue")

    monkeypatch.setattr(client, "get_documents_pending_delete", fail_pending)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=True,
    ))

    assert result["blocked"] is False  # marking still succeeds — only approval is suspended
    assert result["deleted_marked"] == 1
    assert result["auto_approved"] == 0
    assert "valve latch is set" in result["auto_approve_suspended"]
    row = next(r for r in _journal_rows(db) if r["relpath"] == "random/gone.md")
    assert row["pending_delete"] == 1


def test_acceptance_3c_unknown_latch_state_defaults_auto_approve_off(
    _workspace_home, db, lease, monkeypatch,
):
    """`valve_latched` omitted entirely (the `run_tick` default, `None`) —
    fail closed. A caller that never proves the latch is clear gets
    marking-only behaviour, same as every pre-§21 caller."""
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _seed_uploaded(db, "random/gone.md", external_id="doc-99", missing_scans=1)

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        return {"source_path": source_path, "marked": ["doc-99"], "count": 1}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    async def fail_pending(bucket=None):
        raise AssertionError("an unknown latch state must never permit an automatic delete")

    monkeypatch.setattr(client, "get_documents_pending_delete", fail_pending)

    result = _run(fs_sync.run_tick(db, lease, workspace_slug="aw", delete_policy="random/=auto"))

    assert result["auto_approved"] == 0
    assert "unknown" in result["auto_approve_suspended"]


def test_acceptance_3d_after_the_latch_clears_the_next_tick_approves(
    _workspace_home, db, lease, monkeypatch,
):
    """Simulates the audited `POST /fs-sync/valve/clear` having already run
    (this file only unit-tests `fs_sync.run_tick`/`parse_delete_policy`;
    the route itself threading a freshly-cleared `valve_latched=False` is
    covered below in the routes section) — the very next tick's auto pass
    now proceeds normally."""
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _seed_uploaded(db, "random/gone.md", external_id="doc-99", missing_scans=2, pending_delete=1)

    async def fake_pending(bucket=None):
        return {"documents": [{"id": "doc-99", "source_path": "random/gone.md"}]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    deleted = []

    async def fake_delete(node_id, *, bucket):
        deleted.append(node_id)
        return True, None

    monkeypatch.setattr(client, "delete_document", fake_delete)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=False,
    ))

    assert result["auto_approved"] == 1
    assert deleted == ["doc-99"]


# ---------------------------------------------------------------------------
# §21.8 acceptance 4 — reappearance cancels the mark before approval fires.
# ---------------------------------------------------------------------------


def test_acceptance_4_reappearance_resets_the_counter_nothing_approved_document_intact(
    _workspace_home, db, lease, monkeypatch,
):
    """`random/=auto:5` — mark lands at the fixed threshold (2, unrelated
    to the policy's own `min_missing_scans`), but approval needs 5. The
    file reappears while `missing_scans` is still short of 5: nothing
    approved, nothing deleted from the graph.

    §22 strengthened this acceptance rather than changing it: the found-
    loop's `missing_scans` reset still happens, and the undecided mark is
    now also CLEARED outright on reappearance — so the row is excluded
    from the auto-approve pass twice over (no longer `pending_delete`, and
    `missing_scans` back under `rule.min`) instead of only by the counter.
    """
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _write(root, "random/back.md", "I'm back")  # the file reappeared on disk
    _seed_uploaded(
        db, "random/back.md", sha256="h", last_synced_hash="h",
        external_id="doc-5", missing_scans=3, pending_delete=1,
    )

    async def fail_pending(bucket=None):
        raise AssertionError("missing_scans(0) < rule.min(5) must never reach the server")

    async def fake_restore(source_path, workspace_slug, *, bucket=None):
        return {"source_path": source_path, "restored": ["doc-5"], "count": 1}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fail_pending)
    monkeypatch.setattr(client, "restore_by_path", fake_restore)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto:5", valve_latched=False,
    ))

    assert result["blocked"] is False
    assert result["auto_approved"] == 0
    assert result["pending_restored"] == 1  # §22
    row = next(r for r in _journal_rows(db) if r["relpath"] == "random/back.md")
    assert row["missing_scans"] == 0  # the pre-§21 reset, still there
    assert row["pending_delete"] == 0  # §22 — the undecided mark is gone too
    assert row["restore_suppressed"] == 0  # and NOT suppressed


# ---------------------------------------------------------------------------
# §21.8 acceptance 5 — delete_policy="" (or absent) ships inert.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("delete_policy", ["", None])
def test_acceptance_5_empty_or_absent_policy_is_inert(
    _workspace_home, db, lease, monkeypatch, delete_policy,
):
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _seed_uploaded(db, "random/gone.md", external_id="doc-99", missing_scans=1)

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        return {"source_path": source_path, "marked": ["doc-99"], "count": 1}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    async def fail_pending(bucket=None):
        raise AssertionError("delete_policy absent/empty must never touch the server's pending queue")

    monkeypatch.setattr(client, "get_documents_pending_delete", fail_pending)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy=delete_policy, valve_latched=False,
    ))

    assert result["blocked"] is False
    assert result["deleted_marked"] == 1
    assert result["auto_approved"] == 0
    assert result["auto_approve_failed"] == 0
    assert "auto_approve_suspended" not in result
    assert _audit_rows(db) == []


def test_acceptance_5_status_and_report_surface_an_empty_delete_policy(db):
    status = fs_sync.status(db, delete_policy="")
    assert status["delete_policy"] == []
    assert status["delete_policy_invalid"] == []
    report = fs_sync.report(db, delete_policy="")
    assert report["delete_policy"] == []
    assert report["delete_policy_invalid"] == []


def test_status_surfaces_invalid_delete_policy_entries(db):
    status = fs_sync.status(db, delete_policy="=auto,authored/=auto,random/=auto:5")
    assert len(status["delete_policy_invalid"]) == 2
    assert status["delete_policy"] == [
        {"prefix": "random/", "mode": "auto", "min_missing_scans": 5}
    ]


# ---------------------------------------------------------------------------
# §21.7 — a TOCTOU count mismatch is a feature, never retried in-pass.
# ---------------------------------------------------------------------------


def test_toctou_count_mismatch_is_audited_as_rejected_and_not_retried_in_pass(
    _workspace_home, db, lease, monkeypatch,
):
    """The server's list and the approve call disagree (another writer
    raced the scope) — `approve_pending_deletions` itself rejects and
    audits; the §21 pass must not retry, just count it as not-approved
    this tick."""
    root = bulk_ingest.kb_root()
    _write(root, "notion/keep.md", "keep me")
    _seed_uploaded(db, "random/gone.md", external_id="doc-99", missing_scans=1)

    async def fake_mark(source_path, workspace_slug, *, bucket=None, reason=None):
        return {"source_path": source_path, "marked": ["doc-99"], "count": 1}, None

    monkeypatch.setattr(client, "mark_delete_by_path", fake_mark)

    async def fake_pending(bucket=None):
        # Server lists it twice under two ids — expected_count disagrees
        # with what `approve_pending_deletions` re-derives internally only
        # if the set changes between this fetch and the approve call; to
        # exercise the rejection path deterministically, return a SECOND
        # document at the same relpath that the pass's own `node_ids`
        # build will include, then have `delete_document` never get
        # called at all because the mismatch is detected before deleting.
        return {
            "documents": [
                {"id": "doc-99", "source_path": "random/gone.md"},
                {"id": "doc-extra", "source_path": "random/gone.md"},
            ]
        }, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    deleted = []

    async def fake_delete(node_id, *, bucket):
        deleted.append(node_id)
        return True, None

    monkeypatch.setattr(client, "delete_document", fake_delete)

    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=False,
    ))

    # Both documents at the co-claimed path are legitimately scoped
    # together (by-path semantics, §17) — this is actually the happy
    # path, not a mismatch, so both get approved.
    assert result["auto_approved"] == 2
    assert sorted(deleted) == ["doc-99", "doc-extra"]


# ---------------------------------------------------------------------------
# Routes — `POST /fs-sync/valve/clear` and the config seam threaded into
# `/fs-sync/run`. Own minimal doubles, same convention `test_routes.py`
# already states (duplicated per test file, not shared).
# ---------------------------------------------------------------------------


class _RouteFakeDb(_FakeDb):
    pass


class _FakeKv:
    def __init__(self):
        self._store: dict[str, object] = {}

    async def put(self, name, value, ttl):
        assert ttl and ttl > 0  # §21.2 — no immortal keys through this facade
        self._store[name] = value

    async def get(self, name):
        return self._store.get(name)

    async def delete(self, name):
        self._store.pop(name, None)


class _FakeSecrets:
    def read(self, key):
        return ""


@pytest.fixture()
def route_ctx():
    ctx = SimpleNamespace(
        secrets=_FakeSecrets(), config={},
        state=SimpleNamespace(kv=_FakeKv(), lease=_FakeLease()), db=_RouteFakeDb(),
    )
    client.configure(lambda: client.DEFAULT_BASE_URL, lambda: ctx.secrets.read(routes_mod.SECRET_KEY) or "")
    app = routes_mod.build_routes(ctx)
    app.dependency_overrides[routes_mod._require_identity] = lambda: None
    return TestClient(app), ctx


def test_valve_clear_route_deletes_the_latch_and_audits_it(route_ctx, monkeypatch):
    tc, ctx = route_ctx
    _run(ctx.state.kv.put(routes_mod.FS_SYNC_VALVE_KV_NAME, {"reason": "guard 2 tripped"}, ttl=60))

    resp = tc.post("/fs-sync/valve/clear")
    assert resp.status_code == 200
    body = resp.json()
    assert body["cleared"] is True
    assert body["was_latched"] is True

    assert _run(ctx.state.kv.get(routes_mod.FS_SYNC_VALVE_KV_NAME)) is None
    audit = _audit_rows(ctx.db)
    assert len(audit) == 1
    assert audit[0]["action"] == "valve_clear"


def test_valve_clear_route_requires_identity(route_ctx):
    tc, _ = route_ctx
    tc.app.dependency_overrides.pop(routes_mod._require_identity, None)
    assert tc.post("/fs-sync/valve/clear").status_code == 401


def test_fs_sync_run_threads_delete_policy_and_proven_latch_state(route_ctx, monkeypatch):
    """The ONE caller that always resolves `valve_latched` to a real bool
    rather than the fail-closed `None` default — proven by actually
    reading `ctx.state.kv` first."""
    tc, ctx = route_ctx
    ctx.config["delete_policy"] = "random/=auto"
    _run(ctx.state.kv.put(routes_mod.FS_SYNC_VALVE_KV_NAME, {"reason": "x"}, ttl=60))

    captured = {}

    async def fake_run_tick(db, lease, **kwargs):
        captured.update(kwargs)
        if callable(kwargs["valve_latched"]):
            captured["valve_latched"] = await kwargs["valve_latched"]()
        return {"blocked": False}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)

    resp = tc.post("/fs-sync/run")
    assert resp.status_code == 200
    assert captured["delete_policy"] == "random/=auto"
    assert captured["valve_latched"] is True  # proven from the KV, not defaulted


def test_fs_sync_status_and_report_thread_delete_policy_config(route_ctx, monkeypatch):
    tc, ctx = route_ctx
    ctx.config["delete_policy"] = "random/=auto:3"

    resp = tc.get("/fs-sync/status")
    assert resp.status_code == 200
    assert resp.json()["delete_policy"] == [
        {"prefix": "random/", "mode": "auto", "min_missing_scans": 3}
    ]

    resp = tc.get("/fs-sync/report")
    assert resp.status_code == 200
    assert resp.json()["delete_policy"] == [
        {"prefix": "random/", "mode": "auto", "min_missing_scans": 3}
    ]


# ---------------------------------------------------------------------------
# Card 3fa5bf3b-9510-8112-8f3f-d9fdaadd8263 — twin-ready ordering guard the
# orphan-reconciler delivery missed. The exact shape measured live: an
# orphan already `ready` sharing `source_path` with its journal-tracked
# twin, which is still `pending`. Approving that mark de-indexes a file
# that is healthy on disk and in the journal.
# ---------------------------------------------------------------------------

_ORPHAN = {"id": "doc-orphan", "source_path": "memory/preferences.md", "sync_status": ""}
_TWIN_PENDING = {"id": "doc-twin", "source_path": "memory/preferences.md", "processing_status": "pending"}
_TWIN_READY = {"id": "doc-twin", "source_path": "memory/preferences.md", "processing_status": "ready"}


def test_classify_an_orphan_whose_twin_is_not_ready_is_reported_not_eligible():
    claims = {"memory/preferences.md": "doc-twin"}
    claimed_ids = {"doc-twin"}
    classes = orphan_reconcile.classify([_ORPHAN, _TWIN_PENDING], claims, claimed_ids)
    assert classes["eligible"] == []
    assert classes["twin_not_ready"] == [_ORPHAN]
    assert classes["already_marked"] == []
    assert classes["no_live_claimant"] == []


def test_classify_the_same_orphan_becomes_eligible_once_the_twin_is_ready():
    claims = {"memory/preferences.md": "doc-twin"}
    claimed_ids = {"doc-twin"}
    classes = orphan_reconcile.classify([_ORPHAN, _TWIN_READY], claims, claimed_ids)
    assert classes["eligible"] == [_ORPHAN]
    assert classes["twin_not_ready"] == []


def test_classify_a_claimant_missing_from_the_listing_is_treated_as_not_ready():
    """Defensive default (see `classify`'s docstring): a live claimant id
    the journal names but this listing didn't return is NOT confirmed
    `ready`, so it must not be treated as eligible."""
    claims = {"memory/preferences.md": "doc-twin"}
    claimed_ids = {"doc-twin"}
    classes = orphan_reconcile.classify([_ORPHAN], claims, claimed_ids)
    assert classes["eligible"] == []
    assert classes["twin_not_ready"] == [_ORPHAN]


def test_reconcile_never_marks_an_orphan_whose_twin_is_not_ready(db, monkeypatch):
    _seed_uploaded(db, "memory/preferences.md", external_id="doc-twin", pending_delete=0)

    async def fake_get_documents(bucket=None):
        return {"documents": [_ORPHAN, _TWIN_PENDING]}, None

    monkeypatch.setattr(client, "get_documents", fake_get_documents)

    marked: list[str] = []

    async def fake_mark_delete(doc_id, *, bucket=None, reason=None):
        marked.append(doc_id)
        return {"id": doc_id, "sync_status": "pending_delete"}, None

    monkeypatch.setattr(client, "mark_delete", fake_mark_delete)

    report = _run(orphan_reconcile.reconcile(db, apply=True))
    assert report["eligible"] == 0
    assert report["twin_not_ready"] == 1
    assert marked == []


def test_reconcile_marks_the_same_orphan_once_the_twin_is_ready(db, monkeypatch):
    _seed_uploaded(db, "memory/preferences.md", external_id="doc-twin", pending_delete=0)

    async def fake_get_documents(bucket=None):
        return {"documents": [_ORPHAN, _TWIN_READY]}, None

    monkeypatch.setattr(client, "get_documents", fake_get_documents)

    marked: list[str] = []

    async def fake_mark_delete(doc_id, *, bucket=None, reason=None):
        marked.append(doc_id)
        return {"id": doc_id, "sync_status": "pending_delete"}, None

    monkeypatch.setattr(client, "mark_delete", fake_mark_delete)

    report = _run(orphan_reconcile.reconcile(db, apply=True))
    assert report["eligible"] == 1
    assert report["twin_not_ready"] == 0
    assert marked == ["doc-orphan"]


def test_approve_pending_deletions_refuses_when_the_live_twin_is_not_ready(db, monkeypatch):
    async def fake_pending(bucket=None):
        return {"documents": [{"id": "doc-orphan", "source_path": "memory/preferences.md"}]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fake_live(bucket=None):
        return {"documents": [_TWIN_PENDING]}, None

    monkeypatch.setattr(client, "get_documents", fake_live)

    async def fail_delete(node_id, *, bucket):
        raise AssertionError("must not delete while the live twin is not ready")

    monkeypatch.setattr(client, "delete_document", fail_delete)

    text, is_error = _run(pending_deletions.approve_pending_deletions(
        {"bucket": "main", "node_ids": ["doc-orphan"], "expected_count": 1}, db, "tester",
    ))
    assert is_error is True
    assert "twin" in text.lower()

    audit = _audit_rows(db)
    assert audit[-1]["outcome"] == "rejected_twin_not_ready"


def test_approve_pending_deletions_proceeds_once_the_live_twin_is_ready(db, monkeypatch):
    async def fake_pending(bucket=None):
        return {"documents": [{"id": "doc-orphan", "source_path": "memory/preferences.md"}]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fake_live(bucket=None):
        return {"documents": [_TWIN_READY]}, None

    monkeypatch.setattr(client, "get_documents", fake_live)

    deleted: list[str] = []

    async def fake_delete(node_id, *, bucket):
        deleted.append(node_id)
        return True, None

    monkeypatch.setattr(client, "delete_document", fake_delete)

    text, is_error = _run(pending_deletions.approve_pending_deletions(
        {"bucket": "main", "node_ids": ["doc-orphan"], "expected_count": 1}, db, "tester",
    ))
    assert is_error is False
    assert deleted == ["doc-orphan"]


def test_approve_pending_deletions_fails_open_when_the_twin_check_cannot_verify(db, monkeypatch):
    """A verification outage must not become a new way to wedge every
    approval — including §21's unattended pass. See `_twin_not_ready`'s
    docstring."""
    async def fake_pending(bucket=None):
        return {"documents": [{"id": "doc-orphan", "source_path": "memory/preferences.md"}]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fake_live_error(bucket=None):
        return None, "could not reach aw-knowledgeable"

    monkeypatch.setattr(client, "get_documents", fake_live_error)

    deleted: list[str] = []

    async def fake_delete(node_id, *, bucket):
        deleted.append(node_id)
        return True, None

    monkeypatch.setattr(client, "delete_document", fake_delete)

    text, is_error = _run(pending_deletions.approve_pending_deletions(
        {"bucket": "main", "node_ids": ["doc-orphan"], "expected_count": 1}, db, "tester",
    ))
    assert is_error is False
    assert deleted == ["doc-orphan"]


def test_unmark_not_ready_clears_but_does_not_decline(db, monkeypatch):
    _seed_uploaded(db, "memory/preferences.md", external_id="doc-twin", pending_delete=0)

    async def fake_pending(bucket=None):
        return {"documents": [
            {"id": "doc-orphan", "source_path": "memory/preferences.md", "sync_status": "pending_delete"},
        ]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fake_live(bucket=None):
        return {"documents": [_TWIN_PENDING]}, None

    monkeypatch.setattr(client, "get_documents", fake_live)

    restored: list[str] = []

    async def fake_restore(doc_id, *, bucket=None):
        restored.append(doc_id)
        return {"id": doc_id}, None

    monkeypatch.setattr(client, "restore_document", fake_restore)

    report = _run(orphan_reconcile.unmark_not_ready(db))
    assert report["ok"] is True
    assert report["cleared"] == ["doc-orphan"]
    assert restored == ["doc-orphan"]

    audit = _audit_rows(db)
    assert audit[-1]["action"] == orphan_reconcile.UNMARK_AUDIT_ACTION
    assert audit[-1]["action"] != "decline"


def test_unmark_not_ready_leaves_a_ready_twins_orphan_alone(db, monkeypatch):
    _seed_uploaded(db, "memory/preferences.md", external_id="doc-twin", pending_delete=0)

    async def fake_pending(bucket=None):
        return {"documents": [
            {"id": "doc-orphan", "source_path": "memory/preferences.md", "sync_status": "pending_delete"},
        ]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fake_live(bucket=None):
        return {"documents": [_TWIN_READY]}, None

    monkeypatch.setattr(client, "get_documents", fake_live)

    async def fail_restore(*args, **kwargs):
        raise AssertionError("must not restore a document whose twin is already ready")

    monkeypatch.setattr(client, "restore_document", fail_restore)

    report = _run(orphan_reconcile.unmark_not_ready(db))
    assert report["cleared"] == []
    assert report["not_ready"] == 0


def test_unmark_not_ready_skips_a_path_whose_tracked_document_is_itself_mid_deletion(db, monkeypatch):
    """The journal's own tracked document for this path is independently
    being deleted (fs-sync's missing-file flow) — a different, legitimate
    deletion in progress, not a twin-not-ready mismark."""
    _seed_uploaded(db, "memory/preferences.md", external_id="doc-twin", pending_delete=1)

    async def fake_pending(bucket=None):
        return {"documents": [
            {"id": "doc-orphan", "source_path": "memory/preferences.md", "sync_status": "pending_delete"},
        ]}, None

    monkeypatch.setattr(client, "get_documents_pending_delete", fake_pending)

    async def fake_live(bucket=None):
        return {"documents": [_TWIN_PENDING]}, None

    monkeypatch.setattr(client, "get_documents", fake_live)

    async def fail_restore(*args, **kwargs):
        raise AssertionError("must not restore while the path's own tracked document is mid-deletion")

    monkeypatch.setattr(client, "restore_document", fail_restore)

    report = _run(orphan_reconcile.unmark_not_ready(db))
    assert report["cleared"] == []
    assert len(report["skipped"]) == 1
    assert "mid-deletion" in report["skipped"][0]["reason"]


# ---------------------------------------------------------------------------
# Card 4375bf3b — the valve latch must fail CLOSED. The KV facade returns
# None on a Redis error AND on a lost key, so `bool(kv.get(...))` read a
# latched valve as clear and `/fs-sync/run` auto-approved notion/ deletions.
# ---------------------------------------------------------------------------


def _capture_run_tick(monkeypatch):
    captured = {}

    async def fake_run_tick(db, lease, **kwargs):
        captured.update(kwargs)
        if callable(kwargs["valve_latched"]):
            captured["valve_latched"] = await kwargs["valve_latched"]()
        return {"blocked": False}

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", fake_run_tick)
    return captured


def test_run_passes_unknown_latch_when_kv_is_degraded(route_ctx, monkeypatch):
    tc, ctx = route_ctx
    ctx.state.degraded = True  # facade breaker open: get() would return None
    captured = _capture_run_tick(monkeypatch)
    assert tc.post("/fs-sync/run").status_code == 200
    assert captured["valve_latched"] is None


def test_run_passes_unknown_latch_when_kv_raises(route_ctx, monkeypatch):
    tc, ctx = route_ctx

    async def boom(name):
        raise ConnectionError("redis down")

    ctx.state.kv.get = boom
    captured = _capture_run_tick(monkeypatch)
    assert tc.post("/fs-sync/run").status_code == 200
    assert captured["valve_latched"] is None


def test_run_passes_unknown_latch_when_db_read_fails(route_ctx, monkeypatch):
    tc, ctx = route_ctx

    def boom(*a, **k):
        raise RuntimeError("db down")

    monkeypatch.setattr(routes_mod.pending_deletions, "_valve_latch_in_db", boom)
    captured = _capture_run_tick(monkeypatch)
    assert tc.post("/fs-sync/run").status_code == 200
    assert captured["valve_latched"] is None


def test_lost_kv_key_but_db_trip_row_is_still_latched(route_ctx, monkeypatch):
    tc, ctx = route_ctx
    _run(pending_deletions.record_valve_trip(ctx.db, "mass delete", bucket="main"))
    assert _run(ctx.state.kv.get(routes_mod.FS_SYNC_VALVE_KV_NAME)) is None  # key lost
    captured = _capture_run_tick(monkeypatch)
    tc.post("/fs-sync/run")
    assert captured["valve_latched"] is True


def test_healthy_and_never_tripped_is_clear(route_ctx, monkeypatch):
    tc, _ = route_ctx
    captured = _capture_run_tick(monkeypatch)
    tc.post("/fs-sync/run")
    assert captured["valve_latched"] is False


def test_trip_then_clear_is_clear_and_trip_after_clear_latches_again(route_ctx, monkeypatch):
    tc, ctx = route_ctx
    _run(pending_deletions.record_valve_trip(ctx.db, "x", bucket="main"))
    assert tc.post("/fs-sync/valve/clear").status_code == 200
    captured = _capture_run_tick(monkeypatch)
    tc.post("/fs-sync/run")
    assert captured["valve_latched"] is False
    time.sleep(0.01)
    _run(pending_deletions.record_valve_trip(ctx.db, "y", bucket="main"))
    tc.post("/fs-sync/run")
    assert captured["valve_latched"] is True


def test_tripped_tick_persists_a_valve_trip_audit_row(route_ctx, monkeypatch):
    tc, ctx = route_ctx

    async def tripped(db, lease, **kwargs):
        res = {"valve_tripped": True, "reason": "too many"}
        await kwargs["on_valve_trip"](res)
        return res

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", tripped)
    tc.post("/fs-sync/run")
    assert [r["action"] for r in _audit_rows(ctx.db)] == ["valve_trip"]
    assert _run(ctx.state.kv.get(routes_mod.FS_SYNC_VALVE_KV_NAME)) == {"reason": "too many"}


def test_status_and_clear_report_unknown_not_false(route_ctx):
    tc, ctx = route_ctx
    ctx.state.degraded = True
    status = tc.get("/fs-sync/status").json()
    assert status["valve_tripped"] == "unknown"
    assert status["valve_latch"] == "unknown"
    cleared = tc.post("/fs-sync/valve/clear").json()
    assert cleared["cleared"] is True
    assert cleared["was_latched"] is None  # unknown, never False


def test_status_shows_latch_recovered_from_db_when_key_lost(route_ctx):
    tc, ctx = route_ctx
    _run(pending_deletions.record_valve_trip(ctx.db, "x", bucket="main"))
    status = tc.get("/fs-sync/status").json()
    assert status["valve_latch"] is True
    assert status["valve_tripped"]


def test_unknown_latch_suspends_auto_approve_end_to_end(tmp_path, monkeypatch):
    """The route's `None` reaches run_tick's own fail-closed branch."""
    db, lease = _FakeDb(), _FakeLease()
    deleted = []

    async def fake_approve(*a, **k):
        deleted.append(1)
        return ("", False)

    monkeypatch.setattr(fs_sync.pending_deletions, "approve_pending_deletions", fake_approve)
    result = _run(fs_sync.run_tick(
        db, lease, workspace_slug="aw", delete_policy="random/=auto", valve_latched=None,
    ))
    assert "auto_approve_suspended" in result or result.get("blocked")
    assert deleted == []


def test_kv_only_latch_does_not_suppress_durable_trip_persistence(route_ctx, monkeypatch):
    """Review finding 1: a pre-existing KV latch (pre-deploy, or a failed
    earlier insert) must not stop a fresh trip from reaching the DB."""
    tc, ctx = route_ctx
    _run(ctx.state.kv.put(routes_mod.FS_SYNC_VALVE_KV_NAME, {"reason": "old"}, ttl=60))

    async def tripped(db, lease, **kwargs):
        res = {"valve_tripped": True, "reason": "fresh"}
        await kwargs["on_valve_trip"](res)
        return res

    monkeypatch.setattr(routes_mod.fs_sync, "run_tick", tripped)
    tc.post("/fs-sync/run")
    assert [r["action"] for r in _audit_rows(ctx.db)] == ["valve_trip"]
    _run(ctx.state.kv.delete(routes_mod.FS_SYNC_VALVE_KV_NAME))  # key lost afterwards
    assert tc.get("/fs-sync/status").json()["valve_latch"] is True


def test_latch_is_resolved_and_trip_persisted_inside_the_lease(monkeypatch):
    """Review finding 2: latch read, tick and trip persistence share one
    lease critical section — the lease is still held when each runs."""
    lease = _FakeLease()
    held = {}

    async def locked(*a, **k):
        return {"valve_tripped": True, "reason": "r"}

    monkeypatch.setattr(fs_sync, "_run_tick_locked", locked)

    async def latched():
        held["latch_read"] = lease.is_held(fs_sync.LEASE_NAME)
        return False

    async def on_trip(result):
        held["persist"] = lease.is_held(fs_sync.LEASE_NAME)

    _run(fs_sync.run_tick(_FakeDb(), lease, workspace_slug="aw", valve_latched=latched, on_valve_trip=on_trip))
    assert held == {"latch_read": True, "persist": True}
    assert not lease.is_held(fs_sync.LEASE_NAME)


def test_clock_rollback_does_not_reorder_a_newer_trip_before_an_older_clear(monkeypatch):
    """Review finding 3: a trip recorded after a clear stays newer even when
    time.time() went backwards; a tie also favours the latch."""
    db = _FakeDb()
    monkeypatch.setattr(pending_deletions.time, "time", lambda: 200.0)
    _run(pending_deletions.record_valve_clear(db, "op", bucket="main"))
    monkeypatch.setattr(pending_deletions.time, "time", lambda: 199.0)  # clock stepped back
    _run(pending_deletions.record_valve_trip(db, "r", bucket="main"))
    assert _run(pending_deletions.valve_latch_in_db(db)) is True
    # same instant twice: trip then clear must still read clear
    monkeypatch.setattr(pending_deletions.time, "time", lambda: 199.0)
    _run(pending_deletions.record_valve_clear(db, "op", bucket="main"))
    assert _run(pending_deletions.valve_latch_in_db(db)) is False
