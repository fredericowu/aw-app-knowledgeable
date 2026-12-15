"""Agent-facing pending-deletion tools — list / approve / decline (card
`Connector: agent-facing pending-deletion tools`, 2026-10-15).

**Why this exists.** docs/design/aw-knowledgeable-fs-sync.md §7's two-phase
delete only ever lets a sync tick MARK a document; a human approving or
declining in the Library UI (`frontend-react/src/components/
PendingDeletionGrid.tsx`) was, until this module, the ONLY path that could
clear a mark. With the I1 migration queuing hundreds of deletions at once,
and `aw-knowledgeable` not even a container on this host (no exec path to
its credentials), an agent had no way to help — this module is that path,
reached through the MCP tools `list_pending_deletions`/
`approve_pending_deletions`/`decline_pending_deletions` wired up in
`mcp/http_handler.py`.

**Approve is scoped and counted; decline may be blanket.** Frederico's own
words carrying the design constraint: a single over-broad approve call has
no safety net behind it — the §7 valve guards against a RUNAWAY SCAN, not
an approved delete, because approval is precisely what the valve defers to.
So `approve_pending_deletions` REQUIRES a scope (`path_prefix` and/or
`node_ids`) and a REQUIRED `expected_count` this module checks against what
it is actually about to delete, rejecting the whole call on any mismatch —
nothing is deleted on a rejection. `decline_pending_deletions` restores
rather than destroys, so it may omit all scoping and act on every pending
document in the bucket; its `expected_count` is an optional courtesy check,
never a requirement.

**Audit is the second non-negotiable.** On 2026-10-15 the queue went from 12
rows to zero with no record of who cleared it — a wasted investigation
treating a human clearing his own queue as a possible incident. Every call
into `approve`/`decline` below — including one this module rejects on a
count mismatch — is written to this app's own `TABLE` via `ctx.db` before
returning, so that gap cannot repeat through this path.

This module takes `db` as an explicit parameter and calls out through
`mcp/client.py` for the actual aw-knowledgeable HTTP calls, same shape as
`fs_sync.py`/`bulk_ingest.py` — NOT a third copy of `client.py`'s own
"thin HTTP client, no local state" doctrine (see that module's docstring):
this one is deliberately stateful, which is exactly why it lives beside
`fs_sync.py`/`bulk_ingest.py` rather than inside `client.py` itself.
"""
from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
import uuid

from fastapi.concurrency import run_in_threadpool

from . import bulk_ingest
from .mcp import client

log = logging.getLogger("aw_apps.knowledgeable.pending_deletions")

#: Enforced `app__<slug>__` prefix (ADR Decision 8) — this app's own table,
#: via `ctx.db` (db:own-tables). Deliberately separate from the bulk-ingest/
#: fs-sync journals: this is an append-only log of ACTIONS taken on the
#: queue, not state about a document.
TABLE = "app__knowledgeable__pending_delete_audit"

_table_ensured = False
_table_lock = threading.Lock()


def _ensure_table(db) -> None:
    """Idempotent, same guarded-once-per-process shape as `bulk_ingest.py`'s
    own `_ensure_table` — see that function's docstring for why the lock+flag
    pair is safe under concurrent first callers."""
    global _table_ensured
    if _table_ensured:
        return
    with _table_lock:
        if _table_ensured:
            return
        db.create(
            TABLE,
            "id TEXT PRIMARY KEY, ts DOUBLE PRECISION NOT NULL, action TEXT NOT NULL, "
            "actor TEXT NOT NULL, bucket TEXT NOT NULL, path_prefix TEXT, node_ids TEXT, "
            "expected_count INTEGER, matched_count INTEGER NOT NULL, "
            "succeeded_count INTEGER NOT NULL, failed_count INTEGER NOT NULL, "
            "outcome TEXT NOT NULL, detail TEXT",
        )
        db.execute(TABLE, "CREATE INDEX IF NOT EXISTS ix_pending_delete_audit_ts ON {table} (ts)")
        _table_ensured = True


def _record_audit(
    db,
    *,
    action: str,
    actor: str,
    bucket: str,
    path_prefix: str | None,
    node_ids: list[str] | None,
    expected_count: int | None,
    matched_count: int,
    succeeded_count: int,
    failed_count: int,
    outcome: str,
    detail: str | None = None,
    ts: float | None = None,
) -> None:
    """Sync — a blocking `db.execute` round trip, same as every other
    `ctx.db` write in this app. Callers running on the event loop must wrap
    this in `run_in_threadpool`, same rule `bulk_ingest.py`'s module
    docstring states for its own writes."""
    _ensure_table(db)
    db.execute(
        TABLE,
        "INSERT INTO {table} (id, ts, action, actor, bucket, path_prefix, node_ids, "
        "expected_count, matched_count, succeeded_count, failed_count, outcome, detail) "
        "VALUES (:id, :ts, :action, :actor, :bucket, :path_prefix, :node_ids, "
        ":expected_count, :matched_count, :succeeded_count, :failed_count, :outcome, :detail)",
        {
            "id": uuid.uuid4().hex,
            "ts": time.time() if ts is None else ts,
            "action": action,
            "actor": actor,
            "bucket": bucket,
            "path_prefix": path_prefix,
            "node_ids": json.dumps(node_ids) if node_ids else None,
            "expected_count": expected_count,
            "matched_count": matched_count,
            "succeeded_count": succeeded_count,
            "failed_count": failed_count,
            "outcome": outcome,
            "detail": detail,
        },
    )
    log.info(
        "pending-delete %s by %s: bucket=%s path_prefix=%r node_ids=%s expected=%s "
        "matched=%d succeeded=%d failed=%d outcome=%s",
        action, actor, bucket, path_prefix, node_ids, expected_count,
        matched_count, succeeded_count, failed_count, outcome,
    )


# ---------------------------------------------------------------------------
# Scope + prefix-breakdown — the same "immediate parent directory" grouping
# `PendingDeletionGrid.tsx`'s own `dirOf`/`prefixBreakdown` use, so an agent
# sees the queue shaped the same way the human approval UI does.
# ---------------------------------------------------------------------------


def _dir_of(path: str) -> str:
    idx = path.rfind("/")
    return "(root)" if idx == -1 else path[: idx + 1]


def _prefix_breakdown(docs: list[dict]) -> list[dict]:
    counts: dict[str, int] = {}
    for d in docs:
        dir_ = _dir_of(d.get("source_path") or "")
        counts[dir_] = counts.get(dir_, 0) + 1
    return sorted(
        ({"dir": dir_, "count": count} for dir_, count in counts.items()),
        key=lambda row: row["count"],
        reverse=True,
    )


def _matches(doc: dict, path_prefix: str | None, node_ids: set[str] | None) -> bool:
    if path_prefix and not (doc.get("source_path") or "").startswith(path_prefix):
        return False
    if node_ids is not None and doc.get("id") not in node_ids:
        return False
    return True


def _as_text(payload) -> str:
    return json.dumps(payload, indent=2, ensure_ascii=False)


async def _twin_not_ready(matched: list[dict], bucket: str) -> list[dict]:
    """Deliverable 3 of card `3fa5bf3b-9510-8112-8f3f-d9fdaadd8263` —
    defence in depth at the approve boundary. `orphan_reconcile`'s own
    eligibility gate is the primary defense, but §21's auto-approve pass
    and the Library UI both reach this function independently of that
    reconciler, so the check is repeated here against whichever OTHER
    live (non pending-delete) document shares a matched document's
    `source_path`, straight from the one listing already fetched for
    this purpose — no journal lookup needed, any live sibling that is not
    `processing_status == "ready"` is enough to refuse.

    Fails OPEN (returns `[]`, logging a warning) if the verification
    listing itself cannot be fetched — an aw-knowledgeable outage on this
    one read must not become a new way to wedge every approval, including
    §21's unattended pass that this card found already running in
    production. A genuine not-ready twin is only ever caught when this
    check actually ran.
    """
    live_data, live_err = await client.get_documents(bucket=bucket)
    if live_err:
        log.warning(
            "approve_pending_deletions: could not verify twin readiness (%s) — "
            "proceeding without this check; the reconciler's own eligibility gate "
            "is still the primary defense", live_err,
        )
        return []

    siblings_by_path: dict[str, list[dict]] = {}
    for d in (live_data or {}).get("documents") or []:
        source_path = d.get("source_path")
        if source_path:
            siblings_by_path.setdefault(source_path, []).append(d)

    not_ready: list[dict] = []
    for doc in matched:
        source_path = doc.get("source_path") or ""
        for sibling in siblings_by_path.get(source_path, []):
            if sibling.get("id") == doc.get("id"):
                continue
            if sibling.get("sync_status") == "pending_delete":
                continue  # not a live claimant either
            if sibling.get("processing_status") != "ready":
                not_ready.append({
                    "id": doc.get("id"),
                    "source_path": source_path,
                    "live_claimant": sibling.get("id"),
                    "live_claimant_processing_status": sibling.get("processing_status"),
                })
    return not_ready


def _reconcile_journal_for_succeeded(db, matched: list[dict], succeeded: list[str]) -> int:
    """Approving deletes the document on the aw-knowledgeable side, but
    this connector's own fs-sync journal (`bulk_ingest.TABLE`) is a
    separate table this call never otherwise touches — left to a later
    tick's `fs_sync._gc_dead_pending_delete_rows`, a `pending_delete=1` row
    could sit there indefinitely (the tick-level GC is a safety net, not
    guaranteed to run promptly; see that function's own docstring). This
    call already knows exactly which `node_id`s it just deleted, so it
    reconciles the matching journal rows itself, in this same operation,
    rather than deferring.

    DELETE the row outright rather than merely clearing `pending_delete`:
    the path is gone from disk (why it was marked) and the document is now
    gone from the graph too, so a retained row with a dangling
    `external_id` would have no reader — same choice `_gc_dead_pending_
    delete_rows` already made for the identical situation.

    Keyed on `(relpath, external_id)`, not `relpath` alone — if some other
    writer re-claimed this exact path with a new document in the gap
    between listing and deleting, that row's `external_id` no longer
    matches the one just deleted, the `DELETE` matches zero rows, and the
    new claimant's row is correctly left alone."""
    succeeded_set = set(succeeded)
    if not succeeded_set:
        return 0
    bulk_ingest._ensure_table(db)
    cleared = 0
    for doc in matched:
        if doc["id"] not in succeeded_set:
            continue
        relpath = doc.get("source_path")
        if not relpath:
            continue
        cursor = db.execute(
            bulk_ingest.TABLE,
            "DELETE FROM {table} WHERE relpath = :relpath AND external_id = :external_id",
            {"relpath": relpath, "external_id": doc["id"]},
        )
        if (getattr(cursor, "rowcount", None) or 0) > 0:
            cleared += 1
    return cleared


def _record_valve_event(db, action: str, actor: str, bucket: str, outcome: str, detail: str | None = None) -> None:
    """Valve rows get a ts strictly greater than every earlier valve row, so
    a backwards wall-clock step can never reorder a trip before a clear it
    followed (`time.time()` is not monotonic)."""
    _ensure_table(db)
    rows = db.execute(
        TABLE, "SELECT MAX(ts) AS ts FROM {table} WHERE action IN ('valve_trip', 'valve_clear')",
    )
    prev = next(iter(rows), None)
    prev_ts = (prev["ts"] if prev is not None else None) or 0.0
    _record_audit(
        db, action=action, actor=actor, bucket=bucket,
        path_prefix=None, node_ids=None, expected_count=None,
        matched_count=0, succeeded_count=0, failed_count=0, outcome=outcome,
        detail=detail, ts=max(time.time(), prev_ts + 0.001),
    )


async def record_valve_clear(db, actor: str, *, bucket: str) -> None:
    """§21.2 — the only non-MCP writer into this module's audit table: the
    audited `POST /fs-sync/valve/clear` route in `routes.py`. A thin entry
    point rather than that route reaching into `_record_audit` directly,
    so the §7 valve latch's own clear lands in the SAME audit trail as every
    approve/decline. No scope or counts apply to clearing a latch."""
    await run_in_threadpool(_record_valve_event, db, "valve_clear", actor, bucket, "ok")


async def record_valve_trip(db, reason: str | None, *, bucket: str, actor: str = "fs-sync") -> None:
    """Durable half of the §7 valve latch. The KV entry is only a cache — Redis
    errors and a lost key both read as a miss — so every trip is also written
    to this audit table; `valve_latch_in_db` derives the latch from it."""
    await run_in_threadpool(_record_valve_event, db, "valve_trip", actor, bucket, "tripped", reason)


def _valve_latch_in_db(db) -> bool:
    _ensure_table(db)
    rows = db.execute(
        TABLE,
        "SELECT action, MAX(ts) AS ts FROM {table} "
        "WHERE action IN ('valve_trip', 'valve_clear') GROUP BY action",
    )
    latest = {r["action"]: r["ts"] for r in rows}
    if "valve_trip" not in latest:
        return False
    # A tie favours the latch (fail closed); writers already keep valve ts strictly increasing.
    return latest["valve_trip"] >= latest.get("valve_clear", 0.0)


async def valve_latch_in_db(db) -> bool:
    """True iff the newest `valve_trip` audit row is newer than the newest
    `valve_clear`. Raises on a DB failure — the caller maps that to unknown."""
    return await run_in_threadpool(_valve_latch_in_db, db)


# ---------------------------------------------------------------------------
# MCP tool bodies — dispatched from `mcp/http_handler.py`.
# ---------------------------------------------------------------------------


async def list_pending_deletions(args: dict) -> tuple[str, bool]:
    bucket = (args.get("bucket") or "").strip() or None
    data, err = await client.get_documents_pending_delete(bucket=bucket)
    if err:
        return f"list_pending_deletions failed: {err}", True
    docs = data.get("documents") or []
    payload = {
        "documents": docs,
        "count": len(docs),
        "prefix_breakdown": _prefix_breakdown(docs),
    }
    return _as_text(payload), False


async def approve_pending_deletions(args: dict, db, actor: str) -> tuple[str, bool]:
    """The non-reversible half — see module docstring for why this is the
    one path in this file that must never run without an exact count
    match, and why every outcome (including a rejection) is audited."""
    bucket = (args.get("bucket") or "").strip()
    if not bucket:
        return (
            "bucket is required — approve/decline act through require_bucket_write, "
            "which 400s as ambiguous without one"
        ), True
    path_prefix = (args.get("path_prefix") or "").strip() or None
    raw_node_ids = args.get("node_ids")
    node_ids = {str(n) for n in raw_node_ids} if raw_node_ids else None
    if path_prefix is None and node_ids is None:
        return (
            "approve_pending_deletions requires path_prefix and/or node_ids — "
            "there is no blanket 'approve everything pending'"
        ), True
    expected_count = args.get("expected_count")
    if expected_count is None:
        return "expected_count is required for approve_pending_deletions", True
    try:
        expected_count = int(expected_count)
    except (TypeError, ValueError):
        return "expected_count must be an integer", True

    data, err = await client.get_documents_pending_delete(bucket=bucket)
    if err:
        return f"approve_pending_deletions failed to list pending deletions: {err}", True
    docs = data.get("documents") or []
    matched = [d for d in docs if _matches(d, path_prefix, node_ids)]
    sorted_node_ids = sorted(node_ids) if node_ids else None

    if len(matched) != expected_count:
        await run_in_threadpool(
            _record_audit, db, action="approve", actor=actor, bucket=bucket,
            path_prefix=path_prefix, node_ids=sorted_node_ids, expected_count=expected_count,
            matched_count=len(matched), succeeded_count=0, failed_count=0,
            outcome="rejected_count_mismatch",
            detail=json.dumps({"matched_ids": [d["id"] for d in matched]}),
        )
        return (
            f"expected_count mismatch: scope matched {len(matched)} document(s), not "
            f"{expected_count} — nothing was deleted. Re-check the scope (bucket={bucket!r}, "
            f"path_prefix={path_prefix!r}, node_ids={sorted_node_ids})."
        ), True

    not_ready = await _twin_not_ready(matched, bucket)
    if not_ready:
        await run_in_threadpool(
            _record_audit, db, action="approve", actor=actor, bucket=bucket,
            path_prefix=path_prefix, node_ids=sorted_node_ids, expected_count=expected_count,
            matched_count=len(matched), succeeded_count=0, failed_count=0,
            outcome="rejected_twin_not_ready",
            detail=json.dumps({"not_ready": not_ready}),
        )
        return (
            f"approve_pending_deletions refused: {len(not_ready)} document(s) in scope have a "
            "live twin that is not ready yet — approving now would make that source_path "
            f"unanswerable: {json.dumps(not_ready)}. Nothing was deleted. Re-run once the twin "
            "reaches processing_status=ready, or use orphan_reconcile.unmark_not_ready to clear "
            "the mark in the meantime."
        ), True

    results = await asyncio.gather(
        *(client.delete_document(d["id"], bucket=bucket) for d in matched),
        return_exceptions=True,
    )
    succeeded: list[str] = []
    failed: list[dict] = []
    for doc, result in zip(matched, results):
        if isinstance(result, Exception):
            failed.append({"id": doc["id"], "source_path": doc.get("source_path"), "error": str(result)})
            continue
        ok, call_err = result
        if ok:
            succeeded.append(doc["id"])
        else:
            failed.append({"id": doc["id"], "source_path": doc.get("source_path"), "error": call_err})

    outcome = "ok" if not failed else ("partial" if succeeded else "failed")
    journal_reconciled = await run_in_threadpool(_reconcile_journal_for_succeeded, db, matched, succeeded)
    await run_in_threadpool(
        _record_audit, db, action="approve", actor=actor, bucket=bucket,
        path_prefix=path_prefix, node_ids=sorted_node_ids, expected_count=expected_count,
        matched_count=len(matched), succeeded_count=len(succeeded), failed_count=len(failed),
        outcome=outcome, detail=json.dumps({"succeeded": succeeded, "failed": failed}),
    )
    payload = {
        "matched_count": len(matched), "approved": succeeded, "failed": failed, "outcome": outcome,
        "journal_reconciled": journal_reconciled,
    }
    return _as_text(payload), bool(failed)


async def decline_pending_deletions(args: dict, db, actor: str) -> tuple[str, bool]:
    """The reversible half — may omit all scoping (declines every pending
    document in `bucket`) and treats `expected_count` as an optional
    courtesy check rather than a requirement. See module docstring for why
    that asymmetry with approve is deliberate."""
    bucket = (args.get("bucket") or "").strip()
    if not bucket:
        return (
            "bucket is required — approve/decline act through require_bucket_write, "
            "which 400s as ambiguous without one"
        ), True
    path_prefix = (args.get("path_prefix") or "").strip() or None
    raw_node_ids = args.get("node_ids")
    node_ids = {str(n) for n in raw_node_ids} if raw_node_ids else None
    expected_count = args.get("expected_count")
    if expected_count is not None:
        try:
            expected_count = int(expected_count)
        except (TypeError, ValueError):
            return "expected_count must be an integer", True

    data, err = await client.get_documents_pending_delete(bucket=bucket)
    if err:
        return f"decline_pending_deletions failed to list pending deletions: {err}", True
    docs = data.get("documents") or []
    matched = [d for d in docs if _matches(d, path_prefix, node_ids)]
    sorted_node_ids = sorted(node_ids) if node_ids else None

    if expected_count is not None and len(matched) != expected_count:
        await run_in_threadpool(
            _record_audit, db, action="decline", actor=actor, bucket=bucket,
            path_prefix=path_prefix, node_ids=sorted_node_ids, expected_count=expected_count,
            matched_count=len(matched), succeeded_count=0, failed_count=0,
            outcome="rejected_count_mismatch",
            detail=json.dumps({"matched_ids": [d["id"] for d in matched]}),
        )
        return (
            f"expected_count mismatch: scope matched {len(matched)} document(s), not "
            f"{expected_count} — nothing was restored."
        ), True

    results = await asyncio.gather(
        *(client.restore_document(d["id"], bucket=bucket) for d in matched),
        return_exceptions=True,
    )
    succeeded: list[str] = []
    failed: list[dict] = []
    for doc, result in zip(matched, results):
        if isinstance(result, Exception):
            failed.append({"id": doc["id"], "source_path": doc.get("source_path"), "error": str(result)})
            continue
        _, call_err = result
        if call_err:
            failed.append({"id": doc["id"], "source_path": doc.get("source_path"), "error": call_err})
        else:
            succeeded.append(doc["id"])

    outcome = "ok" if not failed else ("partial" if succeeded else "failed")
    await run_in_threadpool(
        _record_audit, db, action="decline", actor=actor, bucket=bucket,
        path_prefix=path_prefix, node_ids=sorted_node_ids, expected_count=expected_count,
        matched_count=len(matched), succeeded_count=len(succeeded), failed_count=len(failed),
        outcome=outcome, detail=json.dumps({"succeeded": succeeded, "failed": failed}),
    )
    payload = {"matched_count": len(matched), "declined": succeeded, "failed": failed, "outcome": outcome}
    return _as_text(payload), bool(failed)


async def delete_document(args: dict, db, actor: str) -> tuple[str, bool]:
    """Delete ONE hand-uploaded document by id — the path the pending-deletion
    tools cannot serve (a stale duplicate that was never sync-managed has no
    `pending_delete` mark, so `approve_pending_deletions` never sees it).

    Deliberately narrow, because it is irreversible and addresses by id:
    `bucket`, `document_id` and `expected_source_path` are all REQUIRED, the
    document's actual `source_path` must equal `expected_source_path`, and a
    document that carries any `sync_status` (i.e. is managed by fs-sync) is
    refused — those go through the two-phase mark/approve flow. Every
    outcome, rejections included, lands in the same audit table."""
    bucket = (args.get("bucket") or "").strip()
    document_id = (args.get("document_id") or "").strip()
    expected_path = (args.get("expected_source_path") or "").strip()
    async def _audit(outcome: str, matched: int, ok: int, failed: int, detail: str | None = None) -> None:
        await run_in_threadpool(
            _record_audit, db, action="delete_document", actor=actor, bucket=bucket,
            path_prefix=expected_path, node_ids=[document_id] if document_id else [], expected_count=1,
            matched_count=matched, succeeded_count=ok, failed_count=failed,
            outcome=outcome, detail=detail,
        )

    if not bucket or not document_id or not expected_path:
        await _audit("rejected_missing_args", 0, 0, 0)
        return "bucket, document_id and expected_source_path are all required", True

    def _ownership_refusal(d: dict) -> str | None:
        # fs-sync's upload route stamps `workspace_slug` and leaves
        # `sync_status` unset, so either marker means "sync-managed".
        if d.get("sync_status"):
            return f"sync_status={d.get('sync_status')!r}"
        if d.get("workspace_slug"):
            return f"workspace_slug={d.get('workspace_slug')!r}"
        return None

    async def _find() -> tuple[dict | None, str | None]:
        data, err = await client.get_documents(bucket=bucket)
        if err:
            return None, err
        return next((d for d in (data or {}).get("documents") or [] if d.get("id") == document_id), None), None

    doc, err = await _find()
    if err:
        await _audit("failed_list", 0, 0, 0, json.dumps({"error": err}))
        return f"delete_document failed to list documents: {err}", True
    if doc is None:
        await _audit("rejected_not_found", 0, 0, 0)
        return f"no document {document_id!r} in bucket {bucket!r} — nothing was deleted", True
    if (doc.get("source_path") or "") != expected_path:
        await _audit("rejected_path_mismatch", 1, 0, 0, json.dumps({"actual": doc.get("source_path")}))
        return (
            f"source_path mismatch: document {document_id!r} is {doc.get('source_path')!r}, not "
            f"{expected_path!r} — nothing was deleted"
        ), True
    owner = _ownership_refusal(doc)
    if owner:
        await _audit("rejected_sync_managed", 1, 0, 0, json.dumps({"ownership": owner}))
        return (
            f"document {document_id!r} is fs-sync managed ({owner}) — "
            "use the pending-deletion flow, not delete_document"
        ), True

    # Re-validate immediately before the irreversible DELETE: the listing above
    # is a snapshot, and fs-sync can claim/mark the doc in between. The DELETE
    # route has no conditional form, so this narrows the window to one round
    # trip; closing it fully needs a server-side conditional delete.
    fresh, err = await _find()
    pend, perr = await client.get_documents_pending_delete(bucket=bucket)
    pend_ids = {d.get("id") for d in (pend or {}).get("documents") or []}
    if err or perr or fresh is None or (fresh.get("source_path") or "") != expected_path \
            or _ownership_refusal(fresh) or document_id in pend_ids:
        await _audit("rejected_changed_concurrently", 1, 0, 0, json.dumps({"error": err or perr}))
        return (
            f"document {document_id!r} changed (or could not be re-verified) before delete — "
            "nothing was deleted; retry"
        ), True

    ok, call_err = await client.delete_document(document_id, bucket=bucket)
    await run_in_threadpool(_reconcile_journal_for_succeeded, db, [doc], [document_id] if ok else [])
    await _audit(
        "ok" if ok else "failed", 1, 1 if ok else 0, 0 if ok else 1,
        None if ok else json.dumps({"error": call_err}),
    )
    if not ok:
        return f"delete_document failed: {call_err}", True
    return _as_text({"deleted": document_id, "source_path": expected_path, "outcome": "ok"}), False
