"""``aw-workspace-cli knowledgeable-sync`` — this app's fs-sync CLI (card
B of docs/design/aw-knowledgeable-fs-sync.md).

Same two-doors shape as ``knowledgeable_ingest.py``'s own docstring: the
§3 engine (``knowledgeable_app/fs_sync.py``) runs inside the workspace
server process (it reuses this app's already-configured ``mcp/client.py``
and the shared bulk-ingest journal), so this CLI is a thin client over
``/api/apps/knowledgeable/fs-sync/*``.

Usage:
    aw-workspace-cli knowledgeable-sync run [--max-uploads N]  # one bounded tick (default 200)
    aw-workspace-cli knowledgeable-sync status                 # journal counts: synced/missing/pending-delete
    aw-workspace-cli knowledgeable-sync report                 # per-subtree §3/§7 deliverable report
    aw-workspace-cli knowledgeable-sync reconcile-orphans [--apply] [--limit N]
    aw-workspace-cli knowledgeable-sync unmark-not-ready

Exit codes for `run`: 0 progressed or nothing to do, 1 the tick was
blocked — the §6 workspace_slug refusal, another tick already in
progress, or the §7 mass-delete valve tripped (check `status` for
`valve_tripped` and verify the tree before clearing it or approving in
the UI). Exit 75: the server could not be reached after 4 attempts
(2/4/8 s backoff, 12 min deadline) — a transport failure, none of those
three cases; the retried POST reuses one request_id so it never starts a
second tick.

`reconcile-orphans` (card `3fa5bf3b`) marks the duplicate documents no
journal row references any more — the ones delete detection structurally
cannot reach. It is a DRY RUN unless `--apply` is passed, it only ever
MARKS (the two-phase approval queue still gates every actual delete), and
it refuses to mark more than the §7 valve's own ceiling in one pass
(`--limit` defaults to 100). Approve the resulting queue with the
`approve_pending_deletions` MCP tool, or decline it to undo.

`unmark-not-ready` (card `3fa5bf3b-9510-8112-8f3f-d9fdaadd8263`) clears
`pending_delete` — never declines — on every already-pending document
whose live twin has not finished embedding yet. No `--apply` flag: every
candidate it finds is, by construction, already wrongly marked, so there
is nothing to preview that isn't also the fix.
"""
from __future__ import annotations

import json
import sys
import time
import uuid

COMMAND = "knowledgeable-sync"
DESCRIPTION = "fs-sync upsync engine (§3/§7) — run/status/report"

_BASE = "/api/apps/knowledgeable/fs-sync"


#: `run` is start + poll: the tick itself takes ~30 s and grows with the
#: corpus, longer than the client's 30 s read timeout, so the POST only
#: starts it (keyed by a request_id) and the CLI polls the tick record.
EX_TRANSPORT = 75  # EX_TEMPFAIL: the workspace server could not be reached
_ATTEMPTS = 4
_BACKOFFS = (2, 4, 8)
_DEADLINE_S = 12 * 60
_START_TIMEOUT_S = 90.0  # an old server runs the whole tick inside this POST
_POLL_TIMEOUT_S = 30.0
_POLL_EVERY_S = 3.0
_sleep = time.sleep
_now = time.monotonic


class _Retry(Exception):
    """This attempt hit a transport failure or lost its tick record."""


class _Indeterminate(Exception):
    """The tick may or may not have run — never retried automatically."""


def _exhausted(attempts: int, started: float, cause: str) -> int:
    print(
        f"fs-sync tick unreachable: attempts={attempts} "
        f"elapsed={_now() - started:.0f}s cause={cause}",
        file=sys.stderr,
    )
    return EX_TRANSPORT


def _attempt(payload: dict, local_client, started: float):
    """One start+poll pass. Returns (status, body) of the final result, or
    raises _Retry. The same request_id on every attempt makes the server
    attach to the running tick instead of starting a second one."""
    try:
        status, body = local_client.request("POST", f"{_BASE}/run", payload, timeout=_START_TIMEOUT_S)
    except Exception as exc:  # noqa: BLE001 — httpx transport errors
        raise _Retry(local_client.describe_error(exc)) from None
    if status != 200 or not isinstance(body, dict) or "tick_id" not in body:
        return status, body  # error, or an old server that ran the tick inline
    tick_id = body["tick_id"]
    poll_failures = 0
    while True:
        if body.get("status") == "abandoned":
            # A running record whose lease is free: the tick may or may not
            # have run. Re-POSTing would start a second scan, and delete
            # marking counts scans, so stop here.
            raise _Indeterminate("tick outcome unknown, not replayed")
        if body.get("status") == "done":
            return 200, body.get("result") or {}
        if body.get("status") == "error":
            return 500, {"error": body.get("error")}
        if _now() - started > _DEADLINE_S:
            raise _Retry("deadline exceeded while the tick was still running")
        _sleep(_POLL_EVERY_S)
        try:
            status, body = local_client.request(
                "GET", f"{_BASE}/tick/{tick_id}", timeout=_POLL_TIMEOUT_S
            )
        except Exception as exc:  # noqa: BLE001
            # The POST was answered, so the tick exists: retry the GET inside
            # this attempt rather than re-POSTing.
            if poll_failures >= len(_BACKOFFS) or _now() - started > _DEADLINE_S:
                raise _Indeterminate(
                    f"poll failed ({local_client.describe_error(exc)}); tick outcome unknown, not replayed"
                ) from None
            _sleep(_BACKOFFS[poll_failures])
            poll_failures += 1
            body = {"status": "running"}
            continue
        poll_failures = 0
        if status == 404:
            # Outcome unknown: re-POSTing could replay a tick that already
            # ran, so stop here instead of retrying.
            raise _Indeterminate("tick record lost (server restarted?); outcome unknown, not replayed")
        if status != 200 or not isinstance(body, dict):
            return status, body


def _run_tick(payload: dict, local_client) -> int:
    payload = {**payload, "wait": False, "request_id": uuid.uuid4().hex}
    started = _now()
    cause = ""
    for attempt in range(1, _ATTEMPTS + 1):
        try:
            status, body = _attempt(payload, local_client, started)
        except _Indeterminate as exc:
            return _exhausted(attempt, started, str(exc))
        except _Retry as exc:
            cause = str(exc)
            if attempt == _ATTEMPTS or _now() - started > _DEADLINE_S:
                return _exhausted(attempt, started, cause)
            _sleep(_BACKOFFS[attempt - 1])
            continue
        if status != 200:
            print(f"run failed: HTTP {status} {body}", file=sys.stderr)
            return 1
        print(json.dumps(body, indent=2))
        if body.get("blocked"):
            print(f"blocked: {body.get('reason')}", file=sys.stderr)
            return 1
        return 0
    return _exhausted(_ATTEMPTS, started, cause)  # pragma: no cover


def _usage() -> int:
    print(__doc__.split("Usage:")[1].strip())
    return 2


def run(args: list[str] | None = None) -> int:
    args = list(args or [])
    if not args or args[0] in ("-h", "--help"):
        return _usage()

    from src.cli import local_client

    sub, rest = args[0], args[1:]

    if sub == "run":
        payload = {}
        if "--max-uploads" in rest:
            idx = rest.index("--max-uploads")
            payload["max_uploads"] = int(rest[idx + 1])
        return _run_tick(payload, local_client)

    if sub == "status":
        status, body = local_client.request("GET", f"{_BASE}/status")
        if status != 200:
            print(f"status failed: HTTP {status} {body}", file=sys.stderr)
            return 1
        print(json.dumps(body, indent=2))
        return 0

    if sub == "report":
        status, body = local_client.request("GET", f"{_BASE}/report")
        if status != 200:
            print(f"report failed: HTTP {status} {body}", file=sys.stderr)
            return 1
        print(json.dumps(body, indent=2))
        return 0

    if sub == "reconcile-orphans":
        payload = {"apply": "--apply" in rest}
        if "--limit" in rest:
            payload["limit"] = int(rest[rest.index("--limit") + 1])
        status, body = local_client.request("POST", f"{_BASE}/reconcile-orphans", payload)
        if status != 200:
            print(f"reconcile-orphans failed: HTTP {status} {body}", file=sys.stderr)
            return 1
        print(json.dumps(body, indent=2))
        # `ok: False` is a reachability/listing failure, not "nothing to
        # reconcile" — exit non-zero so a scripted caller notices, same
        # rule `run`'s own `blocked` check follows.
        if not body.get("ok"):
            print(f"reconcile-orphans: {body.get('error')}", file=sys.stderr)
            return 1
        return 0

    if sub == "unmark-not-ready":
        status, body = local_client.request("POST", f"{_BASE}/unmark-not-ready", {})
        if status != 200:
            print(f"unmark-not-ready failed: HTTP {status} {body}", file=sys.stderr)
            return 1
        print(json.dumps(body, indent=2))
        if not body.get("ok"):
            print(f"unmark-not-ready: {body.get('error')}", file=sys.stderr)
            return 1
        return 0

    print(f"unknown subcommand {sub!r}", file=sys.stderr)
    return _usage()
