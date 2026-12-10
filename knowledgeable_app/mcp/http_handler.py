"""The ``knowledgeable`` MCP server, over Streamable HTTP (``POST /mcp``).

JSON-RPC 2.0 envelope + dispatch, same shape as ``apps/kb/kb_app/mcp_http.py``
and ``aw-app-google-maps``'s ``mcp/http_handler.py`` — the wire protocol is
what aw-mcp-gateway's own ``HttpUpstream`` speaks, and none of it is specific
to aw-knowledgeable. The actual tool logic lives in ``client.py``.
"""
from __future__ import annotations

import logging

from . import client
from .. import forwarding, pending_deletions

log = logging.getLogger("aw_apps.knowledgeable")

SERVER_NAME = "aw-knowledgeable"
SERVER_VERSION = "1.0.0"

TOOLS_SCHEMA = client.TOOLS_SCHEMA

_DISPATCH = {
    "upload_document": client.upload_document,
    "create_node": client.create_node,
    "create_link": client.create_link,
    "get_graph": client.get_graph,
    "list_documents": client.list_documents,
    "search_nodes": client.search_nodes,
    "search_graph": client.search_graph,
    # Re-pointed at the forwarding composition wrapper (design
    # docs/design/knowledgeable-connector-tool-forwarder.md §10) —
    # `include_code` absent/false delegates straight to `client.knowledge_search`
    # unchanged; no other dispatch row changes.
    "knowledge_search": forwarding.compose_knowledge_search,
    # docs/design/knowledgeable-sources-mcp-tool.md — 1:1 HTTP mapping onto
    # /api/knowledge/sources/query, composes nothing, so it dispatches
    # straight to client.py like every other non-composed tool above.
    "knowledge_sources": client.knowledge_sources,
    # S1 (docs/design/knowledgeable-nl-tool-adapter.md §13.2) — the catalog's
    # key-auth GET mirrored 1:1, same dispatch shape as `knowledge_sources`
    # above: no composition, straight to client.py.
    "knowledge_sources_catalog": client.knowledge_sources_catalog,
    # Q&A registry (design ref qa-section-design-v2) — thin POST /api/qa/search;
    # read-only. Agent writes are change requests, see `_DISPATCH_WITH_ACTOR`.
    "qa_search": client.qa_search,
    "qa_list_tags": client.qa_list_tags,
    # §9 step 4 (docs/design/execution-history-in-production-neo4j.md) — the
    # agent-facing surface over the exec subgraph the sync engine's own calls
    # in client.py already populate. Same dispatch shape as every read-only
    # tool above; service-caller-only enforcement happens server-side.
    "search_execution_graph": client.search_execution_graph,
    "exec_run_detail": client.exec_run_detail,
    "list_pending_deletions": pending_deletions.list_pending_deletions,
}

#: approve/decline need `ctx.db` for the audit trail (module docstring of
#: `pending_deletions.py`) — a second table because their handlers take
#: `(args, db, actor)` rather than `_DISPATCH`'s uniform `(args)`, unlike
#: every read-only/forwarding tool above.
_DISPATCH_WITH_DB = {
    "approve_pending_deletions": pending_deletions.approve_pending_deletions,
    "decline_pending_deletions": pending_deletions.decline_pending_deletions,
    "delete_document": pending_deletions.delete_document,
}

#: Q&A change requests (design ref qa-agent-proposals-v1): need the caller
#: actor (gateway `x-aw-caller-agent` / run id) as `proposed_by`, but no `db`.
_DISPATCH_WITH_ACTOR = {
    "qa_propose_create": client.qa_propose_create,
    "qa_propose_update": client.qa_propose_update,
    "qa_propose_delete": client.qa_propose_delete,
    "qa_propose_tag_rename": client.qa_propose_tag_rename,
    "qa_list_proposals": client.qa_list_proposals,
}

_NO_SECRET = (
    "No service secret configured for this connector. Open the Knowledgeable "
    "Connector app's Settings in this workspace and save one — it must match "
    "aw-knowledgeable's own KNOWLEDGEABLE_SERVICE_SECRET."
)


def _result(req_id, text: str, is_error: bool) -> dict:
    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "result": {"content": [{"type": "text", "text": text}], "isError": is_error},
    }


async def handle_request(request: dict, *, db=None, actor: str = "unknown") -> dict | None:
    """``db``/``actor`` are only used by the two tools in
    ``_DISPATCH_WITH_DB`` (the pending-deletion audit trail) — every other
    caller of this function may omit them."""
    method = request.get("method", "")
    req_id = request.get("id")

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            },
        }
    if method == "notifications/initialized":
        return None
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS_SCHEMA}}
    if method != "tools/call":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Unknown method: {method}"},
        }

    params = request.get("params") or {}
    name = params.get("name", "")
    args = params.get("arguments") or {}

    needs_db = name in _DISPATCH_WITH_DB
    needs_actor = name in _DISPATCH_WITH_ACTOR
    handler = (
        _DISPATCH_WITH_DB.get(name)
        if needs_db
        else _DISPATCH_WITH_ACTOR.get(name) if needs_actor else _DISPATCH.get(name)
    )
    if not handler:
        return _result(req_id, f"Unknown tool: {name}", True)

    if not client.configured():
        return _result(req_id, _NO_SECRET, True)

    try:
        if needs_db:
            text, is_error = await handler(args, db, actor)
        elif needs_actor:
            text, is_error = await handler(args, actor)
        else:
            text, is_error = await handler(args)
    except Exception as exc:  # noqa: BLE001 — last resort, must not 500 the route
        log.exception("knowledgeable MCP tool %s failed", name)
        return _result(req_id, f"{name} failed: {exc}", True)

    return _result(req_id, text, is_error)
