"""
JSON-RPC 2.0 stdio loop for the shack-blackboard MCP server.
STDOUT carries only protocol messages; all diagnostics go to STDERR.
"""

from __future__ import annotations

import json
import sys
import threading

from .state import SharedState
from .tools import TOOLS_SCHEMA, dispatch_tool


PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "shack-blackboard", "version": "0.1.0"}


def _write(obj: dict) -> None:
    line = json.dumps(obj, separators=(",", ":")) + "\n"
    sys.stdout.write(line)
    sys.stdout.flush()


def _error(id_, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "error": {"code": code, "message": message}, "id": id_}


def _handle(req: dict, state: SharedState, lock: threading.Lock) -> dict | None:
    id_ = req.get("id")
    method = req.get("method")

    if not isinstance(method, str):
        return _error(id_, -32600, "Invalid Request: missing method")

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "result": {
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": SERVER_INFO,
            },
            "id": id_,
        }

    if method == "notifications/initialized":
        # Notification — no response
        return None

    if method == "tools/list":
        return {
            "jsonrpc": "2.0",
            "result": {"tools": TOOLS_SCHEMA},
            "id": id_,
        }

    if method == "tools/call":
        params = req.get("params") or {}
        tool_name = params.get("name") if isinstance(params, dict) else None
        if not isinstance(tool_name, str):
            return _error(id_, -32602, "Invalid params: missing tool name")
        args = params.get("arguments") if isinstance(params, dict) else None
        try:
            result = dispatch_tool(tool_name, args, state, lock)
            return {"jsonrpc": "2.0", "result": result, "id": id_}
        except Exception as exc:
            return _error(id_, -32603, str(exc))

    return _error(id_, -32601, f"Method not found: {method}")


def run() -> None:
    print("shack-blackboard starting", file=sys.stderr)
    state = SharedState()
    lock = threading.Lock()

    for raw in sys.stdin:
        raw = raw.strip()
        if not raw:
            continue
        try:
            req = json.loads(raw)
        except json.JSONDecodeError as exc:
            _write(_error(None, -32700, f"Parse error: {exc}"))
            continue

        resp = _handle(req, state, lock)
        if resp is not None:
            _write(resp)
