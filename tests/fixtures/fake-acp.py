#!/usr/bin/env python3
"""A stand-in ACP agent speaking JSON-RPC over stdio, driven by prompt keywords:
  crash*  say `said:<prompt>` in one message chunk, then exit with status 1
          without answering the prompt
  ask*    ask permission to edit a file, numbering its requests `perm-1`,
          `perm-2`, ... in each process, and end the turn once answered or
          canceled
Any other prompt says the same chunk and ends its turn.
DLGT_FAKE_ACP_LOG=<path> appends a JSON line for each permission this process
asks and for each reply it gets, both with this process's pid."""

import json
import os
import sys


def send(message: dict) -> None:
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def reply(request: dict, result: dict) -> None:
    send({"jsonrpc": "2.0", "id": request["id"], "result": result})


def log(entry: dict) -> None:
    if path := os.environ.get("DLGT_FAKE_ACP_LOG"):
        with open(path, "a", encoding="utf-8") as file:
            file.write(json.dumps({"pid": os.getpid(), **entry}) + "\n")


asked = 0
# The prompt each permission this process asked is holding, by request ID.
holding = {}

for line in sys.stdin:
    request = json.loads(line)
    method = request.get("method")
    if method is None:
        log({"replied": request.get("id"), "result": request.get("result")})
        prompt = holding.pop(request.get("id"), None)
        if prompt is not None:
            outcome = (request.get("result") or {}).get("outcome", {}).get("outcome")
            reply(prompt, {"stopReason": "cancelled" if outcome == "cancelled" else "end_turn"})
    elif method == "session/cancel":
        for prompt in holding.values():
            reply(prompt, {"stopReason": "cancelled"})
        holding.clear()
    elif method == "initialize":
        reply(request, {"protocolVersion": 1, "agentCapabilities": {"sessionCapabilities": {"resume": {}}}})
    elif method == "session/new":
        reply(request, {"sessionId": f"fake-{os.getpid()}"})
    elif method == "session/prompt":
        params = request["params"]
        text = params["prompt"][0]["text"]
        chunk = {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"said:{text}"}}
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": params["sessionId"], "update": chunk}})
        if text.startswith("crash"):
            sys.exit(1)
        if text.startswith("exit"):
            reply(
                request,
                {
                    "stopReason": "end_turn",
                    "usage": {"inputTokens": 3, "outputTokens": 5},
                },
            )
            sys.exit(0)
        if text.startswith("ask"):
            asked += 1
            permission = f"perm-{asked}"
            holding[permission] = request
            log({"asked": permission})
            send(
                {
                    "jsonrpc": "2.0",
                    "id": permission,
                    "method": "session/request_permission",
                    "params": {
                        "sessionId": params["sessionId"],
                        "toolCall": {"toolCallId": f"call-{asked}", "title": "edit outside.txt", "kind": "edit"},
                        "options": [
                            {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                            {"optionId": "reject", "name": "Reject", "kind": "reject_once"},
                        ],
                    },
                }
            )
            continue
        reply(request, {"stopReason": "end_turn"})
    elif "id" in request:
        reply(request, {})
