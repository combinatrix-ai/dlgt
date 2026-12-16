#!/usr/bin/env python3
"""A stand-in ACP agent speaking JSON-RPC over stdio, driven by prompt keywords:
  crash*  say `said:<prompt>` in one message chunk, then exit with status 1
          without answering the prompt
Any other prompt says the same chunk and ends its turn."""

import json
import os
import sys


def send(message: dict) -> None:
    sys.stdout.write(json.dumps(message) + "\n")
    sys.stdout.flush()


def reply(request: dict, result: dict) -> None:
    send({"jsonrpc": "2.0", "id": request["id"], "result": result})


for line in sys.stdin:
    request = json.loads(line)
    method = request.get("method")
    if method == "initialize":
        reply(request, {"protocolVersion": 1, "agentCapabilities": {}})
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
        reply(request, {"stopReason": "end_turn"})
    elif "id" in request:
        reply(request, {})
