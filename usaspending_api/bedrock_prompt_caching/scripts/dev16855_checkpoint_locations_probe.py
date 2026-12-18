#!/usr/bin/env python3
"""DEV-16855: which cachePoint locations does each Bedrock model accept? (GovCloud, us-gov-west-1)

For each model and each location (system / tools / messages) this makes two identical Converse calls: the first should
report cacheWriteInputTokens, the second cacheReadInputTokens. Each (model, location) uses a unique nonce at the very start
of the prompt so earlier probes or other users cannot pre-warm the cache. All three sections (system, tool description,
user message) are padded so any single location clears the per-model minimum cacheable size, and the size of the write tells
which part of the request each checkpoint covers.

READ-ONLY: only bedrock-runtime Converse calls (about 24 small calls). No DB writes.
"""

import json
import sys
import uuid

import boto3
from botocore.config import Config

REGION = "us-gov-west-1"
MODELS = {
    "nova-pro": "amazon.nova-pro-v1:0",
    "nova-lite": "amazon.nova-lite-v1:0",
    "nova-micro": "amazon.nova-micro-v1:0",
    "claude-sonnet-4-5": "us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0",
}
LOCATIONS = ["system", "tools", "messages"]
CP = {"cachePoint": {"type": "default"}}

SYSTEM_PAD = "The assistant must follow all guidance precisely and consistently. " * 130
TOOL_PAD = "Detailed field guidance for this filter follows, and applies to every call. " * 120
USER_PAD = "Background notes about the request that never change between calls. " * 130


def build_request(nonce: str, location: str) -> dict:
    system = [{"text": f"[{nonce}] You are the USAspending search assistant. {SYSTEM_PAD}"}]
    tools = [
        {
            "toolSpec": {
                "name": "execute_filter",
                "description": "Execute the assembled filter set. " + TOOL_PAD,
                "inputSchema": {
                    "json": {
                        "type": "object",
                        "properties": {"keyword": {"type": "string", "description": "A search keyword"}},
                        "required": ["keyword"],
                    }
                },
            }
        }
    ]
    user = [{"text": USER_PAD}]
    if location == "system":
        system.append(CP)
    elif location == "tools":
        tools.append(CP)
    elif location == "messages":
        user.append(CP)
    user.append({"text": "Find defense contracts in Texas."})
    return {
        "system": system,
        "toolConfig": {"tools": tools},
        "messages": [{"role": "user", "content": user}],
        "inferenceConfig": {"temperature": 0.0, "maxTokens": 600},
    }


def usage(resp: dict) -> dict:
    u = resp["usage"]
    return {
        "in": u.get("inputTokens"),
        "write": u.get("cacheWriteInputTokens", 0),
        "read": u.get("cacheReadInputTokens", 0),
    }


def main() -> None:
    client = boto3.client("bedrock-runtime", region_name=REGION, config=Config(retries={"max_attempts": 3}))
    print(f"boto3 {boto3.__version__}")
    results = {}
    only = sys.argv[1:]
    for label, model_id in MODELS.items():
        if only and label not in only:
            continue
        for location in LOCATIONS:
            nonce = uuid.uuid4().hex[:12]
            req = build_request(nonce, location)
            out = {"calls": []}
            try:
                for n in (1, 2):
                    out["calls"].append(usage(client.converse(modelId=model_id, **req)))
                first, second = out["calls"]
                out["verdict"] = (
                    "SUPPORTED (write then read)"
                    if first["write"] > 0 and second["read"] > 0
                    else "ACCEPTED but no cache activity"
                )
            except Exception as exc:  # noqa: BLE001 - probe script, report whatever the service/SDK says
                out["verdict"] = f"REJECTED: {type(exc).__name__}: {str(exc)[:260]}"
            results[f"{label}:{location}"] = out
            print(f"{label:18s} {location:9s} {out['verdict']}  calls={json.dumps(out['calls'])}", flush=True)
    print("\nJSON:", json.dumps(results))


if __name__ == "__main__":
    sys.exit(main())
