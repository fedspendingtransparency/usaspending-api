#!/usr/bin/env python3
"""DEV-16855 read-only Bedrock prompt-caching probe (GovCloud).

Makes a small number of Converse calls against the real Bedrock endpoint to
determine whether implicit and/or explicit (cachePoint) prompt caching is
available for our models in us-gov-west-1, and prints the cache token usage.

READ-ONLY: only calls bedrock-runtime Converse. No DB writes, no mutations.
"""

import json
import sys

import boto3
from botocore.config import Config

REGION = "us-gov-west-1"

MODELS = {
    "nova-pro": "amazon.nova-pro-v1:0",
    "claude-sonnet-4-5": "us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0",
}

# A long, static system prompt to clear the per-model minimum cacheable token
# floor (commercial Claude ~1024 tokens). Padded so both models qualify.
STATIC_SYSTEM = (
    "You are the USAspending federal spending search assistant. "
    "Help the user select filters to search federal spending data. "
    + ("The assistant must follow all guidance precisely and consistently. " * 120)
)

# A representative tool spec so the probe mirrors our real prefix (system + tools).
TOOL_CONFIG = {
    "tools": [
        {
            "toolSpec": {
                "name": "execute_filter",
                "description": "Execute the assembled filter set and return matching awards. "
                + ("Detailed field guidance follows. " * 60),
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
}

USER_TURN = {"role": "user", "content": [{"text": "Find defense contracts in Texas"}]}


def usage_summary(resp):
    u = resp.get("usage", {})
    return {
        "inputTokens": u.get("inputTokens"),
        "outputTokens": u.get("outputTokens"),
        "cacheReadInputTokens": u.get("cacheReadInputTokens", "ABSENT"),
        "cacheWriteInputTokens": u.get("cacheWriteInputTokens", "ABSENT"),
    }


def call(client, model_id, system_blocks, tool_config):
    return client.converse(
        modelId=model_id,
        messages=[USER_TURN],
        system=system_blocks,
        toolConfig=tool_config,
        inferenceConfig={"temperature": 0.0, "maxTokens": 200},
    )


def probe_model(client, label, model_id):
    print(f"\n{'=' * 70}\nMODEL: {label}  ({model_id})\n{'=' * 70}")

    # ---- Implicit: two identical calls, no cachePoint. Second should show cacheRead if implicit caching is on.
    plain_system = [{"text": STATIC_SYSTEM}]
    print("\n[implicit] call 1 (no cachePoint)")
    try:
        r1 = call(client, model_id, plain_system, TOOL_CONFIG)
        print("  usage:", json.dumps(usage_summary(r1)))
        print("[implicit] call 2 (identical prefix)")
        r2 = call(client, model_id, plain_system, TOOL_CONFIG)
        print("  usage:", json.dumps(usage_summary(r2)))
    except Exception as e:
        print(f"  IMPLICIT ERROR: {type(e).__name__}: {e}")

    # ---- Explicit: cachePoint after system + after tools. First=write, second=read.
    cp_system = [{"text": STATIC_SYSTEM}, {"cachePoint": {"type": "default"}}]
    cp_tools = dict(TOOL_CONFIG)
    cp_tools["tools"] = TOOL_CONFIG["tools"] + [{"cachePoint": {"type": "default"}}]
    print("\n[explicit] call 1 (cachePoint in system + toolConfig) -> expect cacheWrite")
    try:
        r3 = call(client, model_id, cp_system, cp_tools)
        print("  usage:", json.dumps(usage_summary(r3)))
        print("[explicit] call 2 (same) -> expect cacheRead")
        r4 = call(client, model_id, cp_system, cp_tools)
        print("  usage:", json.dumps(usage_summary(r4)))
    except Exception as e:
        print(f"  EXPLICIT ERROR: {type(e).__name__}: {e}")


def main():
    client = boto3.client("bedrock-runtime", region_name=REGION, config=Config(retries={"total_max_attempts": 1}))
    sts = boto3.client("sts", region_name=REGION)
    try:
        print("Caller identity:", sts.get_caller_identity().get("Arn"))
    except Exception as e:
        print(f"WARNING: could not get caller identity: {e}", file=sys.stderr)

    for label, model_id in MODELS.items():
        probe_model(client, label, model_id)


if __name__ == "__main__":
    main()
