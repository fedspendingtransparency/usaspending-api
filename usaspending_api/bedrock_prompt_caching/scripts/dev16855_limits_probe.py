#!/usr/bin/env python3
"""DEV-16855: measure Bedrock prompt-cache limits on GovCloud: minimum cacheable size, max checkpoints, and TTL.

Usage: python dev16855_limits_probe.py <min|ckpt|ttl> [model labels...]   (labels: nova-pro, nova-lite, nova-micro, claude-sonnet-4-5)
READ-ONLY: bedrock-runtime Converse calls only. Every case uses a unique nonce so nothing is pre-warmed.
`ttl` takes ~15 minutes (it sleeps) and runs the models in parallel threads.
"""

import sys
import threading
import time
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
CP = {"cachePoint": {"type": "default"}}
client = boto3.client(
    "bedrock-runtime", region_name=REGION, config=Config(retries={"max_attempts": 3}, read_timeout=120)
)


def filler(n: int, salt: str) -> str:
    return " ".join(f"{salt}-fact{i} states that item {i} is processed in order." for i in range(n))


def converse(model_id, system, messages):
    r = client.converse(
        modelId=model_id, system=system, messages=messages, inferenceConfig={"temperature": 0.0, "maxTokens": 20}
    )
    u = r["usage"]
    return {
        "in": u.get("inputTokens"),
        "write": u.get("cacheWriteInputTokens", 0),
        "read": u.get("cacheReadInputTokens", 0),
    }


def probe_min(label, model_id):
    for n in (5, 15, 30, 50, 75, 100, 150, 200, 300):
        nonce = uuid.uuid4().hex[:10]
        system = [{"text": f"[{nonce}] " + filler(n, nonce)}, CP]
        msgs = [{"role": "user", "content": [{"text": "Say OK."}]}]
        try:
            a = converse(model_id, system, msgs)
            b = converse(model_id, system, msgs)
            total = a["in"] + a["write"] + a["read"]
            print(
                f"{label:18s} min  prefix~{total:5d} tokens  call1={a} call2={b}  {'CACHED' if b['read'] > 0 else 'not cached'}",
                flush=True,
            )
        except Exception as exc:  # noqa: BLE001
            print(f"{label:18s} min  n={n} ERROR {type(exc).__name__}: {str(exc)[:150]}", flush=True)


def probe_ckpt(label, model_id):
    for n_cp in (1, 2, 3, 4, 5, 6):
        nonce = uuid.uuid4().hex[:10]
        content = []
        for k in range(n_cp):
            content += [{"text": f"[{nonce}-{k}] " + filler(160, f"{nonce}{k}")}, CP]
        content.append({"text": "Say OK."})
        msgs = [{"role": "user", "content": content}]
        try:
            a = converse(model_id, [{"text": "You are a helpful assistant."}], msgs)
            b = converse(model_id, [{"text": "You are a helpful assistant."}], msgs)
            print(f"{label:18s} ckpt n={n_cp}  call1={a} call2={b}", flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"{label:18s} ckpt n={n_cp}  REJECTED {type(exc).__name__}: {str(exc)[:200]}", flush=True)


def probe_ttl(label, model_id):
    nonce = uuid.uuid4().hex[:10]
    system = [{"text": f"[{nonce}] " + filler(200, nonce)}, CP]
    msgs = [{"role": "user", "content": [{"text": "Say OK."}]}]
    t0 = time.time()
    plan = [
        ("t=0 write", 0),
        ("t=4min read (expect hit)", 240),
        ("t=8min read, 4 min after last read (hit => TTL refreshes on read)", 480),
        ("t=14min, 6 min after last read (expect miss if TTL=5min)", 840),
    ]
    for name, at in plan:
        time.sleep(max(0, at - (time.time() - t0)))
        try:
            print(f"{label:18s} ttl {name}: {converse(model_id, system, msgs)}", flush=True)
        except Exception as exc:  # noqa: BLE001
            print(f"{label:18s} ttl {name}: ERROR {type(exc).__name__}: {str(exc)[:150]}", flush=True)


if __name__ == "__main__":
    part, labels = sys.argv[1], sys.argv[2:] or list(MODELS)
    fn = {"min": probe_min, "ckpt": probe_ckpt, "ttl": probe_ttl}[part]
    threads = [threading.Thread(target=fn, args=(lab, MODELS[lab])) for lab in labels]
    [t.start() for t in threads]
    [t.join() for t in threads]
