"""Summarize the DEV-16855 flag-off vs flag-on eval runs (tokens, cache hit rate, latency, accuracy).

Usage: python dev16855_eval_summary.py [results_dir]   (default usaspending_api/bedrock_prompt_caching/results)
Reads dev16855_eval_cache_{off,on}.json (eval reports) and dev16855_eval_cache_{off,on}_usage.jsonl (per-call usage).
`input_tokens` from Bedrock EXCLUDES cached tokens, so the comparable "prompt" size is input + cache_read + cache_write.
"""

import json
import sys
from collections import defaultdict
from pathlib import Path

RESULTS = Path(sys.argv[1] if len(sys.argv) > 1 else "usaspending_api/bedrock_prompt_caching/results")


def load(mode: str) -> dict:
    report = json.loads((RESULTS / f"dev16855_eval_cache_{mode}.json").read_text())
    calls = [
        json.loads(line)
        for line in (RESULTS / f"dev16855_eval_cache_{mode}_usage.jsonl").read_text().splitlines()
        if line
    ]

    by_session = defaultdict(list)
    for c in calls:
        by_session[c["session_id"]].append(c)

    cases = {}
    for r in report.get("results", report.get("cases", [])):
        meta = r.get("execution_metadata")
        sid = meta.get("session_id") if isinstance(meta, dict) else None
        cid = r.get("case_id") or r.get("id") or r.get("name")
        if sid is None:
            continue
        cs = by_session.get(sid, [])
        cases[cid] = {
            "status": r.get("status"),
            "calls": len(cs),
            "input": sum(c["input_tokens"] for c in cs),
            "output": sum(c["output_tokens"] for c in cs),
            "cache_read": sum(c["cache_read_input_tokens"] for c in cs),
            "cache_write": sum(c["cache_write_input_tokens"] for c in cs),
            "latency_ms": sum(c["latency_ms"] for c in cs),
        }
    return {"report": report, "cases": cases}


def totals(cases: dict) -> dict:
    t = {
        k: sum(c[k] for c in cases.values())
        for k in ("calls", "input", "output", "cache_read", "cache_write", "latency_ms")
    }
    t["n"] = len(cases)
    t["prompt"] = t["input"] + t["cache_read"] + t["cache_write"]
    t["hit_rate"] = t["cache_read"] / t["prompt"] if t["prompt"] else 0.0
    t["avg_latency_per_call"] = t["latency_ms"] / t["calls"] if t["calls"] else 0.0
    t["passed"] = sum(1 for c in cases.values() if c["status"] == "PASS")
    return t


def main() -> None:
    A_LABEL, B_LABEL = (sys.argv[2], sys.argv[3]) if len(sys.argv) > 3 else ("off", "on")
    off, on = load(A_LABEL), load(B_LABEL)
    to, tn = totals(off["cases"]), totals(on["cases"])

    rows = [
        ("cases with usage", "n", "{:,}"),
        ("cases passed", "passed", "{:,}"),
        ("Converse calls", "calls", "{:,}"),
        ("input tokens (uncached)", "input", "{:,}"),
        ("cache read tokens", "cache_read", "{:,}"),
        ("cache write tokens", "cache_write", "{:,}"),
        ("total prompt tokens (in+read+write)", "prompt", "{:,}"),
        ("output tokens", "output", "{:,}"),
        ("cache hit rate (read / prompt)", "hit_rate", "{:.1%}"),
        ("total latency ms", "latency_ms", "{:,}"),
        ("avg latency ms / call", "avg_latency_per_call", "{:,.0f}"),
    ]
    print(f"{'metric':42s} {'flag OFF':>14s} {'flag ON':>14s} {'delta':>12s}")
    for label, key, fmt in rows:
        a, b = to[key], tn[key]
        delta = "" if key == "hit_rate" else (f"{(b - a) / a:+.1%}" if a else "n/a")
        print(f"{label:42s} {fmt.format(a):>14s} {fmt.format(b):>14s} {delta:>12s}")

    print("\nCases whose status differs between runs:")
    diffs = [
        (cid, off["cases"][cid]["status"], on["cases"][cid]["status"])
        for cid in sorted(off["cases"], key=str)
        if cid in on["cases"] and off["cases"][cid]["status"] != on["cases"][cid]["status"]
    ]
    for cid, a, b in diffs:
        print(f"  case {cid}: off={a} on={b}")
    if not diffs:
        print("  none")

    missing = [cid for cid, c in {**off["cases"], **on["cases"]}.items() if c["calls"] == 0]
    if missing:
        print(f"\nWARNING: cases with no captured usage (session id not matched): {sorted(set(missing), key=str)}")


if __name__ == "__main__":
    main()
