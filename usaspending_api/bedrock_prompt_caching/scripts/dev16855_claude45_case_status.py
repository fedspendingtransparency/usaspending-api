"""DEV-16855: condense the Claude 4.5 eval reports into results/eval_case_status_claude45.json (per-case status and scores).

Run from the results/ directory; needs the raw reports (not committed). Also prints the cases whose status differs
between flag off and flag on, with the tool/output messages.
"""

import json

RUNS = {
    "sample_off": "dev16855_eval_cache_off_claude45.json",
    "sample_on": "dev16855_eval_cache_on_claude45.json",
    "full_off": "dev16855_eval_cache_off_claude45_full.json",
    # the first full flag-on run hit ExpiredTokenException on 54 cases and is not used; this is the rerun
    "full_on": "dev16855_eval_cache_on_claude45_full_on2.json",
}

out, by_case = {}, {}
for name, path in RUNS.items():
    d = json.load(open(path))
    cases = [
        {k: c.get(k) for k in ("case_id", "status", "output_score", "tool_score")}
        | {"tool_message": c.get("tool_message"), "output_message": c.get("output_message")}
        for c in d["cases"]
    ]
    out[name] = {
        "source_report": path,
        "case_count": d["case_count"],
        "passed_count": d["passed_count"],
        "failed_count": d["failed_count"],
        "score": d["score"],
        "cases": cases,
    }
    by_case[name] = {c["case_id"]: c for c in cases}
json.dump(out, open("eval_case_status_claude45.json", "w"), indent=1)

for off, on in (("sample_off", "sample_on"), ("full_off", "full_on")):
    flips = [k for k in by_case[off] if by_case[off][k]["status"] != by_case[on][k]["status"]]
    print(f"== {off} vs {on}: {len(flips)} flips")
    for k in sorted(flips, key=int):
        a, b = by_case[off][k], by_case[on][k]
        print(
            f"{k}: {a['status']} -> {b['status']} | tool: {b['tool_message'][:110]} | out: {b['output_message'][:110]}"
        )
