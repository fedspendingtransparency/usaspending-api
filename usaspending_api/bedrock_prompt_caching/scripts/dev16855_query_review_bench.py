"""DEV-16855: run the query-review assistant over the 177 eval queries and record verdicts + per-call usage.

Usage (repo root, in the test container, real AWS creds): python usaspending_api/bedrock_prompt_caching/scripts/dev16855_query_review_bench.py <off|on> <out_prefix>
Writes <out_prefix>.json (per-case verdicts) and <out_prefix>_usage.jsonl (per-Converse-call tokens incl. cache, latency).
Creates Session/SmartAssistSearch rows in the local dev DB, like the filter_search eval does.
"""

import asyncio
import json
import logging
import os
import sys
import threading

mode, prefix = sys.argv[1], sys.argv[2]

sys.path.insert(0, os.getcwd())
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "usaspending_api.settings")

import django  # noqa: E402

django.setup()

from usaspending_api.llm.assistants.query_review import open_query_review  # noqa: E402
from usaspending_api.llm.models.db_models import Assistant  # noqa: E402

# Caching is a per-Assistant DB setting (was the BEDROCK_PROMPT_CACHE_ENABLED env var).
Assistant.objects.update(prompt_cache_enabled=(mode == "on"))

USAGE_FIELDS = (
    "session_id",
    "input_tokens",
    "output_tokens",
    "cache_read_input_tokens",
    "cache_write_input_tokens",
    "latency_ms",
)


class UsageHandler(logging.Handler):
    def __init__(self, path):
        super().__init__(level=logging.INFO)
        self._fh, self._lock = open(path, "w", buffering=1), threading.Lock()

    def emit(self, record):
        if hasattr(record, "input_tokens") and hasattr(record, "session_id"):
            with self._lock:
                self._fh.write(json.dumps({k: getattr(record, k, None) for k in USAGE_FIELDS}) + "\n")


async def main():
    lg = logging.getLogger("usaspending_api.llm.assistants.query_review")
    lg.setLevel(logging.INFO)
    lg.addHandler(UsageHandler(f"{prefix}_usage.jsonl"))
    cases = json.load(open("usaspending_api/llm/evals/data/config.json"))
    config = (
        await Assistant.objects.select_related("ai_model", "system_prompt")
        .filter(name="query-review", is_active=True)
        .afirst()
    )
    sem, results = asyncio.Semaphore(6), []

    async def one(case):
        async with sem:
            try:
                review = await open_query_review(config, case["query"])
                out = await review.evaluate(case["query"])
                results.append(
                    {
                        "case_id": case["id"],
                        "session_id": str(review.session.id),
                        "verdict": str(out.verdict),
                        "rewritten_query": out.rewritten_query,
                    }
                )
            except Exception as exc:  # noqa: BLE001
                results.append({"case_id": case["id"], "error": f"{type(exc).__name__}: {str(exc)[:200]}"})

    await asyncio.gather(*(one(c) for c in cases))
    json.dump(
        {"mode": mode, "results": sorted(results, key=lambda r: str(r["case_id"]))},
        open(f"{prefix}.json", "w"),
        indent=1,
    )
    print(f"done: {len(results)} cases, errors={sum('error' in r for r in results)}")


asyncio.run(main())
