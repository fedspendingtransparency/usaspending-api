"""Run `manage.py run_llm_eval` while capturing per-call Bedrock usage (incl. prompt-cache counts) to a JSONL file.

The eval report leaves input_tokens/output_tokens/latencyMs as "N/A", and cache read/write counts are only attached as
log `extra` fields in FilterSearchAssistant (never persisted). A logging handler on that module's logger records every
Converse call's usage without touching product code.

Usage (from the repo root, inside the test container):
    python usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_driver.py <usage.jsonl> <run_llm_eval args...>
"""

import json
import logging
import os
import sys
import threading

USAGE_FIELDS = (
    "session_id",
    "iteration",
    "input_tokens",
    "output_tokens",
    "cache_read_input_tokens",
    "cache_write_input_tokens",
    "latency_ms",
    "stop_reason",
)


class UsageHandler(logging.Handler):
    def __init__(self, path: str):
        super().__init__(level=logging.INFO)
        self._fh = open(path, "w", buffering=1)
        self._lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        if not hasattr(record, "input_tokens") or not hasattr(record, "session_id"):
            return
        row = {k: getattr(record, k, None) for k in USAGE_FIELDS}
        with self._lock:
            self._fh.write(json.dumps(row) + "\n")


def main() -> None:
    usage_path, *eval_args = sys.argv[1:]
    sys.path.insert(0, os.getcwd())
    os.environ.setdefault("DJANGO_SETTINGS_MODULE", "usaspending_api.settings")

    import django

    django.setup()

    target = logging.getLogger("usaspending_api.llm.assistants.filter_search")
    target.setLevel(logging.INFO)
    target.addHandler(UsageHandler(usage_path))

    from django.core.management import call_command

    call_command("run_llm_eval", *eval_args)


if __name__ == "__main__":
    main()
