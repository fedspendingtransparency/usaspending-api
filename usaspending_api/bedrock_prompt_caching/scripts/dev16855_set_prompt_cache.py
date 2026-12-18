"""DEV-16855: turn prompt caching off or on for every Assistant row in the local DB (the benchmarks' replacement for the
old BEDROCK_PROMPT_CACHE_ENABLED env var; in a real environment use `manage_llm_assistant --prompt-cache`).

Usage (repo root, inside the test container): python dev16855_set_prompt_cache.py off|on [5m|1h]
"""

import os
import sys

sys.path.insert(0, os.getcwd())
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "usaspending_api.settings")

import django

django.setup()

from usaspending_api.llm.models.db_models import Assistant, PromptCacheTTL


def set_prompt_cache(mode: str, ttl: str = PromptCacheTTL.FIVE_MINUTES) -> None:
    assert mode in ("off", "on") and ttl in PromptCacheTTL.values, "usage: off|on [5m|1h]"
    Assistant.objects.update(prompt_cache_enabled=(mode == "on"), prompt_cache_ttl=ttl)


if __name__ == "__main__":
    set_prompt_cache(sys.argv[1], *sys.argv[2:3])
    print(*Assistant.objects.values_list("pk", "prompt_cache_enabled", "prompt_cache_ttl"))
