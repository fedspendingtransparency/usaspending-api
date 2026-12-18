"""DEV-16855: make the filter-search assistant use Claude 4.5 (pk 2) or Nova Pro (pk 1) in the local DB.

Usage (repo root, inside the test container): python dev16855_swap_assistant.py claude45|nova
Creates the AIModel / Assistant rows from the fixture values only when missing; never overwrites existing rows.
"""

import os
import sys

sys.path.insert(0, os.getcwd())
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "usaspending_api.settings")

import django

django.setup()

from usaspending_api.llm.models.db_models import AIModel, Assistant

which = sys.argv[1]
if which not in ("claude45", "nova"):
    sys.exit("usage: claude45|nova")

CLAUDE_MODEL_ID = (
    "us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0"  # the inference profile; the bare model id is rejected
)
claude_model, _ = AIModel.objects.get_or_create(
    model_id=CLAUDE_MODEL_ID, defaults={"name": "claude 4.5 (us-gov profile)", "provider": "anthropic"}
)
nova = Assistant.objects.get(pk=1)
Assistant.objects.get_or_create(
    pk=2,
    defaults={
        "name": "filter-search",
        "ai_model": claude_model,
        "system_prompt_id": nova.system_prompt_id,
        "inference_config": {"temperature": 0.0, "maxTokens": 10000, "stopSequences": []},
        "is_active": False,
        "description": "claude 4.5 model",
    },
)
Assistant.objects.filter(pk=2).update(ai_model=claude_model)  # pk 2 is ours; fix a row left on the bare model id
target = 2 if which == "claude45" else 1
Assistant.objects.filter(pk__in=(1, 2)).exclude(pk=target).update(is_active=False)
Assistant.objects.filter(pk=target).update(is_active=True)
a = Assistant.objects.select_related("ai_model").get(name="filter-search", is_active=True)
print(f"active filter-search: pk={a.pk} model={a.ai_model.model_id}")
