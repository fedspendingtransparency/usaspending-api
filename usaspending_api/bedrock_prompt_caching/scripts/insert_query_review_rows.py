"""Insert ONLY the missing query-review rows (prompts pk 4, assistant pk 3) from the fixtures; never touches existing rows."""

import os
import sys

import yaml

sys.path.insert(0, os.getcwd())
os.environ.setdefault("DJANGO_SETTINGS_MODULE", "usaspending_api.settings")
import django

django.setup()
from django.core import serializers

from usaspending_api.llm.models.db_models import AIModel, Assistant, Prompts

print("ai_model 5 exists:", AIModel.objects.filter(pk=5).exists())
for path, model_label, pk, model in (
    ("usaspending_api/llm/fixtures/prompts.yaml", "llm.prompts", 4, Prompts),
    ("usaspending_api/llm/fixtures/assistants.yaml", "llm.assistant", 3, Assistant),
):
    if model.objects.filter(pk=pk).exists():
        print(f"{model_label} pk={pk} already exists; skipping")
        continue
    entry = next(e for e in yaml.safe_load(open(path)) if e["model"] == model_label and e["pk"] == pk)
    obj = next(iter(serializers.deserialize("python", [entry])))
    obj.save()
    print(f"inserted {model_label} pk={pk}: {entry['fields'].get('name')}")
a = Assistant.objects.get(pk=3)
print(
    "assistant 3:",
    a.name,
    "active=",
    a.is_active,
    "model=",
    a.ai_model_id,
    "prompt=",
    a.system_prompt_id,
    "prompt chars=",
    len(a.system_prompt.text),
)
print(
    "filter-search unchanged:",
    list(
        Assistant.objects.filter(name="filter-search").values_list("pk", "is_active", "ai_model_id", "system_prompt_id")
    ),
)
