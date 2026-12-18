# ruff: noqa

from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("llm", "0007_smart_assist_search"),
    ]

    operations = [
        migrations.AddField(
            model_name="assistant",
            name="prompt_cache_enabled",
            field=models.BooleanField(
                default=False, help_text="Place Bedrock prompt cache checkpoints after the static prompt prefix"
            ),
        ),
        migrations.AddField(
            model_name="assistant",
            name="prompt_cache_ttl",
            field=models.CharField(
                choices=[("5m", "5 minutes"), ("1h", "1 hour")],
                default="5m",
                help_text="How long Bedrock keeps a cached prefix after its last use (Claude models support 5m and 1h)",
                max_length=2,
            ),
        ),
        migrations.AddField(
            model_name="message",
            name="cache_read_input_tokens",
            field=models.IntegerField(
                default=0, help_text="Input tokens served from the prompt cache (billed at the cache-read rate)"
            ),
        ),
        migrations.AddField(
            model_name="message",
            name="cache_write_input_tokens",
            field=models.IntegerField(
                default=0, help_text="Input tokens written to the prompt cache (billed at the cache-write rate)"
            ),
        ),
        migrations.AddField(
            model_name="message",
            name="cache_ttl",
            field=models.CharField(
                blank=True,
                choices=[("5m", "5 minutes"), ("1h", "1 hour")],
                default="",
                help_text="Prompt cache TTL requested for this call; blank when prompt caching was off",
                max_length=2,
            ),
        ),
    ]
