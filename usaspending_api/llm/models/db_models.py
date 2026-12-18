import uuid

from django.db import models


class AIModel(models.Model):
    name = models.CharField(max_length=100)
    model_id = models.CharField(max_length=100, unique=True)
    provider = models.CharField(max_length=100)

    def __str__(self):
        return f"{self.name} - {self.model_id} ({self.provider})"

    class Meta:
        db_table = "ai_model"
        ordering = ["-id"]


class Prompts(models.Model):
    name = models.CharField(max_length=100, unique=True)
    description = models.TextField()
    text = models.TextField()
    created_at = models.DateTimeField(auto_now_add=True)

    def __str__(self):
        return self.name

    class Meta:
        db_table = "prompts"
        ordering = ["-created_at"]


class SmartAssistSearch(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False, serialize=False)
    created_at = models.DateTimeField(auto_now_add=True)
    ended_at = models.DateTimeField(null=True, blank=True, help_text="When the last session of this search ended")
    original_query = models.TextField(blank=True, default="", help_text="What the user typed")
    approved_query = models.TextField(
        blank=True,
        default="",
        help_text="The query the filters were selected for (the user's, or their approved rewrite)",
    )
    final_filter_hash = models.TextField(blank=True, default="", help_text="The FilterHash of the final filters")
    explanation = models.TextField(blank=True, default="", help_text="Why the final filters were selected")

    def __str__(self) -> str:
        return f"SmartAssistSearch {self.id} ({self.created_at:%Y-%m-%d %H:%M})"

    class Meta:
        db_table = "smart_assist_search"
        ordering = ["-created_at"]
        indexes = [models.Index(fields=["-created_at"]), models.Index(fields=["final_filter_hash"])]


class Session(models.Model):
    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False, serialize=False)
    ai_model = models.ForeignKey(AIModel, on_delete=models.SET_NULL, null=True, related_name="sessions")
    tools = models.JSONField(default=list)
    system_prompt = models.ForeignKey(Prompts, on_delete=models.SET_NULL, null=True, related_name="sessions")
    assistant = models.ForeignKey(
        "Assistant",
        on_delete=models.SET_NULL,
        null=True,
        blank=True,
        related_name="sessions",
        help_text="The assistant (e.g. query-review, filter-search) that ran this session",
    )
    search = models.ForeignKey(
        SmartAssistSearch,
        on_delete=models.CASCADE,
        null=True,
        blank=True,
        related_name="sessions",
        help_text="The user search this session is part of. Deleting the search deletes its sessions and messages",
    )
    started_at = models.DateTimeField(auto_now_add=True)
    ended_at = models.DateTimeField(null=True, blank=True)
    feedback = models.BooleanField(default=None, null=True, blank=True, help_text="positive=True, negative=False")

    def __str__(self):
        model_name = self.ai_model.name if self.ai_model else "No Model"
        timestamp = self.started_at.strftime("%Y-%m-%d %H:%M")
        return f"Session {self.id} - {model_name} ({timestamp})"

    class Meta:
        db_table = "session"
        ordering = ["-started_at"]
        indexes = [
            models.Index(fields=["-started_at"]),
            models.Index(fields=["feedback"]),
        ]


class PromptCacheTTL(models.TextChoices):
    FIVE_MINUTES = "5m", "5 minutes"
    ONE_HOUR = "1h", "1 hour"


class Message(models.Model):
    session = models.ForeignKey(Session, on_delete=models.CASCADE, related_name="messages")
    role = models.CharField(max_length=100)
    message = models.TextField()
    order = models.IntegerField()
    created_at = models.DateTimeField(auto_now_add=True)
    input_tokens = models.IntegerField(default=0)
    output_tokens = models.IntegerField(default=0)
    latency = models.IntegerField(default=0, help_text="latency in milliseconds")
    cache_read_input_tokens = models.IntegerField(
        default=0, help_text="Input tokens served from the prompt cache (billed at the cache-read rate)"
    )
    cache_write_input_tokens = models.IntegerField(
        default=0, help_text="Input tokens written to the prompt cache (billed at the cache-write rate)"
    )
    cache_ttl = models.CharField(
        max_length=2,
        blank=True,
        default="",
        choices=PromptCacheTTL.choices,
        help_text="Prompt cache TTL requested for this call; blank when prompt caching was off",
    )

    def __str__(self):
        preview = self.message[:50] + "..." if len(self.message) > 50 else self.message
        return f"{self.role} (Order {self.order}): {preview}"

    class Meta:
        db_table = "message"
        ordering = ["session", "order"]
        indexes = [
            models.Index(fields=["session", "order"]),
            models.Index(fields=["created_at"]),
        ]
        unique_together = [["session", "order"]]


class ToolUse(models.Model):
    message = models.ForeignKey(Message, on_delete=models.CASCADE, related_name="tool_uses")
    name = models.CharField(max_length=200)
    tool_input = models.JSONField()
    result = models.JSONField()
    created_at = models.DateTimeField(auto_now_add=True)

    def __str__(self):
        return f"{self.name} - {self.created_at.strftime('%Y-%m-%d %H:%M:%S')}"

    class Meta:
        db_table = "tool_use"
        ordering = ["created_at"]
        indexes = [
            models.Index(fields=["name"]),
            models.Index(fields=["created_at"]),
        ]


class Assistant(models.Model):
    name = models.TextField()
    ai_model = models.ForeignKey(AIModel, on_delete=models.PROTECT, related_name="assistants")
    system_prompt = models.ForeignKey(Prompts, on_delete=models.SET_NULL, null=True, related_name="assistants")
    inference_config = models.JSONField(
        default=dict,
        blank=True,
        help_text="Inference configuration (e.g., temperature, topP, maxTokens)",
    )
    prompt_cache_enabled = models.BooleanField(
        default=False, help_text="Place Bedrock prompt cache checkpoints after the static prompt prefix"
    )
    prompt_cache_ttl = models.CharField(
        max_length=2,
        choices=PromptCacheTTL.choices,
        default=PromptCacheTTL.FIVE_MINUTES,
        help_text="How long Bedrock keeps a cached prefix after its last use (Claude models support 5m and 1h)",
    )
    is_active = models.BooleanField(default=False, help_text="Active/Inactive state for the assistant")
    description = models.TextField(blank=True, default="")

    def __str__(self):
        model_name = self.ai_model.name if self.ai_model else "No Model Selected"
        if self.system_prompt:
            prompt_preview = (
                # Truncate output if longer than 50 characters.
                self.system_prompt.text[:50] + "..." if len(self.system_prompt.text) > 50 else self.system_prompt.text
            )
        else:
            prompt_preview = "No Prompt Selected"
        return (
            f"Assistant: {self.name} (PK: {self.pk}) | Model: {model_name} | Active: {self.is_active} "
            f"Prompt Preview: {prompt_preview} | Config: {self.inference_config} | "
            f"Prompt Cache: {self.prompt_cache_enabled} ({self.prompt_cache_ttl}) | Description: {self.description}"
        )

    class Meta:
        db_table = "assistant"
        ordering = ["-id"]
        constraints = [
            models.UniqueConstraint(
                fields=["name", "is_active"],
                condition=models.Q(is_active=True),
                name="only_one_active_assistant_per_name",
            )
        ]
        indexes = [
            models.Index(fields=["name"]),
        ]
