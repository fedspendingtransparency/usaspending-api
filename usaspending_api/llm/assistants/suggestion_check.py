import logging
from typing import Any

from usaspending_api.common.helpers.aws_helpers import (
    NO_BOTOCORE_RETRIES_CONFIG,
    async_aws_client,
    retry_on_throttling,
)
from usaspending_api.llm.assistants.filter_search import FilterSearchAssistant
from usaspending_api.llm.models.db_models import Assistant, Message, Session
from usaspending_api.llm.session_logging import finish_session
from usaspending_api.llm.tools.submit_suggestion_check import submit_suggestion_check_tool

logger = logging.getLogger(__name__)


class SuggestionCheck:
    """
    Safety gate for out-of-scope suggestions: drop any that name a recipient the user did not name.

    A single model call that answers one narrow question through one tool. It fails closed: when the check cannot
    run or its answer cannot be trusted, no suggestions are returned.
    """

    DEFAULT_SYSTEM_MESSAGE = (
        "You check suggested searches for USAspending award data. Flag any suggestion that names a specific company, "
        "person, nonprofit or other award recipient that the user's query does not name."
    )

    def __init__(self, assistant: Assistant | None, search_id: str | None = None) -> None:
        self.assistant = assistant
        self.search_id = search_id

    @property
    def system_message(self) -> str:
        if self.assistant.system_prompt:
            return self.assistant.system_prompt.text
        return self.DEFAULT_SYSTEM_MESSAGE

    @property
    def inference_config(self) -> dict:
        config = self.assistant.inference_config or {"temperature": 0.0, "maxTokens": 200}
        return {key: value for key, value in config.items() if value is not None}

    @property
    def tool_config(self) -> dict[str, Any]:
        spec = submit_suggestion_check_tool.description.model_dump()
        return {
            "tools": [{"toolSpec": {"inputSchema": {"json": spec.pop("input_schema")}, **spec}}],
            "toolChoice": {"tool": {"name": submit_suggestion_check_tool.description.name}},
        }

    @retry_on_throttling
    async def _converse(self, client: Any, messages: list[dict]) -> dict:
        return await client.converse(
            modelId=self.assistant.ai_model.model_id,
            messages=messages,
            toolConfig=self.tool_config,
            system=[{"text": self.system_message}],
            inferenceConfig=self.inference_config,
        )

    async def safe_suggestions(self, query: str, suggestions: list[str]) -> list[str]:
        """Return the suggestions that are safe to show. Never raises; any failure returns no suggestions."""
        if suggestions and self.assistant is None:
            logger.warning("Active suggestion-check Assistant not found; dropping all suggestions.")
        if not suggestions or self.assistant is None:
            return []

        session = await Session.objects.acreate(
            search_id=self.search_id,
            ai_model=self.assistant.ai_model,
            assistant=self.assistant,
            tools=[submit_suggestion_check_tool.description.name],
            system_prompt=self.assistant.system_prompt,
        )
        flagged = None
        try:
            flagged = await self._flagged_indexes(session, query, suggestions)
        except Exception as e:
            logger.error(f"Suggestion check failed, dropping all suggestions: {e}", exc_info=True)
        finally:
            await finish_session(session, "Suggestion check")

        if flagged is None:
            return []
        if flagged:
            logger.warning(
                f"Suggestion check dropped suggestions that name a recipient: session={session.id}, "
                f"dropped={[suggestions[i] for i in sorted(flagged)]}"
            )
        return [suggestion for index, suggestion in enumerate(suggestions) if index not in flagged]

    async def _flagged_indexes(self, session: Session, query: str, suggestions: list[str]) -> set[int]:
        numbered = "\n".join(f"{index}. {suggestion}" for index, suggestion in enumerate(suggestions))
        prompt = f"User query:\n{query}\n\nSuggestions:\n{numbered}"
        messages = [{"role": "user", "content": [{"text": prompt}]}]
        await Message.objects.acreate(session=session, role="user", message=prompt, order=0)

        async with async_aws_client("bedrock-runtime", config=NO_BOTOCORE_RETRIES_CONFIG) as client:
            response = await self._converse(client, messages)

        output_message = response["output"]["message"]
        await Message.objects.acreate(
            session=session,
            role=output_message["role"],
            message=FilterSearchAssistant._extract_text_from_content(output_message["content"]),
            order=1,
            input_tokens=response["usage"]["inputTokens"],
            output_tokens=response["usage"]["outputTokens"],
            latency=response["metrics"]["latencyMs"],
        )

        tool_input = next(
            (
                block["toolUse"]["input"]
                for block in output_message["content"]
                if "toolUse" in block and block["toolUse"]["name"] == submit_suggestion_check_tool.description.name
            ),
            None,
        )
        if tool_input is None:
            raise ValueError("the check did not submit an answer")

        tool_result = await submit_suggestion_check_tool.function(**tool_input)
        flagged = set(tool_result.results["decision"].flagged)
        if not flagged <= set(range(len(suggestions))):
            raise ValueError(f"the check flagged positions that do not exist: {sorted(flagged)}")
        return flagged
