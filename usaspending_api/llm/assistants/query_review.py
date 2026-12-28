import logging
from typing import Any

from pydantic import ValidationError

from usaspending_api.common.helpers.aws_helpers import (
    NO_BOTOCORE_RETRIES_CONFIG,
    async_aws_client,
    retry_on_throttling,
)
from usaspending_api.llm.assistants.filter_search import FilterSearchAssistant
from usaspending_api.llm.assistants.suggestion_check import SuggestionCheck
from usaspending_api.llm.models.db_models import Assistant, Message, Session, SmartAssistSearch
from usaspending_api.llm.models.py_models import QueryReviewDecision, QueryReviewOutput, QueryReviewVerdict
from usaspending_api.llm.tools.submit_query_decision import submit_query_decision_tool

logger = logging.getLogger(__name__)

DEFAULT_OUT_OF_SCOPE_MESSAGE = "Smart Assist can't build a search for this question."


async def open_query_review(
    assistant_config: Assistant,
    query: str,
    *,
    search: SmartAssistSearch | None = None,
) -> "QueryReview":
    """
    Start a query review for ``query``: join or create its Smart Assist search and open the review's session.

    Shared by the filter-search endpoint and the eval framework, so both run the same setup. The caller runs
    ``evaluate`` and then finishes the session (see ``session_logging.finish_session``).
    """
    if search is None:
        search = await SmartAssistSearch.objects.acreate(original_query=query)
    session = await Session.objects.acreate(
        search=search,
        ai_model=assistant_config.ai_model,
        assistant=assistant_config,
        tools=[submit_query_decision_tool.description.name],
        system_prompt=assistant_config.system_prompt,
    )
    check_config = (
        await Assistant.objects.select_related("ai_model", "system_prompt")
        .filter(name="suggestion-check", is_active=True)
        .afirst()
    )
    return QueryReview(
        assistant=assistant_config,
        session=session,
        suggestion_check=SuggestionCheck(check_config, search_id=session.search_id),
    )


class QueryReview:
    """
    First step of Smart Assist: decide whether a query can be turned into search filters, and optionally reword it.

    This is a single model call that submits a structured decision through one tool. It does not use the lookup tools.
    """

    DEFAULT_SYSTEM_MESSAGE = (
        "You decide whether a user's query can be turned into filters for searching USAspending award data."
    )

    # Max number of retrys the query validation can make when encountering a model validation error
    MAX_DECISION_ATTEMPTS = 3

    def __init__(self, assistant: Assistant, session: Session, suggestion_check: SuggestionCheck | None = None) -> None:
        self.assistant = assistant
        self.session = session
        # Without a check, suggestions can't be vetted, so they are dropped (see ``evaluate``)
        self.suggestion_check = suggestion_check or SuggestionCheck(None, search_id=session.search_id)

    @property
    def system_message(self) -> str:
        if self.assistant.system_prompt:
            return self.assistant.system_prompt.text
        return self.DEFAULT_SYSTEM_MESSAGE

    @property
    def inference_config(self) -> dict:
        config = self.assistant.inference_config or {"temperature": 0.0, "maxTokens": 1000}
        return {key: value for key, value in config.items() if value is not None}

    @property
    def tool_config(self) -> dict[str, Any]:
        spec = submit_query_decision_tool.description.model_dump()
        return {
            "tools": [{"toolSpec": {"inputSchema": {"json": spec.pop("input_schema")}, **spec}}],
            "toolChoice": {"tool": {"name": submit_query_decision_tool.description.name}},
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

    @property
    def search_id(self) -> str | None:
        """The id of the Smart Assist search this session belongs to, as returned to the frontend."""
        return str(self.session.search_id) if self.session.search_id else None

    @classmethod
    def _answerable(cls, search_id: str | None) -> QueryReviewOutput:
        return QueryReviewOutput(verdict=QueryReviewVerdict.ANSWERABLE, search_id=search_id)

    @classmethod
    def build_output(cls, decision: QueryReviewDecision, search_id: str | None) -> QueryReviewOutput:
        """Normalize the model's decision so the response is always safe for the frontend to act on."""
        output = cls._answerable(search_id)
        rewritten = (decision.rewritten_query or "").strip()
        # A rewrite verdict with nothing to approve is not actionable; let the search proceed as typed.
        if decision.verdict == QueryReviewVerdict.ANSWERABLE_AFTER_REPHRASE and rewritten:
            output = QueryReviewOutput(
                verdict=QueryReviewVerdict.ANSWERABLE_AFTER_REPHRASE,
                message=decision.message,
                rewritten_query=rewritten,
                search_id=search_id,
            )
        elif decision.verdict == QueryReviewVerdict.OUT_OF_SCOPE:
            output = QueryReviewOutput(
                verdict=QueryReviewVerdict.OUT_OF_SCOPE,
                message=decision.message.strip() or DEFAULT_OUT_OF_SCOPE_MESSAGE,
                search_id=search_id,
                suggestions=decision.suggestions,
                out_of_scope_reason=decision.out_of_scope_reason,
            )
        return output

    async def evaluate(self, query: str) -> QueryReviewOutput:
        """
        Return the decision for ``query``. Raises on Bedrock failures; the caller decides how to fail.

        Suggestions are vetted before they are returned, so none names a recipient the user did not name.
        """
        output = await self._decide(query)
        if output.suggestions:
            output.suggestions = await self.suggestion_check.safe_suggestions(query, output.suggestions)
        return output

    async def _decide(self, query: str) -> QueryReviewOutput:
        messages = [{"role": "user", "content": [{"text": query}]}]
        await Message.objects.acreate(session=self.session, role="user", message=query, order=0)

        for attempt in range(self.MAX_DECISION_ATTEMPTS):
            async with async_aws_client("bedrock-runtime", config=NO_BOTOCORE_RETRIES_CONFIG) as client:
                response = await self._converse(client, messages)

            output_message = response["output"]["message"]
            messages.append(output_message)
            await Message.objects.acreate(
                session=self.session,
                role=output_message["role"],
                message=FilterSearchAssistant._extract_text_from_content(output_message["content"]),
                order=len(messages),
                input_tokens=response["usage"]["inputTokens"],
                output_tokens=response["usage"]["outputTokens"],
                latency=response["metrics"]["latencyMs"],
            )

            tool_block = next(
                (
                    block["toolUse"]
                    for block in output_message["content"]
                    if "toolUse" in block and block["toolUse"]["name"] == submit_query_decision_tool.description.name
                ),
                None,
            )
            tool_input = tool_block["input"] if tool_block else None

            if tool_input is None:
                logger.warning(f"Query review did not submit a decision: session={self.session.id}")
                return self._answerable(self.search_id)

            try:
                tool_result = await submit_query_decision_tool.function(**tool_input)
                return self.build_output(tool_result.results.get("decision"), self.search_id)
            except ValidationError as error:
                # the llm results raised a model validation error.  It should try again
                logger.warning(f"Query review decision was invalid: session={self.session.id}, error={error}")
                feedback = "; ".join(detail["msg"] for detail in error.errors())
                if attempt + 1 == self.MAX_DECISION_ATTEMPTS:
                    break
                messages.append(
                    {
                        "role": "user",
                        "content": [
                            {
                                "toolResult": {
                                    "toolUseId": tool_block["toolUseId"],
                                    "content": [{"text": f"Invalid decision, submit it again: {feedback}"}],
                                    "status": "error",
                                }
                            }
                        ],
                    }
                )
                await Message.objects.acreate(session=self.session, role="user", message=feedback, order=len(messages))
                continue

        # The model still did not submit a valid decision. Keep what is usable: an out_of_scope verdict
        # without a reason or suggestions still ends the search with its message.
        return self.build_output(
            QueryReviewDecision.model_validate({**tool_input, "out_of_scope_reason": None, "suggestions": []}),
            self.search_id,
        )
