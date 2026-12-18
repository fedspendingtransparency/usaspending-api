import logging
import time
import uuid
from datetime import date
from functools import cached_property
from typing import Any, AsyncGenerator, Callable

from django.db.models import Sum

from usaspending_api.common.helpers.aws_helpers import (
    NO_BOTOCORE_RETRIES_CONFIG,
    async_aws_client,
    retry_on_throttling,
)
from usaspending_api.llm.models.db_models import (
    Assistant,
    Message,
    PromptCacheTTL,
    Session,
    SmartAssistSearch,
    ToolUse,
)
from usaspending_api.llm.models.py_models import AITool, abuild_defc_description
from usaspending_api.llm.tools.exceptions import GENERIC_TOOL_FAILURE_INSTRUCTIONS, ToolUseRuntimeError

logger = logging.getLogger(__name__)


class FilterSearchAssistant:
    MAX_TOOL_ITERATIONS = 15
    COMPLETION_TOOL_NAME = "execute_filter"
    PROMPT_CACHE_PREAMBLE = "Search request:"
    DEFAULT_SYSTEM_MESSAGE = (
        "You are USAspending search assistant. Help the user select filters to search for federal spending"
    )

    def __init__(
        self,
        assistant: Assistant,
        tools: list[AITool],
        session: Session,
        as_of: date | None = None,
        search_id: str | None = None,
    ) -> None:
        """
        `search_id` is the id of the SmartAssistSearch this session belongs to. It is what the events report as their
        `search_id` (the session id is used when there is none), and the final hash is saved on it.
        """
        self.assistant = assistant
        self.as_of = as_of
        self.tools = tools
        self.tools_by_name = {tool.description.name: tool for tool in tools}
        self.session = session
        self._search_id = search_id
        self.message_order = 0
        self.messages = []
        self.tool_iterations = 0
        self._tool_config: dict[str, list[dict]] | None = None

    @property
    def search_id(self) -> str:
        return self._search_id or str(self.session.id)

    async def _record_search(self, **fields: str) -> None:
        """Save results on the SmartAssistSearch. A no-op when this assistant was not given one (evals, tests)."""
        if self._search_id:
            await SmartAssistSearch.objects.filter(id=self._search_id).aupdate(**fields)

    @staticmethod
    def _extract_text_from_content(content: list[dict]) -> str:
        """
        Safely extract text content from Bedrock message's "content" array.

        The "content" array can contain multiple block types (e.g., text, toolUse, image, etc.).
        This method finds and concatenates all text blocks, handling cases where:
        - No text block exists (e.g., tool-only response -> returns empty string);
        - Multiple text blocks exist (-> concatenates them together); and,
        - Text blocks are in any position in the array (not just content[0]) -> (collects/concatenates them).
        """
        text_blocks = [block.get("text", "") for block in content if "text" in block]
        return " ".join(text_blocks).strip()

    @staticmethod
    def _rekey_empty_string_key(value: Any, derive_key: Callable[[dict], str | None]) -> Any:
        """Replace an empty-string dict key with one derived from its value.

        Bedrock's Converse API rejects empty-string object keys anywhere in `toolUse.input`,
        and it validates the full message history on every call -- so once a message with such
        a key is in `self.messages`, every subsequent `converse()` call fails, permanently
        blocking the conversation. The model occasionally emits dict fields keyed by "" instead
        of the documented key format; rebuild the key from the value's own fields when possible.
        """
        if not isinstance(value, dict) or "" not in value:
            return value

        rekeyed = dict(value)
        entry = rekeyed.pop("")
        new_key = derive_key(entry) if isinstance(entry, dict) else None
        rekeyed[new_key or f"unknown_{uuid.uuid4().hex}"] = entry
        return rekeyed

    @classmethod
    def _sanitize_tool_use_input(cls, content: list[dict]) -> None:
        """Fix empty-string dict keys in `toolUse.input` blocks, in place.

        This insures that the selected agency and selected location filters have the correct keys
        """
        for block in content:
            tool_use = block.get("toolUse")
            tool_input = tool_use.get("input") if tool_use else None
            if not isinstance(tool_input, dict):
                continue

            for field in ("selectedAwardingAgencies", "selectedFundingAgencies"):
                if field in tool_input:
                    tool_input[field] = cls._rekey_empty_string_key(
                        tool_input[field],
                        lambda agency: (
                            f"{agency.get('id')}_{agency.get('agencyType')}"
                            if agency.get("id") is not None and agency.get("agencyType")
                            else None
                        ),
                    )

            if "selectedLocations" in tool_input:
                tool_input["selectedLocations"] = cls._rekey_empty_string_key(
                    tool_input["selectedLocations"], lambda location: location.get("identifier")
                )

    async def _create_message_from_response(self, response: dict) -> Message:
        """Create a Message record from Bedrock's response."""
        output_message = response["output"]["message"]

        # Safely extract text content.
        message_text = self._extract_text_from_content(output_message["content"])

        message = await Message.objects.acreate(
            session=self.session,
            role=output_message["role"],
            message=message_text,
            order=self.message_order,
            **self.message_usage_fields(self.assistant, response),
        )
        self.message_order += 1
        self.messages.append(output_message)
        return message

    async def aget_tool_config(self) -> dict[str, Any]:
        if self._tool_config is None:
            specs = [tool.description.model_dump() for tool in self.tools]
            for spec in specs:
                def_code_property = spec["input_schema"].get("properties", {}).get("defCode")
                if def_code_property is not None:
                    def_code_property["description"] = await abuild_defc_description()
            self._tool_config = {
                "tools": [{"toolSpec": {"inputSchema": {"json": spec.pop("input_schema")}, **spec}} for spec in specs]
            }

        return {**self._tool_config, "toolChoice": {"auto": {}}}

    @staticmethod
    def _fiscal_year_date_context(today: date | None = None) -> str:
        """Build the current-date/fiscal-year string appended to the system prompt (``today`` defaults to now)."""
        today = today or date.today()
        current_fy = today.year + 1 if today.month >= 10 else today.year
        return (
            f"\nThe current date is {today.strftime('%m/%d/%Y')}. The current federal fiscal year is "
            f"{current_fy} (the federal fiscal year runs Oct 1 - Sep 30 and is named for the calendar "
            f"year it ends in, so Fiscal Year {current_fy} runs 10/01/{current_fy - 1} - 09/30/{current_fy}). "
            f"Use {current_fy} directly as 'this fiscal year' and {current_fy - 1} as 'last fiscal "
            f"year' - do not recompute the fiscal year from the date yourself. When populating "
            f"timePeriodFY, use the bare four-digit year (e.g. '{current_fy}'), never the 'FY' prefix."
        )

    @property
    def prompt_cache_enabled(self) -> bool:
        return bool(self.assistant.prompt_cache_enabled)

    @staticmethod
    def prompt_cache_point(assistant: Assistant) -> dict:
        """
        The Converse ``cachePoint`` block for ``assistant``. The 5 minute TTL is Bedrock's default, so ``ttl`` is only
        sent for the 1 hour option (models that cannot extend the TTL, such as Nova, only work with the default).
        """
        cache_point = {"type": "default"}
        if assistant.prompt_cache_ttl == PromptCacheTTL.ONE_HOUR:
            cache_point["ttl"] = PromptCacheTTL.ONE_HOUR.value
        return {"cachePoint": cache_point}

    @staticmethod
    def message_usage_fields(assistant: Assistant, response: dict) -> dict[str, Any]:
        """Token and cache usage from a Converse ``response``, as the fields to save on the Message."""
        usage = response["usage"]
        return {
            "input_tokens": usage["inputTokens"],
            "output_tokens": usage["outputTokens"],
            "cache_read_input_tokens": usage.get("cacheReadInputTokens", 0),
            "cache_write_input_tokens": usage.get("cacheWriteInputTokens", 0),
            "cache_ttl": assistant.prompt_cache_ttl if assistant.prompt_cache_enabled else "",
            "latency": response["metrics"]["latencyMs"],
        }

    @property
    def system_message(self) -> str:
        """Return the active Assistant's system prompt (plus the date context) or the default prompt."""
        if self.assistant.system_prompt:
            return self.assistant.system_prompt.text + self._fiscal_year_date_context(self.as_of)
        return self.DEFAULT_SYSTEM_MESSAGE

    def _system_blocks(self) -> list[dict]:
        return [{"text": self.system_message}]

    def _first_user_content(self, query: str) -> list[dict]:
        """
        Content blocks for the opening user turn.

        Bedrock cannot checkpoint ``toolConfig.tools`` on Nova models, but a checkpoint in the messages covers
        everything before it (tools, system prompt, and any earlier message content). With prompt caching on, a short
        static block and a checkpoint therefore precede the query, which varies per request, so the large static prefix
        is cached.
        """
        if self.prompt_cache_enabled:
            return [{"text": self.PROMPT_CACHE_PREAMBLE}, self.prompt_cache_point(self.assistant), {"text": query}]
        return [{"text": query}]

    @staticmethod
    def _usage_extra(response: dict) -> dict[str, int]:
        """Token usage (including prompt-cache read/write counts) for structured logging."""
        usage = response["usage"]
        return {
            "input_tokens": usage["inputTokens"],
            "output_tokens": usage["outputTokens"],
            "cache_read_input_tokens": usage.get("cacheReadInputTokens", 0),
            "cache_write_input_tokens": usage.get("cacheWriteInputTokens", 0),
        }

    @cached_property
    def inference_config(self) -> dict:
        """
        Controls LLM response behavior.

        Uses the active Assistant's inference configuration when provided; otherwise falls back to defaults.
        Defaults are optimized for deterministic responses.

        Returns:
            Dictionary with inference parameters (temperature, topP, maxTokens, stopSequences).
        """
        if self.assistant.inference_config:
            return {key: value for key, value in self.assistant.inference_config.items() if value is not None}

        # Default configuration for deterministic output.
        return {
            "temperature": 0.0,
            "topP": 1.0,
            "maxTokens": 5000,
            "stopSequences": [],
        }

    @retry_on_throttling
    async def _converse(self, client: Any) -> dict:
        """
        Call Bedrock's converse API, retrying with jittered backoff if AWS throttles the request.

        Retrying here (rather than re-running the whole search) means a transient error late in a conversation does not
        replay earlier iterations, which would consume more of the model's token quota.
        """
        return await client.converse(
            modelId=self.assistant.ai_model.model_id,
            messages=self.messages,
            toolConfig=await self.aget_tool_config(),
            system=self._system_blocks(),
            inferenceConfig=self.inference_config,
        )

    async def search(self, query: str) -> AsyncGenerator[dict[str, str], None]:
        logger.info(
            f"Starting filter search: session={self.session.id}, query_length={len(query)}",
            extra={
                "session_id": str(self.session.id),
                "model_id": self.assistant.ai_model.model_id,
                "query_length": len(query),
            },
        )

        await Message.objects.acreate(session=self.session, role="user", message=query, order=self.message_order)
        self.message_order += 1
        self.messages.append({"role": "user", "content": self._first_user_content(query)})

        async with async_aws_client("bedrock-runtime", config=NO_BOTOCORE_RETRIES_CONFIG) as client:
            response = await self._converse(client)
            self._sanitize_tool_use_input(response["output"]["message"]["content"])
            m = await self._create_message_from_response(response)
            stop_reason = response["stopReason"]
            search_complete = False

            logger.info(
                f"Initial filter search response received: session={self.session.id}, stop_reason={stop_reason}",
                extra={
                    "session_id": str(self.session.id),
                    "model_id": self.assistant.ai_model.model_id,
                    **self._usage_extra(response),
                    "latency_ms": response["metrics"]["latencyMs"],
                    "stop_reason": stop_reason,
                    "iteration": 0,
                    "message_id": m.id,
                    "message_text": m.message,
                },
            )
            while stop_reason == "tool_use" and not search_complete and self.tool_iterations < self.MAX_TOOL_ITERATIONS:
                self.tool_iterations += 1
                tool_requests = [
                    request for request in response["output"]["message"]["content"] if "toolUse" in request
                ]

                async for event in self.handle_tool_use(tool_requests, m):
                    yield event
                    if event.get("type") == "search_complete":
                        search_complete = True

                if search_complete:
                    break

                response = await self._converse(client)
                self._sanitize_tool_use_input(response["output"]["message"]["content"])
                m = await self._create_message_from_response(response)
                stop_reason = response["stopReason"]

                logger.info(
                    f"Filter search response received (iteration {self.tool_iterations}): "
                    f"session={self.session.id}, stop_reason={stop_reason}",
                    extra={
                        "session_id": str(self.session.id),
                        "model_id": self.assistant.ai_model.model_id,
                        **self._usage_extra(response),
                        "latency_ms": response["metrics"]["latencyMs"],
                        "stop_reason": stop_reason,
                        "iteration": self.tool_iterations,
                        "message_id": m.id,
                        "message_text": m.message,
                    },
                )

            if not search_complete:
                async for event in self._aforce_completion(client, query, response, m):
                    yield event
                    if event.get("type") == "search_complete":
                        search_complete = True

        # Calculate total token usage for this search.
        totals = await self.session.messages.aaggregate(
            input_tokens=Sum("input_tokens"), output_tokens=Sum("output_tokens")
        )
        total_input_tokens = totals["input_tokens"] or 0
        total_output_tokens = totals["output_tokens"] or 0
        total_tokens = total_input_tokens + total_output_tokens

        # Log each search.
        logger.info(
            f"Search completed for session {self.session.id}",
            extra={
                "session_id": str(self.session.id),
                "tool_iterations": self.tool_iterations,
                "search_complete": search_complete,
                "total_input_tokens": total_input_tokens,
                "total_output_tokens": total_output_tokens,
                "total_tokens": total_tokens,
            },
        )

        if not search_complete:
            raise RuntimeError(f"Filter search session {self.session.id} ended without completing")

    async def _aforce_completion(
        self, client: Any, query: str, response: dict, message: Message
    ) -> AsyncGenerator[dict, None]:
        """Force the completion tool after the main loop ends without it."""
        if response["stopReason"] == "tool_use":
            pending = [request for request in response["output"]["message"]["content"] if "toolUse" in request]

            async for event in self.handle_tool_use(pending, message):
                yield event
                if event.get("type") == "search_complete":
                    return

        logger.info(
            f"Search not complete after {self.tool_iterations} tool iterations. "
            f"Force calling {self.COMPLETION_TOOL_NAME}."
        )
        model_message = (
            f"Search is not complete and {self.COMPLETION_TOOL_NAME} was never called. As a last resort, "
            f'extract a single relevant keyword from the user\'s original query ("{query}") and call '
            f"{self.COMPLETION_TOOL_NAME} using that keyword."
        )

        await Message.objects.acreate(
            session=self.session, role="user", message=model_message, order=self.message_order
        )
        self.message_order += 1

        # Converse requires alternating roles, so merge into a trailing toolResult user turn.
        if self.messages[-1]["role"] == "user":
            self.messages[-1]["content"].append({"text": model_message})
        else:
            self.messages.append({"role": "user", "content": [{"text": model_message}]})

        response = await client.converse(
            modelId=self.assistant.ai_model.model_id,
            messages=self.messages,
            toolConfig={**await self.aget_tool_config(), "toolChoice": {"tool": {"name": self.COMPLETION_TOOL_NAME}}},
            system=self._system_blocks(),
            inferenceConfig=self.inference_config,
        )
        logger.info(
            f"Forced completion response received: session={self.session.id}",
            extra={"session_id": str(self.session.id), **self._usage_extra(response)},
        )
        self._sanitize_tool_use_input(response["output"]["message"]["content"])

        forced_message = await self._create_message_from_response(response)
        tool_requests = [request for request in response["output"]["message"]["content"] if "toolUse" in request]

        async for event in self.handle_tool_use(tool_requests, forced_message):
            yield event

    async def handle_tool_use(self, tool_requests: list[dict], message: Message) -> AsyncGenerator[dict, None]:
        tool_result_message = {"role": "user", "content": []}
        for tool_request in tool_requests:
            tool_use = tool_request["toolUse"]
            t = await ToolUse.objects.acreate(
                name=tool_use["name"], tool_input=tool_use["input"], message=message, result=""
            )
            tool = self.tools_by_name[tool_use["name"]]

            yield {
                "search_id": self.search_id,
                "type": "tool_start",
                "tool_use_id": str(t.id),
                "message": tool.logging(tool_use["input"]),
            }

            tool_start_time = time.time()
            try:
                tool_kwargs = tool_use["input"]
                if tool.description.name == self.COMPLETION_TOOL_NAME:
                    tool_kwargs = {**tool_kwargs, "smartAssistSearchId": self.search_id}
                tool_output = await tool.function(**tool_kwargs)
                execution_time_ms = (time.time() - tool_start_time) * 1000
                result = tool_output.model_dump(exclude_none=True)
                t.result = result
                await t.asave()

                logger.info(
                    f"Filter search tool execution successful: tool={tool.description.name}, "
                    f"execution_time_ms={execution_time_ms:.3f}",
                    extra={
                        "tool_name": tool.description.name,
                        "execution_time_ms": execution_time_ms,
                        "session_id": str(self.session.id),
                        "has_error": "error" in result.get("results", {}),
                        "tool_use_id": t.id,
                        "tool_input": t.tool_input,
                        "tool_result": t.result,
                    },
                )

                completion_event = None
                if tool.description.name == self.COMPLETION_TOOL_NAME:
                    await self._record_search(final_filter_hash=result["results"]["hash"])
                    completion_event = {
                        "search_id": self.search_id,
                        "type": "search_complete",
                        "result": result["results"]["hash"],
                        "message": "Search complete.",
                    }

                yield {
                    "search_id": self.search_id,
                    "type": "tool_complete",
                    "tool_use_id": str(t.id),
                    "message": "Success.",
                }
                tool_result = {"toolUseId": tool_use["toolUseId"], "content": [{"json": result}]}
                tool_result_message["content"].append({"toolResult": tool_result})

                if completion_event:
                    yield completion_event
            except Exception as e:
                execution_time_ms = (time.time() - tool_start_time) * 1000
                is_known_error = isinstance(e, ToolUseRuntimeError)
                error_message = e.user_message if is_known_error else "Tool execution failed."
                model_detail = e.model_detail if is_known_error else str(e)
                instructions = e.instructions if is_known_error else GENERIC_TOOL_FAILURE_INSTRUCTIONS
                error_result = {"error": model_detail}
                if instructions:
                    error_result["instructions"] = instructions
                t.result = error_result
                await t.asave()

                log = logger.warning if is_known_error else logger.error
                log(
                    f"Filter search tool execution failed: tool={tool.description.name}, "
                    f"execution_time_ms={execution_time_ms:.3f}, error={str(e)}",
                    extra={
                        "tool_name": tool.description.name,
                        "execution_time_ms": execution_time_ms,
                        "session_id": str(self.session.id),
                        "error": str(e),
                        "tool_use_id": t.id,
                        "tool_input": t.tool_input,
                        "tool_result": t.result,
                    },
                    exc_info=not is_known_error,
                )

                yield {
                    "search_id": self.search_id,
                    "type": "tool_error",
                    "tool_use_id": str(t.id),
                    "message": error_message,
                }
                tool_result = {"toolUseId": tool_use["toolUseId"], "content": [{"json": error_result}]}
                tool_result_message["content"].append({"toolResult": tool_result})
        self.messages.append(tool_result_message)
