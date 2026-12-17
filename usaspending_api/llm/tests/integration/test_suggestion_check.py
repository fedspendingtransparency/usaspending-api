from unittest.mock import AsyncMock, Mock, patch

import pytest

from usaspending_api.llm.assistants.query_review import QueryReview
from usaspending_api.llm.assistants.suggestion_check import SuggestionCheck
from usaspending_api.llm.models.db_models import Assistant, Session
from usaspending_api.llm.models.py_models import QueryReviewDecision
from usaspending_api.llm.tools.submit_suggestion_check import submit_suggestion_check_tool

QUERY = "what are the top 10 recipients for the dod?"
SUGGESTIONS = [
    "Awards from the Department of Defense to Lockheed Martin",
    "Awards from the Department of Defense over $10 million",
    "Awards from the Department of Defense in the past year",
]


@pytest.fixture
def check_assistant():
    assistant = Mock(spec=Assistant)
    assistant.ai_model = Mock(model_id="amazon.nova-pro-v1:0")
    assistant.system_prompt = Mock(text="You check suggestions.")
    assistant.inference_config = {"temperature": 0.0, "maxTokens": 200, "stopSequences": []}
    return assistant


@pytest.fixture
def mock_bedrock_client():
    client = AsyncMock()
    with patch("usaspending_api.common.helpers.aws_helpers.aioboto3.Session") as mock_boto_session:
        mock_boto_session.return_value.client.return_value.__aenter__.return_value = client
        yield client


@pytest.fixture
def no_db_writes():
    session = Mock(spec=Session, id="33333333-3333-3333-3333-333333333333")
    with (
        patch(
            "usaspending_api.llm.assistants.suggestion_check.Session.objects.acreate",
            new_callable=AsyncMock,
            return_value=session,
        ),
        patch("usaspending_api.llm.assistants.suggestion_check.Message.objects.acreate", new_callable=AsyncMock),
        patch("usaspending_api.llm.assistants.suggestion_check.finish_session", new_callable=AsyncMock) as finish,
    ):
        yield finish


def _bedrock_response(answer: dict | None) -> dict:
    content = [{"text": "ok"}]
    if answer is not None:
        content = [{"toolUse": {"toolUseId": "t1", "name": "submit_suggestion_check", "input": answer}}]
    return {
        "output": {"message": {"role": "assistant", "content": content}},
        "usage": {"inputTokens": 10, "outputTokens": 5},
        "metrics": {"latencyMs": 100},
        "stopReason": "tool_use" if answer is not None else "end_turn",
    }


@pytest.mark.asyncio
async def test_flagged_suggestions_are_dropped(check_assistant, mock_bedrock_client, no_db_writes):
    mock_bedrock_client.converse.return_value = _bedrock_response({"flagged": [0]})
    result = await SuggestionCheck(check_assistant).safe_suggestions(QUERY, SUGGESTIONS)
    assert result == SUGGESTIONS[1:]
    no_db_writes.assert_awaited_once()


@pytest.mark.asyncio
async def test_nothing_flagged_keeps_every_suggestion(check_assistant, mock_bedrock_client, no_db_writes):
    mock_bedrock_client.converse.return_value = _bedrock_response({"flagged": []})
    assert await SuggestionCheck(check_assistant).safe_suggestions(QUERY, SUGGESTIONS) == SUGGESTIONS


@pytest.mark.asyncio
async def test_no_suggestions_skips_the_model_call(check_assistant, mock_bedrock_client, no_db_writes):
    assert await SuggestionCheck(check_assistant).safe_suggestions(QUERY, []) == []
    mock_bedrock_client.converse.assert_not_called()


@pytest.mark.asyncio
async def test_missing_assistant_drops_everything(mock_bedrock_client, no_db_writes):
    assert await SuggestionCheck(None).safe_suggestions(QUERY, SUGGESTIONS) == []
    mock_bedrock_client.converse.assert_not_called()


@pytest.mark.asyncio
async def test_model_error_drops_everything(check_assistant, mock_bedrock_client, no_db_writes):
    mock_bedrock_client.converse.side_effect = RuntimeError("bedrock is down")
    assert await SuggestionCheck(check_assistant).safe_suggestions(QUERY, SUGGESTIONS) == []
    no_db_writes.assert_awaited_once()


@pytest.mark.asyncio
async def test_no_answer_drops_everything(check_assistant, mock_bedrock_client, no_db_writes):
    mock_bedrock_client.converse.return_value = _bedrock_response(None)
    assert await SuggestionCheck(check_assistant).safe_suggestions(QUERY, SUGGESTIONS) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [{"flagged": [7]}, {"flagged": ["first"]}, {"flagged": [-1]}])
async def test_untrustworthy_answer_drops_everything(check_assistant, mock_bedrock_client, no_db_writes, answer):
    mock_bedrock_client.converse.return_value = _bedrock_response(answer)
    assert await SuggestionCheck(check_assistant).safe_suggestions(QUERY, SUGGESTIONS) == []


def test_check_tool_is_forced(check_assistant):
    tool_config = SuggestionCheck(check_assistant).tool_config
    assert tool_config["toolChoice"] == {"tool": {"name": submit_suggestion_check_tool.description.name}}


@pytest.mark.asyncio
async def test_review_returns_only_the_vetted_suggestions():
    check = Mock(spec=SuggestionCheck)
    check.safe_suggestions = AsyncMock(return_value=SUGGESTIONS[1:])
    review = QueryReview(Mock(spec=Assistant), Mock(spec=Session, search_id=None), suggestion_check=check)
    decision = {
        "verdict": "out_of_scope",
        "message": "Smart Assist sets search filters and can't rank recipients.",
        "out_of_scope_reason": "Ranking",
        "suggestions": SUGGESTIONS,
    }
    with patch.object(QueryReview, "_decide", new_callable=AsyncMock) as decide:
        decide.return_value = QueryReview.build_output(QueryReviewDecision(**decision), None)
        output = await review.evaluate(QUERY)
    check.safe_suggestions.assert_awaited_once_with(QUERY, SUGGESTIONS)
    assert output.suggestions == SUGGESTIONS[1:]


@pytest.mark.asyncio
async def test_review_without_a_check_drops_suggestions():
    review = QueryReview(Mock(spec=Assistant), Mock(spec=Session, search_id=None))
    with patch.object(QueryReview, "_decide", new_callable=AsyncMock) as decide:
        decide.return_value = Mock(suggestions=list(SUGGESTIONS))
        output = await review.evaluate(QUERY)
    assert output.suggestions == []
