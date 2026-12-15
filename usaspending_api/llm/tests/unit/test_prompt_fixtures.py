"""Guidance that cannot be checked without a model call is pinned here, so that editing a prompt does not silently
drop it. The behavior itself is covered by the eval cases."""

import yaml
from django.conf import settings

FIXTURES = settings.APP_DIR / "llm" / "fixtures"


def _prompt_text(name: str) -> str:
    prompts = yaml.safe_load((FIXTURES / "prompts.yaml").read_text(encoding="utf8"))
    return " ".join(next(p for p in prompts if p["fields"]["name"] == name)["fields"]["text"].split())


def test_query_review_does_not_turn_an_agency_into_a_topic():
    text = _prompt_text("query-review-v1")

    assert 'Never turn it into "Awards mentioning <acronym>"' in text
    assert "full official name" in text
    assert "leave the acronym as written" in text
    assert "When the acronym is also an ordinary word, as ICE is" in text


def test_query_review_keeps_award_types_and_does_not_reword_aggregation_questions():
    text = _prompt_text("query-review-v1")

    assert 'Never replace a specific award type with the generic word "Awards"' in text
    assert "Do not reword them" in text
    assert "you are not told today's date" in text


def test_query_review_rejects_rarely_and_only_real_comparisons():
    text = _prompt_text("query-review-v1")

    assert "It is a last resort" in text
    assert 'Do not rewrite it as "Awards mentioning <topic>"' in text
    assert "it is one search with several values, so it is answerable" in text
    assert "Never put a company, agency, person or place in the rewrite that the user did not name" in text


def test_query_review_spells_out_abbreviations_in_topic_rewrites():
    text = _prompt_text("query-review-v1")

    assert 'spell out any abbreviation in full: "AI" becomes "artificial intelligence"' in text


def test_query_review_v2_treats_alternatives_and_exclusions_as_one_search():
    text = _prompt_text("query-review-v2")

    assert "Alternatives or exclusions across different kinds of filter" in text
    assert 'Keep the user\'s "or", "either", "except", "not" and "excluding" wording in rewritten_query' in text
    # everything v1 pinned still holds
    assert "It is a last resort" in text
    assert "Comparisons are out_of_scope" in text


def test_filter_search_v4_says_when_to_use_the_filter_expression():
    text = _prompt_text("filter-preference-v4")

    assert 'you MUST combine them with filterExpression op "or"' in text
    assert "never as separate top-level filters" in text
    assert "A topic with only one fitting way" in text
    assert "Also use filterExpression when the user asks for alternatives of different kinds" in text
    assert "Never use it just to be thorough" in text
    assert "recipientType at the top level" in text


def test_active_assistants_use_the_expected_prompts_and_model():
    assistants = yaml.safe_load((FIXTURES / "assistants.yaml").read_text(encoding="utf8"))
    active = {a["fields"]["name"]: a["fields"] for a in assistants if a["fields"]["is_active"]}

    assert active["filter-search"]["system_prompt"] == 5  # filter-preference-v4
    assert active["query-review"]["system_prompt"] == 6  # query-review-v2
    assert {active["filter-search"]["ai_model"], active["query-review"]["ai_model"]} == {1}  # claude 4.5


def test_filter_search_v4_keeps_a_keyword_whole_and_specific():
    text = _prompt_text("filter-preference-v4")

    assert "A keyword is a phrase that names the whole concept, never one word of it" in text
    assert "do not split it into its words" in text
    assert "never for a generic word" in text
