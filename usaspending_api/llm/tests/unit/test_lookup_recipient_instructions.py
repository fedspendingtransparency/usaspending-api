import pytest

from usaspending_api.llm.tools.lookup_recipient import (
    AWARD_COUNT_BOOST_WEIGHT,
    EXACT_MATCH_WEIGHT,
    IDENTIFIER_MATCH_INSTRUCTIONS,
    NO_RECIPIENT_INSTRUCTIONS,
    RECIPIENT_NAMES_INSTRUCTIONS,
    RecipientLookupTool,
)
from usaspending_api.recipient.v2.lookups import SPECIAL_CASES


class TestRecipientInstructions:
    def test_no_recipients_is_not_an_error_and_points_to_recipient_types(self):
        instructions = RecipientLookupTool._build_instructions(0, is_identifier_match=False)

        assert instructions == NO_RECIPIENT_INSTRUCTIONS
        assert "not an error" in instructions
        assert "list_recipient_types" in instructions

    def test_no_recipients_points_award_identifiers_to_lookup_award(self):
        instructions = RecipientLookupTool._build_instructions(0, is_identifier_match=False)

        assert "lookup_award" in instructions
        assert "Do not repeat the same query" in instructions

    def test_exact_identifier_match_is_used_as_returned(self):
        instructions = RecipientLookupTool._build_instructions(1, is_identifier_match=True)

        assert instructions == IDENTIFIER_MATCH_INSTRUCTIONS

    @pytest.mark.parametrize("recipient_count", [1, 3])
    def test_names_are_candidates_to_choose_from(self, recipient_count):
        # Even a single name is a fuzzy match to confirm, since only an identifier hit is unambiguous
        instructions = RecipientLookupTool._build_instructions(recipient_count, is_identifier_match=False)

        assert instructions == RECIPIENT_NAMES_INSTRUCTIONS
        assert "Do not include every result" in instructions


class TestRecipientAwardCountRanking:
    """The lookup ranks by text relevance plus a log-scaled award_count boost."""

    def test_query_scales_text_score_by_log_award_count_and_adds_exact_weight(self):
        outer = RecipientLookupTool()._build_search("BOEING", 10).to_dict()["query"]["function_score"]
        assert outer["score_mode"] == "sum" and outer["boost_mode"] == "sum"
        exact = outer["functions"][0]
        assert exact["weight"] == EXACT_MATCH_WEIGHT
        assert {"term": {"recipient_name.keyword": "BOEING"}} in exact["filter"]["bool"]["should"]

        # popularity multiplies the text score by (1 + weight * log10(1 + award_count)) so it scales with relevance
        inner = outer["query"]["function_score"]
        assert inner["boost_mode"] == "multiply" and inner["score_mode"] == "sum"
        base, popularity = inner["functions"]
        assert base == {"weight": 1}
        factor = popularity["field_value_factor"]
        assert factor["field"] == "award_count" and factor["modifier"] == "log1p" and factor["missing"] == 0
        assert popularity["weight"] == AWARD_COUNT_BOOST_WEIGHT
        # placeholder recipients are excluded from the popularity boost
        assert popularity["filter"]["bool"]["must_not"] == [{"terms": {"recipient_name.keyword": SPECIAL_CASES}}]

    def test_details_returned_in_ranked_order_with_award_counts(self):
        class Hit:
            def __init__(self, data):
                self.data = data

            def to_dict(self):
                return self.data

        class Response:
            hits = [
                Hit({"recipient_name": "BOEING CO", "award_count": 500, "recipient_level": "C"}),
                Hit({"recipient_name": "BOEING CO", "award_count": 1, "recipient_level": "R"}),
                Hit({"recipient_name": "BOEING SERVICES"}),
            ]

        result = RecipientLookupTool()._extract_recipient_names(Response(), "BOEING")

        assert result["selectedRecipients"] == ["BOEING CO", "BOEING SERVICES"]
        assert [d["awardCount"] for d in result["recipientDetails"]] == [500, 0]
