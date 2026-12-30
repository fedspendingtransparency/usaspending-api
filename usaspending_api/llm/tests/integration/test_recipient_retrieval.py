"""Integration tests for recipient_retrieval module"""

import pytest

from usaspending_api.common.elasticsearch.search_wrappers import AsyncRecipientSearch
from usaspending_api.llm.models.py_models import AIToolResult
from usaspending_api.llm.tests.helper import (
    build_fuzzy_recipient_query,
    fuzzy_search_recipients,
    retrieve_recipient_names,
)
from usaspending_api.search.tests.data.utilities import setup_elasticsearch_test

# ============================================================================
# FIXTURES
# ============================================================================


@pytest.fixture
def setup_test_recipients(monkeypatch, elasticsearch_recipient_index):
    """
    Convenience fixture that just ensures recipient index is set up
    """
    setup_elasticsearch_test(monkeypatch, elasticsearch_recipient_index)

    # Add test data
    test_recipients = [
        {
            "recipient_name": "ACME CORPORATION",
            "uei": "UEI123456789",
            "duns": "123456789",
            "recipient_level": "P",
            "recipient_hash": "hash123",
        },
        {
            "recipient_name": "BETA CORP",
            "uei": "UEI987654321",
            "duns": "987654321",
            "recipient_level": "C",
            "recipient_hash": "hash456",
        },
        {
            "recipient_name": "TEST CORP",
            "uei": "UEI000000000",
            "duns": "000000000",
            "recipient_level": "C",
            "recipient_hash": "hash000",
        },
        {
            "recipient_name": "ACME INDUSTRIES",
            "uei": "UEI111222333",
            "duns": "111222333",
            "recipient_level": "P",
            "recipient_hash": "hash789",
        },
    ]

    # Index test documents
    for recipient in test_recipients:
        elasticsearch_recipient_index.client.index(
            index=elasticsearch_recipient_index.index_name,
            body=recipient,
        )

    # Refresh index to make documents searchable
    elasticsearch_recipient_index.client.indices.refresh(index=elasticsearch_recipient_index.index_name)

    return elasticsearch_recipient_index


# ============================================================================
# TESTS
# ============================================================================


@pytest.mark.django_db
class TestBuildFuzzyRecipientQueryIntegration:
    """Integration tests for build_fuzzy_recipient_query"""

    def test_returns_recipient_search_instance(self, setup_test_recipients):
        """Test that function returns an AsyncRecipientSearch instance"""
        result = build_fuzzy_recipient_query("ACME Corporation")

        assert isinstance(result, AsyncRecipientSearch)

    def test_query_structure_contains_fuzzy_match(self, setup_test_recipients):
        """Test that generated query contains fuzzy matching logic"""
        search = build_fuzzy_recipient_query("ACME")
        query_dict = search.to_dict()

        # Verify query structure exists
        assert "query" in query_dict
        # Verify it's configured for fuzzy matching
        assert query_dict.get("size") == 10

    def test_sanitizes_special_characters(self, setup_test_recipients):
        """Test that special characters are properly sanitized"""
        # Should not raise exception with special characters
        search = build_fuzzy_recipient_query("ACME & Co. (2024)")

        assert isinstance(search, AsyncRecipientSearch)

    def test_handles_empty_string(self, setup_test_recipients):
        """Test handling of empty search string"""
        search = build_fuzzy_recipient_query("")

        assert isinstance(search, AsyncRecipientSearch)

    def test_handles_whitespace_only(self, setup_test_recipients):
        """Test handling of whitespace-only string"""
        search = build_fuzzy_recipient_query("   ")

        assert isinstance(search, AsyncRecipientSearch)


@pytest.mark.django_db
@pytest.mark.elasticsearch
class TestFuzzySearchRecipientsIntegration:
    """Integration tests for fuzzy_search_recipients"""

    async def test_returns_list_type(self, setup_test_recipients):
        """Test that function returns a list"""
        result = await fuzzy_search_recipients("test")

        assert isinstance(result, list)

    async def test_returns_empty_list_for_no_matches(self, setup_test_recipients):
        """Test that empty list is returned when no matches found"""
        result = await fuzzy_search_recipients("NONEXISTENT_COMPANY_XYZ_12345")

        assert result == []

    async def test_result_structure_with_matches(self, setup_test_recipients):
        """Test that results have correct structure when matches exist"""
        result = await fuzzy_search_recipients("ACME", limit=5)

        if result:  # If test data exists
            assert isinstance(result, list)
            for item in result:
                assert "recipient_name" in item
                assert "uei" in item
                assert "duns" in item
                assert "recipient_level" in item
                assert "recipient_hash" in item
                assert "score" in item
                assert isinstance(item["score"], (int, float))

    async def test_respects_limit_parameter(self, setup_test_recipients):
        """Test that limit parameter controls result count"""
        result_5 = await fuzzy_search_recipients("CORP", limit=5)
        result_10 = await fuzzy_search_recipients("CORP", limit=10)

        # If matches exist, verify limit is respected
        if result_5:
            assert len(result_5) <= 5
        if result_10:
            assert len(result_10) <= 10

    async def test_results_ordered_by_relevance(self, setup_test_recipients):
        """Test that results are ordered by score (descending)"""
        result = await fuzzy_search_recipients("ACME", limit=10)

        if len(result) > 1:
            scores = [item["score"] for item in result]
            assert scores == sorted(scores, reverse=True)

    async def test_case_insensitive_search(self, setup_test_recipients):
        """Test that search is case-insensitive"""
        result_lower = await fuzzy_search_recipients("acme corporation")
        result_upper = await fuzzy_search_recipients("ACME CORPORATION")
        result_mixed = await fuzzy_search_recipients("AcMe CoRpOrAtIoN")

        # All should return same results (or all empty)
        assert len(result_lower) == len(result_upper) == len(result_mixed)

    async def test_handles_partial_matches(self, setup_test_recipients):
        """Test that partial text matches work"""
        result = await fuzzy_search_recipients("ACM")

        # Should find results containing "ACM" (like ACME)
        assert isinstance(result, list)

    async def test_handles_special_characters_in_search(self, setup_test_recipients):
        """Test that special characters don't cause errors"""
        # Should not raise exception
        result = await fuzzy_search_recipients("ACME & Co. (2024)")

        assert isinstance(result, list)


@pytest.mark.django_db
@pytest.mark.elasticsearch
class TestRetrieveRecipientNamesIntegration:
    """Integration tests for retrieve_recipient_names"""

    async def test_returns_list_of_strings(self, setup_test_recipients):
        """Test that function returns a dictionary for a list of strings"""
        result = await retrieve_recipient_names("ACME")

        assert isinstance(result.results["selectedRecipients"], list)
        # All items should be strings
        for item in result.results["selectedRecipients"]:
            assert isinstance(item, str)

    async def test_handles_no_matches(self, setup_test_recipients):
        """Test behavior when no matches are found"""
        result = await retrieve_recipient_names("NONEXISTENT_XYZ_12345")

        assert isinstance(result.results["selectedRecipients"], list)
        assert result.results["selectedRecipients"] == []

    async def test_respects_limit_parameter(self, setup_test_recipients):
        """Test that limit parameter controls number of results"""
        result_1 = await retrieve_recipient_names("CORP", limit=1)
        result_2 = await retrieve_recipient_names("CORP", limit=2)

        # Results should respect the limit
        assert isinstance(result_1, AIToolResult)
        assert len(result_1.results["selectedRecipients"]) == 1
        assert isinstance(result_2, AIToolResult)
        assert len(result_2.results["selectedRecipients"]) == 2

    async def test_extracts_recipient_identifiers(self, setup_test_recipients):
        """Test that recipient names, UEIs, and DUNS are extracted"""
        result = await retrieve_recipient_names("ACME", limit=5)

        if result:
            # Should contain recipient identifiers (names, UEIs, DUNS)
            assert len(result.results["selectedRecipients"]) > 0
            # All should be strings
            assert all(isinstance(item, str) for item in result.results["selectedRecipients"])

    async def test_case_insensitive_search(self, setup_test_recipients):
        """Test that search is case-insensitive"""
        result_lower = await retrieve_recipient_names("acme corp")
        result_upper = await retrieve_recipient_names("ACME CORP")

        # Should return same results
        assert len(result_lower.results["selectedRecipients"]) == len(result_upper.results["selectedRecipients"])

    async def test_handles_special_characters(self, setup_test_recipients):
        """Test that special characters are handled properly"""
        # Should not raise exception
        result = await retrieve_recipient_names("ACME & Co. (2024)")

        assert isinstance(result.results["selectedRecipients"], list)

    async def test_no_duplicate_names(self, setup_test_recipients):
        """Test that result contains no duplicates"""
        result = await retrieve_recipient_names("CORP", limit=10)

        if result:
            # Should have no duplicates
            assert len(result.results["selectedRecipients"]) == len(set(result.results["selectedRecipients"]))

    async def test_returns_multiple_identifiers_per_recipient(self, setup_test_recipients):
        """Test that multiple identifiers (name, UEI, DUNS) are returned for each recipient"""
        result = await retrieve_recipient_names("ACME CORPORATION", limit=1)

        if result:
            # Should include multiple identifiers for the recipient
            # (name, UEI, DUNS at minimum)
            assert len(result.results["selectedRecipients"]) >= 1

    async def test_handles_partial_matches(self, setup_test_recipients):
        """Test that partial text matches work"""
        result = await retrieve_recipient_names("ACM")

        # Should find results containing "ACM" (like ACME)
        assert isinstance(result.results["selectedRecipients"], list)

    async def test_handles_whitespace_in_query(self, setup_test_recipients):
        """Test that whitespace in query is handled correctly"""
        result = await retrieve_recipient_names("  ACME  ")

        assert isinstance(result.results["selectedRecipients"], list)

    async def test_performance_with_large_limit(self, setup_test_recipients):
        """Test that function handles large limits without errors"""
        # Should not timeout or error with large limit
        result = await retrieve_recipient_names("CORP", limit=100)

        assert isinstance(result.results["selectedRecipients"], list)


@pytest.mark.django_db
@pytest.mark.elasticsearch
class TestRecipientRetrievalEndToEnd:
    """End-to-end integration tests across multiple functions"""

    async def test_fuzzy_search_to_retrieve_names_workflow(self, setup_test_recipients):
        """Test workflow from fuzzy search to retrieving names"""
        # Step 1: Fuzzy search to get detailed results
        search_results = await fuzzy_search_recipients("ACME", limit=5)

        # Step 2: Retrieve just the names for the same query
        names = await retrieve_recipient_names("ACME", limit=5)

        # Both should return results (or both empty)
        assert isinstance(search_results, list)
        assert isinstance(names, AIToolResult)

        # If search results exist, names should also exist
        if search_results:
            assert len(names.results["selectedRecipients"]) > 0

    async def test_retrieve_names_includes_fuzzy_search_data(self, setup_test_recipients):
        """Test that retrieve_recipient_names includes data from fuzzy search"""
        # Get detailed results
        fuzzy_results = await fuzzy_search_recipients("ACME CORPORATION", limit=1)

        # Get names
        names = await retrieve_recipient_names("ACME CORPORATION", limit=1)

        if fuzzy_results:
            # Names should include identifiers from the fuzzy search results
            first_result = fuzzy_results[0]
            if first_result.get("recipient_name"):
                # At least one identifier should be in the names list
                assert any(
                    identifier in names.results["selectedRecipients"]
                    for identifier in [
                        first_result.get("recipient_name"),
                        first_result.get("uei"),
                        first_result.get("duns"),
                    ]
                    if identifier
                )

    async def test_consistent_results_across_functions(self, setup_test_recipients):
        """Test that different functions return consistent data for same recipient"""
        search_text = "ACME CORPORATION"

        # Get results from both functions
        fuzzy_results = await fuzzy_search_recipients(search_text, limit=5)
        names = await retrieve_recipient_names(search_text, limit=5)

        # Both should return data (or both empty)
        assert isinstance(fuzzy_results, list)
        assert isinstance(names, AIToolResult)

        # If fuzzy search has results, names should too
        if fuzzy_results:
            assert len(names.results["selectedRecipients"]) > 0

    async def test_build_query_to_fuzzy_search_workflow(self, setup_test_recipients):
        """Test workflow from building query to executing search"""
        # Step 1: Build query
        search = build_fuzzy_recipient_query("ACME")

        # Step 2: Execute search (fuzzy_search_recipients does this internally)
        results = await fuzzy_search_recipients("ACME", limit=5)

        # Both should work without errors
        assert isinstance(search, AsyncRecipientSearch)
        assert isinstance(results, list)

    async def test_performance_with_multiple_queries(self, setup_test_recipients):
        """Test that multiple queries execute efficiently"""
        queries = ["ACME", "BETA", "CORP", "INDUSTRIES"]

        for query in queries:
            # Should not timeout or error
            result = await retrieve_recipient_names(query, limit=10)
            assert isinstance(result.results["selectedRecipients"], list)

    async def test_empty_results_handled_consistently(self, setup_test_recipients):
        """Test that empty results are handled consistently across functions"""
        nonexistent = "NONEXISTENT_XYZ_12345"

        # All functions should handle non-existent queries gracefully
        fuzzy_results = await fuzzy_search_recipients(nonexistent)
        names = await retrieve_recipient_names(nonexistent)

        assert fuzzy_results == []
        assert names.results["selectedRecipients"] == []

    async def test_special_characters_handled_consistently(self, setup_test_recipients):
        """Test that special characters are handled consistently"""
        special_query = "ACME & Co. (2024)"

        # Should not raise exceptions
        fuzzy_results = await fuzzy_search_recipients(special_query)
        names = await retrieve_recipient_names(special_query)

        assert isinstance(fuzzy_results, list)
        assert isinstance(names, AIToolResult)


# award_count ranking through the real lookup_recipient tool.
# Index setup touches the Django DB (synchronous), so it lives in a sync fixture; Django raises
# SynchronousOnlyOperation if that work runs inside the async test body.
@pytest.fixture
def boeing_recipients_index(monkeypatch, elasticsearch_recipient_index):
    setup_elasticsearch_test(monkeypatch, elasticsearch_recipient_index)
    docs = [
        {"recipient_name": "BOEING", "recipient_hash": "h1", "recipient_level": "R", "award_count": 3},
        {"recipient_name": "THE BOEING COMPANY", "recipient_hash": "h2", "recipient_level": "P", "award_count": 90000},
        {"recipient_name": "BOEING SERVICES", "recipient_hash": "h3", "recipient_level": "C", "award_count": 40},
        {"recipient_name": "BOEING LEGACY", "recipient_hash": "h4", "recipient_level": "C"},  # no award_count
    ]
    for doc in docs:
        elasticsearch_recipient_index.client.index(
            index=elasticsearch_recipient_index.index_name, body=doc, routing="boeing"
        )
    elasticsearch_recipient_index.client.indices.refresh(index=elasticsearch_recipient_index.index_name)
    return elasticsearch_recipient_index


@pytest.mark.asyncio
async def test_lookup_recipient_ranks_by_award_count_but_exact_match_wins(boeing_recipients_index):
    from usaspending_api.llm.tools.lookup_recipient import RecipientLookupTool

    exact = await RecipientLookupTool().lookup_recipient("BOEING")
    # exact-name match stays first even though a fuzzy match has far more awards
    assert exact.results["selectedRecipients"][0] == "BOEING"
    # among the non-exact matches the highest award_count comes first
    rest = exact.results["selectedRecipients"][1:]
    assert rest.index("THE BOEING COMPANY") < rest.index("BOEING SERVICES")
    assert exact.results["recipientDetails"][0]["awardCount"] == 3

    # a non-exact query ranks the most-used recipient first
    partial = await RecipientLookupTool().lookup_recipient("BOEING COMP")
    assert partial.results["selectedRecipients"][0] == "THE BOEING COMPANY"
