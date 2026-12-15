import logging
from typing import Any

from opensearchpy.helpers.query import Q as ES_Q

from usaspending_api.common.elasticsearch.search_wrappers import AsyncRecipientSearch
from usaspending_api.llm.models.py_models import AITool, AIToolDescription, AIToolResult
from usaspending_api.llm.tools.exceptions import InvalidToolInputError
from usaspending_api.recipient.v2.lookups import SPECIAL_CASES
from usaspending_api.search.v2.es_sanitization import es_sanitize

logger = logging.getLogger(__name__)

# Multiplier k in text_score * (1 + k * log10(1 + award_count)); 0.2 chosen by checking known recipients locally
AWARD_COUNT_BOOST_WEIGHT = 0.2
EXACT_MATCH_WEIGHT = 10000.0

RECIPIENT_NAMES_INSTRUCTIONS = (
    "These names are fuzzy matches ordered by relevance, and many are unrelated businesses or people with a similar "
    "name. Use only the names that refer to what the user named: usually the single best match for each recipient "
    "they named, plus another only when it is clearly the same organization under another legal name or the user "
    "asked for related entities. Do not include every result. Use the names exactly as returned in selectedRecipients. "
    "Results are ranked by text relevance, raised for recipients with more awards, with exact name matches "
    "first. recipientDetails gives each name's awardCount (an approximate count from the last index load, used for "
    "ranking only): a name with a far higher awardCount than similarly named results is usually the main recipient "
    "the user means, but still include other results that are clearly the same organization. Generic placeholders "
    "such as MULTIPLE RECIPIENTS or REDACTED DUE TO PII are not real organizations and get no ranking boost, so "
    "ignore their awardCount and do not select them unless the user asked for one."
)
IDENTIFIER_MATCH_INSTRUCTIONS = (
    "The query matched this identifier exactly, so it is the recipient. Use it as returned in selectedRecipients."
)
NO_RECIPIENT_INSTRUCTIONS = (
    "No recipient matched this query. This is not an error. Do not repeat the same query, and do not use a name that "
    "was not returned. If the query is an award identifier (a contract number, PIID, FAIN, or award number) rather "
    "than a recipient, use lookup_award instead. If the user was describing a kind of recipient (such as small "
    "businesses or universities) rather than naming one, use list_recipient_types instead. Otherwise leave the "
    "recipient filter out and continue with the other filters."
)


class RecipientLookupTool:
    """Tool for looking up recipients in OpenSearch with fuzzy matching support."""

    RECIPIENT_SOURCE_FIELDS = [
        "recipient_name",
        "uei",
        "duns",
        "recipient_level",
        "recipient_hash",
        "award_count",
    ]

    async def lookup_recipient(
        self,
        query: str,
        top_k: int = 10,
    ) -> AIToolResult:
        """
        Search for recipients by name, uei, duns, and return recipient names.
        """
        if not query or not query.strip():
            raise InvalidToolInputError("Query cannot be empty")

        top_k = max(1, min(top_k, 100))
        query_upper = es_sanitize(query).strip().upper()

        logger.info(
            f"Starting recipient lookup: query='{query}', top_k={top_k}",
            extra={"query": query, "top_k": top_k},
        )

        search = self._build_search(query_upper, top_k)
        try:
            logger.debug(f"Executing OpenSearch query for recipient: query='{query}'")
            response = await search.handle_execute()
            logger.info(
                f"OpenSearch query successful: query='{query}', hits={len(response.hits)}",
                extra={"query": query, "hits_count": len(response.hits)},
            )
        except Exception as exception:
            logger.error(f"OpenSearch query failed for query='{query}': {str(exception)}", exc_info=True)
            raise
        finally:
            if search.client is not None:
                await search.client.close()

        result = self._extract_recipient_names(response, query_upper)
        recipient_count = len(result["selectedRecipients"])

        # Log zero results as a warning for quality monitoring.
        if recipient_count == 0:
            logger.warning(
                f"Zero results returned for recipient lookup: query='{query}'",
                extra={
                    "query": query,
                    "hits_count": len(response.hits),
                    "zero_results": True,
                },
            )

        logger.info(
            f"Recipient lookup completed: query='{query}', recipient_names_count={recipient_count}",
            extra={"query": query, "recipient_names_count": recipient_count},
        )
        is_identifier_match = any(self._matched_identifier(hit.to_dict(), query_upper) for hit in response.hits)
        instructions = self._build_instructions(recipient_count, is_identifier_match)
        return AIToolResult(results=result, instructions=instructions)

    @staticmethod
    def _build_instructions(recipient_count: int, is_identifier_match: bool) -> str:
        if recipient_count == 0:
            return NO_RECIPIENT_INSTRUCTIONS
        return IDENTIFIER_MATCH_INSTRUCTIONS if is_identifier_match else RECIPIENT_NAMES_INSTRUCTIONS

    def _build_search(self, query_upper: str, top_k: int) -> AsyncRecipientSearch:
        should_queries = []
        for field in ("recipient_name", "uei", "duns"):
            should_queries.extend(
                [
                    ES_Q(
                        "term",
                        **{
                            f"{field}__keyword": {
                                "value": query_upper,
                                "boost": 10.0,
                            }
                        },
                    ),
                    ES_Q("match", **{field: {"query": query_upper, "boost": 8.0}}),
                    ES_Q("match", **{field: {"query": query_upper, "fuzziness": "AUTO", "boost": 5.0}}),
                    ES_Q("match_phrase_prefix", **{f"{field}__contains": {"query": query_upper, "boost": 3.0}}),
                    ES_Q("wildcard", **{f"{field}__keyword": {"value": f"{query_upper}*", "boost": 2.0}}),
                ]
            )

        should_queries.append(ES_Q("term", **{"recipient_hash": {"value": query_upper.lower(), "boost": 10.0}}))
        should_queries_dict = [q.to_dict() for q in should_queries]

        # Wrap the text query in a function_score so award_count refines (not replaces) text relevance.
        exact_match_filter = ES_Q(
            "bool",
            should=[
                ES_Q("term", **{"recipient_name__keyword": query_upper}),
                ES_Q("term", **{"uei__keyword": query_upper}),
                ES_Q("term", **{"duns__keyword": query_upper}),
                ES_Q("term", **{"recipient_hash": query_upper.lower()}),
            ],
            minimum_should_match=1,
        ).to_dict()
        text_query = ES_Q("bool", should=should_queries_dict, minimum_should_match=1).to_dict()
        # Text scores are large and corpus-dependent (well over 1,000 for near-matches), so an additive award_count
        # boost either does nothing or swamps relevance. Scale the text score instead:
        #   text_score * (1 + AWARD_COUNT_BOOST_WEIGHT * log10(1 + award_count))
        # so a recipient with many awards gets a proportionate lift over similar text matches.
        popularity_boosted_query = {
            "function_score": {
                "query": text_query,
                "functions": [
                    {"weight": 1},
                    {
                        # Placeholder recipients (e.g. "MULTIPLE RECIPIENTS") aggregate many unrelated awards, so
                        # their counts say nothing about prominence; they keep their plain text score.
                        "filter": {"bool": {"must_not": [{"terms": {"recipient_name.keyword": SPECIAL_CASES}}]}},
                        # missing=0 so documents indexed before this field existed are still returned
                        "field_value_factor": {"field": "award_count", "modifier": "log1p", "missing": 0},
                        "weight": AWARD_COUNT_BOOST_WEIGHT,
                    },
                ],
                "score_mode": "sum",
                "boost_mode": "multiply",
            }
        }
        # Exact name/identifier matches are added on top so they always stay above popular fuzzy matches
        boosted_query = {
            "function_score": {
                "query": popularity_boosted_query,
                "functions": [{"filter": exact_match_filter, "weight": EXACT_MATCH_WEIGHT}],
                "score_mode": "sum",
                "boost_mode": "sum",
            }
        }

        return (
            AsyncRecipientSearch()
            .query(boosted_query)
            .source(list(self.RECIPIENT_SOURCE_FIELDS))
            .sort({"_score": {"order": "desc"}})[:top_k]
        )

    def _extract_recipient_names(self, response: Any, query_upper: str) -> dict[str, list]:
        recipient_names = []
        # Per-name detail (same order as selectedRecipients) so the llm can weigh prominence via awardCount.
        recipient_details = []
        seen_values = set()
        for hit in response.hits:
            hit_dict = hit.to_dict()
            # When the query exactly matches an identifier (UEI, DUNS, or hash), that is an
            # unambiguous hit: return only the matched identifier the caller searched by.
            matched_identifier = self._matched_identifier(hit_dict, query_upper)
            if matched_identifier:
                return {"selectedRecipients": [matched_identifier]}

            recipient_name = hit_dict.get("recipient_name")

            if not recipient_name or recipient_name in seen_values:
                continue
            seen_values.add(recipient_name)
            recipient_names.append(recipient_name)
            recipient_details.append(
                {
                    "name": recipient_name,
                    # Approximate, ranking-only count from the last index load; 0 for docs indexed before the field.
                    "awardCount": hit_dict.get("award_count") or 0,
                    "recipientLevel": hit_dict.get("recipient_level"),
                }
            )
        return {"selectedRecipients": recipient_names, "recipientDetails": recipient_details}

    @staticmethod
    def _matched_identifier(hit_dict: dict, query_upper: str) -> str | None:
        """Return the UEI, DUNS, or hash if the query is an exact match for it, else None."""
        for field in ("uei", "duns", "recipient_hash"):
            identifier = hit_dict.get(field)
            if identifier and str(identifier).upper() == query_upper:
                return identifier
        return None


lookup_recipient_tool = AITool(
    description=AIToolDescription(
        name="lookup_recipient",
        description="""
Search for valid recipient objects by name, UEI, DUNS, or recipient hash using fuzzy matching.

Returns recipient_names: a list of strings. When the query is an exact match for an identifier
(UEI, DUNS, or recipient hash), a single-element list containing just that identifier is returned,
since identifiers are unique and unambiguous. Name queries never short-circuit this way, even on an
exact name match - all fuzzy-matched recipient names are returned, since an exact text match is not
necessarily the best or intended match (e.g. "ACME CORP" vs. "ACME CORPORATION"). Review every name
returned and pick the names that best fit the user's query rather than assuming the first result. Pick all
of the names that are close variants of the same organization (e.g. "ACME CORP" and "ACME CORP."), since the
data often records one organization under slightly different names.

Results are ranked by text relevance, raised in proportion to the log of each recipient's award count, with
exact name matches always first. Generic placeholder recipients (e.g. "MULTIPLE RECIPIENTS", "REDACTED DUE TO PII")
get no boost and should not be selected unless the user asked for one. Alongside selectedRecipients,
recipientDetails lists {name, awardCount, recipientLevel} for each name in the same order. awardCount is an
approximate figure from the last index load, used only to judge which match is most prominent (e.g. several
"BOEING" variants exist; the highest awardCount is usually the one meant). Do not report it to the user as an
award total.

When no recipients are found, an empty list is returned - this is not an error, and you should
still call execute_filter using the information you already have rather than quitting.

Supported inputs:
- Recipient names (eg 'BOEING COMPANY', 'Lockheed Martin')
- UEI codes (12-character alphanumeric)
- DUNS numbers (9-digit, legacy)
- Recipient hashes (UUID)

Examples:
- lookup_recipient('BOEING') -> {"recipient_names": ["BOEING COMPANY", ...]}
- lookup_recipient('EWN9HP5FT8A5') -> {"recipient_names": ["EWN9HP5FT8A5"]}

""".strip(),
        input_schema={
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Recipient search (name, uei, duns, hash)"},
                "top_k": {
                    "type": "integer",
                    "description": "Maximum number of recipient results to return (1-100, default: 10)",
                },
            },
            "required": ["query"],
        },
    ),
    function=RecipientLookupTool().lookup_recipient,
    logging=lambda tool_input: f"Searching the recipient index for '{tool_input.get('query', 'N/A')}'",
)
