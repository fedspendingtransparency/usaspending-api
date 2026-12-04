"""filterExpression: the llm combines sets of filters with and / or / not.

A leaf holds the same fields as the top level, so the same validation, lookup checks and canonicalization apply.
"""

import json
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from usaspending_api.common.validator.filter_expression import MAX_DEPTH, MAX_LEAVES
from usaspending_api.llm.assistants.filter_search import FilterSearchAssistant
from usaspending_api.llm.models.py_models import (
    LLM_INPUT_CONTEXT,
    ExecuteFilterInput,
    Filters,
    iter_expression_leaves,
)
from usaspending_api.llm.tools.exceptions import AgencyNotRecognizedError, FilterValidationError
from usaspending_api.llm.tools.execute_filter import execute_filter, execute_filter_tool
from usaspending_api.references.models import FilterHash

pytestmark = pytest.mark.django_db(transaction=True)


def leaf(**filters) -> dict:
    return {"filters": filters}


def either(*children: dict) -> dict:
    return {"op": "or", "children": list(children)}


def validate(**kwargs) -> Filters:
    return Filters.model_validate(kwargs, context=LLM_INPUT_CONTEXT)


AGENCY = {
    "1_toptier": {
        "id": 1,
        "agencyType": "toptier",
        "toptier_flag": True,
        "toptier_agency": {"id": 1, "toptier_code": "097", "abbreviation": "DOD", "name": "Department of Defense"},
    }
}


class TestValidation:
    def test_or_of_leaves(self):
        filters = validate(filterExpression=either(leaf(keyword=["space"]), leaf(recipientType=["small_business"])))

        leaves = list(iter_expression_leaves(filters.filterExpression))
        assert [leaf_filters.keyword for leaf_filters in leaves] == [["space"], []]
        assert leaves[1].recipientType == ["small_business"]

    def test_a_or_b_not_c(self):
        expression = {
            "op": "and",
            "children": [
                either(leaf(recipientType=["small_business"]), leaf(recipientType=["veteran_owned_business"])),
                {"op": "not", "child": leaf(selectedAwardingAgencies=AGENCY)},
            ],
        }

        assert len(list(iter_expression_leaves(validate(filterExpression=expression).filterExpression))) == 3

    def test_leaves_are_validated_like_the_top_level(self):
        # labels only for the llm: a raw set-aside code is rejected inside a leaf as well
        with pytest.raises(ValidationError, match="setAside"):
            validate(filterExpression=either(leaf(setAside=["HZC"]), leaf(keyword=["a"])))

        filters = validate(filterExpression=either(leaf(setAside=["HUBZone Set-Aside"]), leaf(keyword=["a"])))
        assert next(iter_expression_leaves(filters.filterExpression)).setAside == ["HZC"]

    @pytest.mark.parametrize(
        "expression",
        [
            leaf(keyword=["a"]),  # the root must be an operator
            {"op": "or", "children": [leaf(keyword=["a"])]},  # needs two children
            {"op": "not", "children": [leaf(keyword=["a"])]},
            {"op": "xor", "children": [leaf(keyword=["a"]), leaf(keyword=["b"])]},
            either(leaf(keyword=["a"]), leaf(not_a_filter=["b"])),
            either(leaf(keyword=["a"]), {"filters": {"keyword": ["b"]}, "op": "or"}),
            either(leaf(keyword=["a"]), leaf(filterExpression=either(leaf(keyword=["b"]), leaf(keyword=["c"])))),
        ],
    )
    def test_malformed_expressions_are_rejected(self, expression):
        with pytest.raises(ValidationError):
            validate(filterExpression=expression)

    def test_depth_limit_matches_the_api(self):
        expression = leaf(keyword=["a"])
        for _ in range(MAX_DEPTH):
            expression = {"op": "not", "child": expression}
        validate(filterExpression=expression)

        with pytest.raises(ValidationError):
            validate(filterExpression={"op": "not", "child": expression})

    def test_leaf_limit_matches_the_api(self):
        leaves = [leaf(keyword=[str(i)]) for i in range(MAX_LEAVES)]
        validate(filterExpression={"op": "or", "children": leaves})

        with pytest.raises(ValidationError):
            validate(filterExpression={"op": "or", "children": [*leaves, leaf(keyword=["one more"])]})


class TestToolSchema:
    def test_the_tool_offers_filter_expression(self):
        schema = execute_filter_tool.description.input_schema

        assert "filterExpression" in schema["properties"]
        assert "filterExpression" in ExecuteFilterInput.model_fields

    def test_the_schema_is_not_recursive(self):
        schema = execute_filter_tool.description.input_schema
        defs = schema["$defs"]

        def refs(node) -> set[str]:
            found = set()
            if isinstance(node, dict):
                if "$ref" in node:
                    found.add(node["$ref"].rsplit("/", 1)[-1])
                for value in node.values():
                    found |= refs(value)
            elif isinstance(node, list):
                for value in node:
                    found |= refs(value)
            return found

        def reaches(name: str, seen: frozenset = frozenset()) -> bool:
            return any(ref in seen or reaches(ref, seen | {name}) for ref in refs(defs[name]))

        assert not any(reaches(name) for name in defs if "Expression" in name)

    def test_leaf_field_descriptions_are_not_repeated(self):
        schema = execute_filter_tool.description.input_schema
        leaf_properties = schema["$defs"]["ExecuteFilterFields"]["properties"]

        assert "description" in schema["properties"]["keyword"]
        assert all("description" not in field and "examples" not in field for field in leaf_properties.values())
        assert set(leaf_properties) <= set(schema["properties"])

    def test_the_description_says_how_to_combine_filters(self):
        assert "filterExpression" in execute_filter_tool.description.description


class TestExecuteFilter:
    @pytest.fixture(autouse=True)
    def lookups_succeed(self):
        with patch("usaspending_api.llm.tools.execute_filter._agency_exists", new_callable=AsyncMock) as agency_exists:
            agency_exists.return_value = True
            yield agency_exists

    @staticmethod
    def persisted(result) -> dict:
        return FilterHash.objects.get(hash=result.results["hash"]).filter["filters"]

    async def test_the_expression_is_persisted_with_sparse_canonical_leaves(self):
        result = await execute_filter(
            awardType=["Contracts"],
            filterExpression=either(leaf(keyword=["space technology"]), leaf(recipientType=["small_business"])),
        )

        from asgiref.sync import sync_to_async

        persisted = await sync_to_async(self.persisted)(result)
        assert persisted["filterExpression"] == {
            "op": "or",
            "children": [
                {"filters": {"keyword": {"space technology": "space technology"}}},
                {"filters": {"recipientType": ["small_business"]}},
            ],
        }
        assert persisted["keyword"] == {}  # the top level keeps its full shape

    async def test_the_hash_does_not_change_when_the_same_expression_is_sent_again(self):
        kwargs = {"filterExpression": either(leaf(keyword=["a"]), leaf(keyword=["b"]))}

        assert (await execute_filter(**kwargs)).results == (await execute_filter(**kwargs)).results

    async def test_an_agency_in_a_leaf_is_verified(self, lookups_succeed):
        lookups_succeed.return_value = False

        with pytest.raises(AgencyNotRecognizedError):
            await execute_filter(
                filterExpression={
                    "op": "not",
                    "child": leaf(selectedAwardingAgencies=AGENCY),
                }
            )

    async def test_an_invalid_expression_tells_the_model_how_to_fix_it(self):
        with pytest.raises(FilterValidationError) as exc_info:
            await execute_filter(filterExpression={"op": "or", "children": [leaf(keyword=["a"])]})

        assert "at least two children" in exc_info.value.instructions
        assert "filterExpression" in exc_info.value.model_detail


class TestSanitizeToolUseInput:
    def test_empty_string_keys_are_rekeyed_inside_leaves(self):
        agency = AGENCY["1_toptier"]
        content = [
            {
                "toolUse": {
                    "input": {
                        "filterExpression": {
                            "op": "and",
                            "children": [
                                {"filters": {"selectedAwardingAgencies": {"": agency}}},
                                {"op": "not", "child": {"filters": {"selectedFundingAgencies": {"": agency}}}},
                            ],
                        }
                    }
                }
            }
        ]

        FilterSearchAssistant._sanitize_tool_use_input(content)

        expression = content[0]["toolUse"]["input"]["filterExpression"]
        assert list(expression["children"][0]["filters"]["selectedAwardingAgencies"]) == ["1_toptier"]
        assert list(expression["children"][1]["child"]["filters"]["selectedFundingAgencies"]) == ["1_toptier"]

    def test_filters_without_an_expression_are_unchanged(self):
        content = [{"toolUse": {"input": {"keyword": ["a"]}}}]

        FilterSearchAssistant._sanitize_tool_use_input(content)

        assert json.dumps(content[0]["toolUse"]["input"]) == json.dumps({"keyword": ["a"]})
