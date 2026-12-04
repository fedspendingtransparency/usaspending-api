import pytest

from usaspending_api.common.exceptions import InvalidParameterException, UnprocessableEntityException
from usaspending_api.common.query_with_filters import QueryWithFilters
from usaspending_api.common.validator.filter_expression import (
    MAX_DEPTH,
    MAX_LEAVES,
    validate_filter_expression,
)
from usaspending_api.search.filters.elasticsearch.filter import QueryType


def _leaf(**filters):
    return {"filters": filters or {"keywords": ["space"]}}


def _passthrough(filters):
    return filters


def test_valid_or_expression_is_returned_unchanged():
    expression = {"op": "or", "children": [_leaf(keywords=["a"]), _leaf(recipient_type_names=["small_business"])]}
    assert validate_filter_expression(expression, _passthrough) == expression


def test_valid_not_and_nested_expression():
    expression = {
        "op": "and",
        "children": [
            {"op": "or", "children": [_leaf(keywords=["a"]), _leaf(keywords=["b"])]},
            {"op": "not", "child": _leaf(keywords=["c"])},
        ],
    }
    assert validate_filter_expression(expression, _passthrough) == expression


def test_leaves_are_normalized_by_the_leaf_validator():
    expression = {"op": "or", "children": [_leaf(keywords=["a"]), _leaf(keywords=["b"])]}
    result = validate_filter_expression(expression, lambda f: {**f, "normalized": True})
    assert all(child["filters"]["normalized"] for child in result["children"])


@pytest.mark.parametrize(
    "expression",
    [
        "not an object",
        {"op": "xor", "children": [_leaf(), _leaf()]},
        {"op": "or", "children": [_leaf()]},  # needs 2+
        {"op": "or", "children": "nope"},
        {"op": "not", "child": _leaf(), "children": [_leaf()]},
        {"op": "not"},
        {"op": "and", "children": [_leaf(), _leaf()], "extra": 1},
        {"filters": {}},  # empty leaf
        {"filters": {"keywords": ["a"]}, "op": "or"},  # leaf with extra keys
        {"filters": {"filter_expression": {}}},  # recursion through a leaf
    ],
)
def test_malformed_expressions_are_rejected(expression):
    with pytest.raises(UnprocessableEntityException):
        validate_filter_expression(expression, _passthrough)


def test_depth_limit():
    expression = _leaf()
    for _ in range(MAX_DEPTH):
        expression = {"op": "not", "child": expression}
    validate_filter_expression(expression, _passthrough)  # exactly at the limit

    with pytest.raises(UnprocessableEntityException, match="deeper"):
        validate_filter_expression({"op": "not", "child": expression}, _passthrough)


def test_leaf_limit():
    expression = {"op": "or", "children": [_leaf(keywords=[str(i)]) for i in range(MAX_LEAVES + 1)]}
    with pytest.raises(UnprocessableEntityException, match="leaves"):
        validate_filter_expression(expression, _passthrough)


def test_value_limit():
    expression = {"op": "or", "children": [_leaf(keywords=[str(i) for i in range(60)]) for _ in range(2)]}
    with pytest.raises(UnprocessableEntityException, match="values"):
        validate_filter_expression(expression, _passthrough)


def _query(filters: dict, query_type: QueryType = QueryType.AWARDS) -> dict:
    return QueryWithFilters(query_type).generate_elasticsearch_query(filters).to_dict()


def test_or_becomes_should_with_minimum_should_match():
    leaf_a, leaf_b = _leaf(award_type_codes=["A"]), _leaf(award_type_codes=["B"])
    query = _query({"filter_expression": {"op": "or", "children": [leaf_a, leaf_b]}})

    expected_a, expected_b = _query(leaf_a["filters"]), _query(leaf_b["filters"])
    assert query == {"bool": {"must": [{"bool": {"should": [expected_a, expected_b], "minimum_should_match": 1}}]}}


def test_and_becomes_must_and_not_becomes_must_not():
    leaf_a, leaf_b = _leaf(award_type_codes=["A"]), _leaf(award_type_codes=["B"])
    query = _query({"filter_expression": {"op": "and", "children": [leaf_a, {"op": "not", "child": leaf_b}]}})

    expected_a, expected_b = _query(leaf_a["filters"]), _query(leaf_b["filters"])
    assert query == {"bool": {"must": [{"bool": {"must": [expected_a, {"bool": {"must_not": [expected_b]}}]}}]}}


def test_expression_is_anded_with_flat_filters():
    flat = {"award_type_codes": ["A"]}
    expression = {"op": "or", "children": [_leaf(keywords=["a"]), _leaf(keywords=["b"])]}
    query = _query({**flat, "filter_expression": expression})

    flat_query = _query(flat)["bool"]["must"]
    expression_query = _query({"filter_expression": expression})["bool"]["must"]
    assert query == {"bool": {"must": [*flat_query, *expression_query]}}


def test_filters_dict_is_not_mutated():
    filters = {"filter_expression": {"op": "not", "child": _leaf(award_type_codes=["A"])}}
    _query(filters)
    assert "filter_expression" in filters


@pytest.mark.parametrize("query_type", [QueryType.SUBAWARDS, QueryType.TRANSACTIONS, QueryType.ACCOUNTS])
def test_expression_rejected_for_other_query_types(query_type):
    with pytest.raises(InvalidParameterException, match="only supported for award searches"):
        _query({"filter_expression": {"op": "not", "child": _leaf()}}, query_type)
