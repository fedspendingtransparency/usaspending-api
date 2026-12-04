"""Validation for the optional `filter_expression` key of the award search filters.

An expression combines ordinary flat filter sets with AND / OR / NOT:

    leaf: {"filters": {<flat filters>}}
    and:  {"op": "and", "children": [node, ...]}
    or:   {"op": "or", "children": [node, ...]}
    not:  {"op": "not", "child": node}

Each endpoint supplies its own `leaf_validator` so a leaf is validated exactly like that endpoint's flat filters.
"""

import copy
from typing import Any, Callable

from pydantic import ValidationError

from usaspending_api.common.exceptions import UnprocessableEntityException
from usaspending_api.common.helpers.pydantic_error_formatter import pydantic_error_formatter

FILTER_EXPRESSION_KEY = "filter_expression"

MAX_DEPTH = 3  # operator nodes on the longest path from the root to a leaf
MAX_LEAVES = 20
MAX_VALUES = 100  # filter values across all leaves

BOOLEAN_OPS = ("and", "or")
NOT_OP = "not"
MIN_CHILDREN = 2

LeafValidator = Callable[[dict[str, Any]], dict[str, Any]]


class _Counts:
    def __init__(self) -> None:
        self.leaves = 0
        self.values = 0


def _count_values(value: Any) -> int:
    if isinstance(value, dict):
        return sum(_count_values(v) for v in value.values())
    if isinstance(value, list):
        return sum(_count_values(v) for v in value) or 1
    return 1


def _validate_leaf(node: dict, path: str, leaf_validator: LeafValidator, counts: _Counts) -> dict:
    if set(node) != {"filters"}:
        raise UnprocessableEntityException(f"{path}: a leaf must contain only 'filters'")
    filters = node["filters"]
    if not isinstance(filters, dict) or not filters:
        raise UnprocessableEntityException(f"{path}: 'filters' must be a non-empty object")
    if FILTER_EXPRESSION_KEY in filters:
        raise UnprocessableEntityException(f"{path}: a leaf cannot contain '{FILTER_EXPRESSION_KEY}'")

    try:
        validated = leaf_validator(copy.deepcopy(filters))
    except ValidationError as e:
        raise UnprocessableEntityException(f"{path}: {pydantic_error_formatter(e)}") from e
    if not validated:
        raise UnprocessableEntityException(f"{path}: 'filters' did not contain any usable filter")

    counts.leaves += 1
    counts.values += _count_values(validated)
    return {"filters": validated}


def _validate_node(node: Any, path: str, depth: int, leaf_validator: LeafValidator, counts: _Counts) -> dict:
    if not isinstance(node, dict):
        raise UnprocessableEntityException(f"{path}: expected an object")
    if "filters" in node:
        return _validate_leaf(node, path, leaf_validator, counts)

    op = node.get("op")
    if op not in (*BOOLEAN_OPS, NOT_OP):
        raise UnprocessableEntityException(f"{path}: 'op' must be 'and', 'or' or 'not' (or the node must be a leaf)")
    if depth > MAX_DEPTH:
        raise UnprocessableEntityException(f"{FILTER_EXPRESSION_KEY} is nested deeper than {MAX_DEPTH} operators")

    if op == NOT_OP:
        if set(node) != {"op", "child"}:
            raise UnprocessableEntityException(f"{path}: a 'not' node must contain exactly 'op' and 'child'")
        return {"op": op, "child": _validate_node(node["child"], f"{path}.child", depth + 1, leaf_validator, counts)}

    if set(node) != {"op", "children"}:
        raise UnprocessableEntityException(f"{path}: an '{op}' node must contain exactly 'op' and 'children'")
    children = node["children"]
    if not isinstance(children, list) or len(children) < MIN_CHILDREN:
        raise UnprocessableEntityException(f"{path}: an '{op}' node needs at least {MIN_CHILDREN} children")
    return {
        "op": op,
        "children": [
            _validate_node(child, f"{path}.children[{i}]", depth + 1, leaf_validator, counts)
            for i, child in enumerate(children)
        ],
    }


def validate_filter_expression(expression: Any, leaf_validator: LeafValidator) -> dict:
    """Validate an expression tree and return it with every leaf normalized by `leaf_validator`.

    Raises UnprocessableEntityException (HTTP 422) when the expression is malformed or exceeds the limits.
    """
    counts = _Counts()
    validated = _validate_node(expression, FILTER_EXPRESSION_KEY, 1, leaf_validator, counts)
    if counts.leaves > MAX_LEAVES:
        raise UnprocessableEntityException(f"{FILTER_EXPRESSION_KEY} has more than {MAX_LEAVES} leaves")
    if counts.values > MAX_VALUES:
        raise UnprocessableEntityException(f"{FILTER_EXPRESSION_KEY} has more than {MAX_VALUES} filter values")
    return validated
