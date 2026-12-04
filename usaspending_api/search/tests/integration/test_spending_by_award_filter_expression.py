import json

import pytest
from model_bakery import baker
from rest_framework import status

from usaspending_api.search.tests.data.utilities import setup_elasticsearch_test

URL = "/api/v2/search/spending_by_award/"
COUNT_URL = "/api/v2/search/spending_by_award_count/"

BASE_FILTERS = {
    "award_type_codes": ["A", "B", "C", "D"],
    "time_period": [{"start_date": "2019-10-01", "end_date": "2020-09-30"}],
}


def _desc(text):
    return {"filters": {"description": text}}


def _category(name):
    return {"filters": {"recipient_type_names": [name]}}


@pytest.fixture
def expression_awards(db):
    awards = [
        # (award_id, piid, description, business categories)
        (1, "PIID1", "space satellites", ["small_business"]),
        (2, "PIID2", "space rockets", ["veteran_owned_business"]),
        (3, "PIID3", "bridge repair", ["small_business"]),
        (4, "PIID4", "road repair", ["category_business"]),
    ]
    for award_id, piid, description, categories in awards:
        baker.make("search.TransactionSearch", transaction_id=award_id, action_date="2020-01-01")
        baker.make(
            "search.AwardSearch",
            award_id=award_id,
            generated_unique_award_id=f"CONT_AW_{piid}",
            latest_transaction_id=award_id,
            category="contracts",
            type="A",
            piid=piid,
            description=description,
            business_categories=categories,
            date_signed="2020-01-01",
            action_date="2020-01-01",
            fiscal_year=2020,
            display_award_id=piid,
        )


def _search(client, **filters):
    body = {"fields": ["Award ID"], "sort": "Award ID", "limit": 50, "page": 1, "filters": {**BASE_FILTERS, **filters}}
    return client.post(URL, content_type="application/json", data=json.dumps(body))


def _ids(resp):
    return {row["Award ID"] for row in resp.data["results"]}


@pytest.mark.django_db
def test_or_returns_the_union(client, monkeypatch, elasticsearch_award_index, expression_awards):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    resp = _search(client, filter_expression={"op": "or", "children": [_desc("satellites"), _desc("bridge")]})

    assert resp.status_code == status.HTTP_200_OK
    assert _ids(resp) == {"PIID1", "PIID3"}


@pytest.mark.django_db
def test_and_is_narrower_than_or(client, monkeypatch, elasticsearch_award_index, expression_awards):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    resp = _search(client, filter_expression={"op": "and", "children": [_desc("space"), _category("small_business")]})

    assert resp.status_code == status.HTTP_200_OK
    assert _ids(resp) == {"PIID1"}


@pytest.mark.django_db
def test_a_or_b_not_c(client, monkeypatch, elasticsearch_award_index, expression_awards):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    expression = {
        "op": "and",
        "children": [
            {"op": "or", "children": [_category("small_business"), _category("veteran_owned_business")]},
            {"op": "not", "child": _desc("rockets")},
        ],
    }
    resp = _search(client, filter_expression=expression)

    assert resp.status_code == status.HTTP_200_OK
    assert _ids(resp) == {"PIID1", "PIID3"}


@pytest.mark.django_db
def test_expression_is_anded_with_flat_filters(client, monkeypatch, elasticsearch_award_index, expression_awards):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    resp = _search(
        client,
        recipient_type_names=["small_business"],
        filter_expression={"op": "or", "children": [_desc("satellites"), _desc("rockets")]},
    )

    assert resp.status_code == status.HTTP_200_OK
    assert _ids(resp) == {"PIID1"}


@pytest.mark.django_db
def test_count_endpoint_supports_the_expression(client, monkeypatch, elasticsearch_award_index, expression_awards):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    body = {
        "filters": {
            **BASE_FILTERS,
            "filter_expression": {"op": "or", "children": [_desc("satellites"), _desc("bridge")]},
        }
    }
    resp = client.post(COUNT_URL, content_type="application/json", data=json.dumps(body))

    assert resp.status_code == status.HTTP_200_OK
    assert resp.data["results"]["contracts"] == 2


@pytest.mark.django_db
@pytest.mark.parametrize(
    "expression",
    [
        {"op": "or", "children": [_desc("a")]},  # one child
        {"op": "maybe", "children": [_desc("a"), _desc("b")]},
        {"op": "or", "children": [_desc("a"), {"filters": {"not_a_filter": ["x"]}}]},
        {"op": "or", "children": [_desc("a"), {"filters": {"filter_expression": {}}}]},
    ],
)
def test_invalid_expressions_return_422(client, monkeypatch, elasticsearch_award_index, expression_awards, expression):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    assert _search(client, filter_expression=expression).status_code == status.HTTP_422_UNPROCESSABLE_ENTITY


@pytest.mark.django_db
def test_subawards_return_400(client, monkeypatch, elasticsearch_award_index, expression_awards):
    setup_elasticsearch_test(monkeypatch, elasticsearch_award_index)

    body = {
        "fields": ["Sub-Award ID"],
        "spending_level": "subawards",
        "filters": {**BASE_FILTERS, "filter_expression": {"op": "or", "children": [_desc("a"), _desc("b")]}},
    }
    resp = client.post(URL, content_type="application/json", data=json.dumps(body))

    assert resp.status_code == status.HTTP_400_BAD_REQUEST
