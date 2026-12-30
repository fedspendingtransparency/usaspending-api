import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext
from model_bakery import baker

from usaspending_api.disaster.tests.fixtures.overview_data import EARLY_MONTH, EARLY_YEAR
from usaspending_api.disaster.v2.views.disaster_base import final_submissions_for_all_fy
from usaspending_api.submissions.models import DABSSubmissionWindowSchedule

SCHEDULE_TABLE = DABSSubmissionWindowSchedule._meta.db_table
OVERVIEW_URL = "/api/v2/disaster/overview/"


def _schedule_queries(captured: CaptureQueriesContext) -> list:
    return [q for q in captured.captured_queries if SCHEDULE_TABLE in q["sql"]]


@pytest.mark.django_db
def test_final_submissions_not_cached_between_calls(monkeypatch, helpers):
    helpers.patch_datetime_now(monkeypatch, 2022, 12, 1)
    DABSSubmissionWindowSchedule.objects.all().delete()

    assert final_submissions_for_all_fy() == []

    baker.make(
        "submissions.DABSSubmissionWindowSchedule",
        id=20220800,
        is_quarter=False,
        submission_fiscal_year=2022,
        submission_fiscal_quarter=3,
        submission_fiscal_month=8,
        submission_reveal_date="2022-5-15",
    )

    # A previously cached (empty) result would be returned here if lru_cache were still in place
    result = final_submissions_for_all_fy()
    assert [(s.fiscal_year, s.is_quarter, s.fiscal_period) for s in result] == [(2022, False, 8)]


@pytest.mark.django_db
def test_final_submissions_runs_one_query_per_call(monkeypatch, helpers, basic_ref_data):
    helpers.patch_datetime_now(monkeypatch, 2022, 12, 1)

    with CaptureQueriesContext(connection) as captured:
        final_submissions_for_all_fy()
    assert len(_schedule_queries(captured)) == 1

    # Not memoized: a second call queries again so that newly closed submissions are always seen
    with CaptureQueriesContext(connection) as captured:
        final_submissions_for_all_fy()
        final_submissions_for_all_fy()
    assert len(_schedule_queries(captured)) == 2


@pytest.mark.django_db
def test_overview_queries_final_submissions_once(
    client, monkeypatch, helpers, defc_codes, basic_ref_data, early_gtas, basic_faba
):
    """The overview endpoint uses the helper for funding, award obligations and totals, but should query once"""
    helpers.patch_datetime_now(monkeypatch, EARLY_YEAR, EARLY_MONTH, 25)

    with CaptureQueriesContext(connection) as captured:
        resp = client.get(OVERVIEW_URL)

    assert resp.status_code == 200
    assert len(_schedule_queries(captured)) == 1


@pytest.mark.django_db
def test_overview_additional_totals_queries_final_submissions_once(
    client, monkeypatch, helpers, defc_codes, basic_ref_data, early_gtas, basic_faba
):
    helpers.patch_datetime_now(monkeypatch, EARLY_YEAR, EARLY_MONTH, 25)

    with CaptureQueriesContext(connection) as captured:
        resp = client.get(f"{OVERVIEW_URL}?def_codes=V")

    assert resp.status_code == 200
    assert len(_schedule_queries(captured)) == 1
