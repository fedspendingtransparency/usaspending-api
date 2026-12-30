from datetime import date
from unittest.mock import MagicMock, patch

from pydantic import ValidationError

from usaspending_api.download.delta_downloads.filters.monthly_download_filters import (
    MonthlyDownloadFilters,
)


@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.ToptierAgency")
def test_valid_fiscal_year(mock_toptier_agency):
    mock_toptier_agency.objects.filter.return_value.exists.return_value = True
    try:
        MonthlyDownloadFilters(
            awarding_toptier_agency_code="097",
            fiscal_year=2000,
        )
    except ValidationError as err:
        assert len(err.errors()) == 1
        assert "Fiscal year of '2000' is below the minimum of 2008" in str(err.errors()[0])
    else:
        raise AssertionError("No exception was raised")


@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.ToptierAgency")
def test_toptier_agency_code_error(mock_toptier_agency):
    mock_toptier_agency.objects.filter.return_value.exists.return_value = False
    try:
        MonthlyDownloadFilters(
            awarding_toptier_agency_code="012",
            fiscal_year=2008,
        )
    except ValidationError as err:
        assert len(err.errors()) == 1
        assert "Invalid toptier code for 'awarding_toptier_agency_code': 012" in str(err.errors()[0])
    else:
        raise AssertionError("No exception was raised")


@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.ToptierAgency")
def test_incorrect_format_as_of_date(mock_toptier_agency):
    mock_toptier_agency.objects.filter.return_value.exists.return_value = True
    try:
        MonthlyDownloadFilters(
            awarding_toptier_agency_code="097",
            as_of_date="123",
        )
    except ValidationError as err:
        assert len(err.errors()) == 1
        assert "'as_of_date' must be in the format yyyyMMdd" in str(err.errors()[0])
    else:
        raise AssertionError("No exception was raised")


@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.date")
@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.ToptierAgency")
def test_default_as_of_date(mock_toptier_agency, mock_date):
    mock_toptier_agency.objects.filter.return_value.exists.return_value = True

    mock_today = MagicMock()
    mock_today.strftime.return_value = "20210130"
    mock_date.today.return_value = mock_today

    filters = MonthlyDownloadFilters(awarding_toptier_agency_code="097", as_of_date=None)

    assert filters.as_of_date == "20210130"


@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.ToptierAgency")
def test_correct_format_as_of_date(mock_toptier_agency):
    mock_toptier_agency.objects.filter.return_value.exists.return_value = True

    filters = MonthlyDownloadFilters(
        awarding_toptier_agency_code="097",
        as_of_date="20210130",
    )

    assert filters.as_of_date == "20210130"


@patch("usaspending_api.download.delta_downloads.filters.monthly_download_filters.ToptierAgency")
def test_wrong_type_as_of_date(mock_toptier_agency):
    mock_toptier_agency.objects.filter.return_value.exists.return_value = True
    as_of_date = date(2020, 1, 30)
    try:
        MonthlyDownloadFilters(
            awarding_toptier_agency_code="097",
            as_of_date=as_of_date,
        )
    except ValidationError as err:
        assert len(err.errors()) == 1
        assert f"Received unsupported type of '{type(as_of_date)}'; expected 'str'" in str(err.errors()[0])
    else:
        raise AssertionError("No exception was raised")


def test_debugging_end_date_valid_format():
    filters = MonthlyDownloadFilters(delta_start_date="2020-01-01", debugging_end_date="2020-02-01")

    assert filters.debugging_end_date == "2020-02-01"


def test_debugging_end_date_incorrect_format():
    try:
        MonthlyDownloadFilters(delta_start_date="2020-01-01", debugging_end_date="20200201")
    except ValidationError as err:
        assert len(err.errors()) == 1
        assert "'debugging_end_date' must be in the format YYYY-MM-DD" in str(err.errors()[0])
    else:
        raise AssertionError("No exception was raised")
