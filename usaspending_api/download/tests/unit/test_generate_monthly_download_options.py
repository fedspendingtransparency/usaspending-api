import pytest

from usaspending_api.download.delta_downloads.helpers.enums import MonthlyType
from usaspending_api.download.management.commands.generate_monthly_download import Command

MONTHLY_TYPES = [MonthlyType.DELTA.value, MonthlyType.FULL.value]


@pytest.fixture
def command():
    # Bypass __init__ which queries the database for the agency lookups
    cmd = Command.__new__(Command)
    cmd.abbreviation_to_toptier_lookup = {"DOD": "097", "USDA": "012"}
    cmd.toptier_to_abbreviation_lookup = {"097": "DOD", "012": "USDA"}
    return cmd


def _options(**overrides):
    options = {
        "all_agencies": False,
        "agencies": [],
        "include_all_file": False,
        "monthly_type": MonthlyType.DELTA.value,
    }
    return {**options, **overrides}


def test_agencies_accepts_codes_and_abbreviations(command):
    options = _options(agencies=["DOD", "012"])

    command.validate_agency_options(options)

    assert options["agencies"] == ["097", "012"]


@pytest.mark.parametrize("monthly_type", MONTHLY_TYPES)
def test_agencies_without_include_all_file_excludes_all_file(command, monthly_type):
    options = _options(agencies=["DOD", "USDA"], monthly_type=monthly_type)

    command.validate_agency_options(options)

    assert "all" not in options["agencies"]


@pytest.mark.parametrize("monthly_type", MONTHLY_TYPES)
def test_include_all_file_with_agencies(command, monthly_type):
    options = _options(agencies=["DOD"], include_all_file=True, monthly_type=monthly_type)

    command.validate_agency_options(options)

    assert options["agencies"] == ["097", "all"]


def test_include_all_file_on_its_own(command):
    options = _options(include_all_file=True)

    command.validate_agency_options(options)

    assert options["agencies"] == ["all"]


@pytest.mark.parametrize("monthly_type", MONTHLY_TYPES)
def test_all_agencies_includes_all_file(command, monthly_type):
    options = _options(all_agencies=True, monthly_type=monthly_type)

    command.validate_agency_options(options)

    assert sorted(options["agencies"]) == ["012", "097", "all"]


@pytest.mark.parametrize("monthly_type", MONTHLY_TYPES)
def test_all_agencies_with_include_all_file_does_not_duplicate_all_file(command, monthly_type):
    options = _options(all_agencies=True, include_all_file=True, monthly_type=monthly_type)

    command.validate_agency_options(options)

    assert sorted(options["agencies"]) == ["012", "097", "all"]


def test_all_agencies_and_agencies_are_mutually_exclusive(command):
    with pytest.raises(ValueError, match="Only one of the following arguments is allowed"):
        command.validate_agency_options(_options(all_agencies=True, agencies=["DOD"]))


def test_agency_option_is_required(command):
    with pytest.raises(ValueError, match="At least one of the following arguments is required"):
        command.validate_agency_options(_options())
