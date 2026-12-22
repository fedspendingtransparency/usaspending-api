# Stdlib imports
import os
from unittest import mock

# Third-party app imports
import pytest

# Core Django imports
from django.core.management import CommandError, call_command

# Third-party app imports
from model_bakery import baker

# Imports from your apps
from usaspending_api.references.models import RefProgramActivity


@pytest.mark.django_db
def test_program_activity_fresh_load():
    """
    Test the program activity load to ensure data is loaded with the following expectations:
        1. Program activity name is uppercased
        2. Duplicate entries are not loaded

    TODO: future rework will redefine what defines a duplicate by removing 'budget_year' from the definition

    A unique set is defined by the following columns:
        program_activity_code
        program_activity_name
        responsible_agency_id
        allocation_transfer_agency_id
        main_account_code
        budget_year'
    """

    call_command("load_program_activity", "usaspending_api/references/tests/data/program_activity.csv")

    expected_results = {"count": 6, "program_activity_name_lowercase_found": False}

    actual_results = {
        "count": RefProgramActivity.objects.count(),
        "program_activity_name_lowercase_found": all(
            name.islower() for name in RefProgramActivity.objects.values_list("program_activity_name", flat=True)
        ),
    }

    assert expected_results == actual_results


MODULE = "usaspending_api.references.management.commands.load_program_activity"
TEMP_FILE = os.path.join("/", "tmp", "program_activity.csv")
# Missing the required "pa_code" column, so loading a row raises a KeyError.
BAD_CSV = "year,agency_id,alloc_id,account,pa_name,fyq\n1670,111,,0011,Office of Pizza,FY2018Q2\n"


@pytest.mark.django_db
def test_program_activity_bad_row_raises_and_rolls_back(tmp_path):
    existing = baker.make("references.RefProgramActivity", program_activity_name="existing name")
    bad_file = tmp_path / "bad.csv"
    bad_file.write_text(BAD_CSV)

    with pytest.raises(KeyError):
        call_command("load_program_activity", str(bad_file))

    # The upper-casing of existing names must be rolled back along with the failed load.
    existing.refresh_from_db()
    assert existing.program_activity_name == "existing name"
    assert RefProgramActivity.objects.count() == 1
    # A user-supplied file is never deleted.
    assert bad_file.exists()


@pytest.mark.parametrize("keys", [[], [mock.Mock(key="program_activity.csv"), mock.Mock(key="program_activity.csv2")]])
def test_program_activity_s3_file_errors_raise(keys):
    with mock.patch(f"{MODULE}.boto3") as mock_boto3:
        mock_boto3.resource.return_value.Bucket.return_value.objects.filter.return_value = keys
        with pytest.raises(CommandError):
            call_command("load_program_activity")


@pytest.mark.django_db
def test_program_activity_temp_file_removed_on_failure():
    def fake_download(key, path):
        with open(path, "w") as f:
            f.write(BAD_CSV)

    with mock.patch(f"{MODULE}.boto3") as mock_boto3:
        bucket = mock_boto3.resource.return_value.Bucket.return_value
        bucket.objects.filter.return_value = [mock.Mock(key="program_activity.csv")]
        bucket.download_file.side_effect = fake_download

        with pytest.raises(KeyError):
            call_command("load_program_activity")

    assert not os.path.exists(TEMP_FILE)


def test_program_activity_failed_download_raises_original_error():
    with mock.patch(f"{MODULE}.boto3") as mock_boto3:
        bucket = mock_boto3.resource.return_value.Bucket.return_value
        bucket.objects.filter.return_value = [mock.Mock(key="program_activity.csv")]
        bucket.download_file.side_effect = RuntimeError("download failed")

        # No FileNotFoundError from the cleanup should mask the real error.
        with pytest.raises(RuntimeError, match="download failed"):
            call_command("load_program_activity")
