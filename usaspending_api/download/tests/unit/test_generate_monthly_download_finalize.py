import concurrent.futures
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from usaspending_api.download.delta_downloads.helpers.enums import AwardCategory, MonthlyType
from usaspending_api.download.filestreaming.download_generation import EXCEL_ROW_LIMIT
from usaspending_api.download.management.commands.generate_monthly_download import Command

MODULE = "usaspending_api.download.management.commands.generate_monthly_download"
FILE_NAME = "FY(All)_097_Assistance_Delta_20200130"


@pytest.fixture
def command(tmp_path):
    # Bypass __init__, which queries the database for agency lookups.
    cmd = Command.__new__(Command)
    cmd.verbosity = 1
    cmd.working_dir_path = tmp_path
    cmd.monthly_type = MonthlyType.DELTA
    cmd.empty_file_dfs = {}
    return cmd


@pytest.fixture
def monthly_download():
    download = MagicMock()
    download.file_names = [FILE_NAME]
    download.category = AwardCategory.ASSISTANCE
    download.filters.awarding_toptier_agency_code = "097"
    download.dataframes[0].columns = ["correction_delete_ind", "award_id_fain"]
    return download


@pytest.fixture
def csv_file(tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("a,b\n")
    return path


def _future(csv_file, number_of_rows):
    metadata = MagicMock()
    metadata.filepaths = [str(csv_file)]
    metadata.object_keys = ["some/key"]
    metadata.number_of_rows = number_of_rows
    future = concurrent.futures.Future()
    future.set_result(metadata)
    return future


@patch(f"{MODULE}.delete_s3_objects")
@patch(f"{MODULE}.upload_download_file_to_s3")
def test_local_files_removed_when_deletions_exceed_file_limit(
    mock_upload, mock_delete, command, monthly_download, csv_file
):
    command.deletion_records = MagicMock()
    command.deletion_records.get_deletions.return_value = pd.DataFrame({"a": ["D"], "b": ["1"]})

    with pytest.raises(RuntimeError, match="Unable to add 1 deletion records"):
        command.finalize_download(1, monthly_download, _future(csv_file, EXCEL_ROW_LIMIT))

    assert not csv_file.exists()
    # The S3 temp objects are retained so the failure can be investigated
    mock_delete.assert_not_called()
    mock_upload.assert_not_called()


@patch(f"{MODULE}.delete_s3_objects")
@patch(f"{MODULE}.upload_download_file_to_s3")
def test_delta_download_without_rows_is_discarded(mock_upload, mock_delete, command, monthly_download, csv_file):
    command.deletion_records = None

    command.finalize_download(1, monthly_download, _future(csv_file, 0))

    assert not csv_file.exists()
    mock_upload.assert_not_called()
    mock_delete.assert_called_once()


@patch(f"{MODULE}.delete_s3_objects", return_value=["some/key"])
@patch(f"{MODULE}.upload_download_file_to_s3")
def test_empty_file_requested_for_category_is_kept(mock_upload, mock_delete, command, monthly_download, csv_file):
    command.deletion_records = None
    command.empty_file_dfs = {AwardCategory.ASSISTANCE: MagicMock()}

    command.finalize_download(1, monthly_download, _future(csv_file, 0))

    mock_upload.assert_called_once()
    assert not csv_file.exists()
    assert not (command.working_dir_path / f"{FILE_NAME}.zip").exists()
