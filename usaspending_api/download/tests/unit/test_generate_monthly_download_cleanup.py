import concurrent.futures
import zipfile
from unittest.mock import MagicMock, patch

import pytest

from usaspending_api.download.management.commands.generate_monthly_download import Command

MODULE = "usaspending_api.download.management.commands.generate_monthly_download"
FILE_NAME = "FY2020_097_Assistance_Full_20200130"


@pytest.fixture
def command(tmp_path):
    # Bypass __init__, which queries the database for agency lookups.
    cmd = Command.__new__(Command)
    cmd.verbosity = 1
    cmd.working_dir_path = tmp_path
    return cmd


@pytest.fixture
def monthly_download():
    download = MagicMock()
    download.file_names = [FILE_NAME]
    return download


@pytest.fixture
def csv_file(tmp_path):
    path = tmp_path / "data.csv"
    path.write_text("a,b\n1,2\n")
    return path


def _metadata(csv_file):
    metadata = MagicMock()
    metadata.filepaths = [str(csv_file)]
    metadata.object_keys = ["some/key"]
    return metadata


def _completed_future(result):
    future = concurrent.futures.Future()
    future.set_result(result)
    return future


@patch(f"{MODULE}.delete_s3_objects", return_value=["some/key"])
@patch(f"{MODULE}.upload_download_file_to_s3")
def test_preexisting_zip_is_replaced_and_local_files_cleaned_up(
    mock_upload, mock_delete, command, monthly_download, csv_file, tmp_path
):
    zip_path = tmp_path / f"{FILE_NAME}.zip"
    with zipfile.ZipFile(zip_path, "w") as stale_zip:
        stale_zip.writestr("stale.csv", "stale")

    zip_contents_at_upload = []
    mock_upload.side_effect = lambda path: zip_contents_at_upload.extend(zipfile.ZipFile(path).namelist())

    command.finalize_download(1, monthly_download, _completed_future(_metadata(csv_file)))

    # Check that stale contents were not carried over.
    assert zip_contents_at_upload == [csv_file.name]
    assert not zip_path.exists()
    assert not csv_file.exists()


@patch(f"{MODULE}.delete_s3_objects")
@patch(f"{MODULE}.upload_download_file_to_s3", side_effect=RuntimeError("upload failed"))
def test_local_files_removed_when_upload_fails(mock_upload, mock_delete, command, monthly_download, csv_file, tmp_path):
    with pytest.raises(RuntimeError, match="upload failed"):
        command.finalize_download(1, monthly_download, _completed_future(_metadata(csv_file)))

    assert not (tmp_path / f"{FILE_NAME}.zip").exists()
    assert not csv_file.exists()
    # Check that S3 temp objects are retained so the failure can be investigated/retried.
    mock_delete.assert_not_called()


@patch(f"{MODULE}.delete_s3_objects")
@patch(f"{MODULE}.upload_download_file_to_s3")
@patch(f"{MODULE}.append_files_to_zip_file", side_effect=OSError("disk full"))
def test_local_files_removed_when_zipping_fails(
    mock_zip, mock_upload, mock_delete, command, monthly_download, csv_file, tmp_path
):
    with pytest.raises(OSError, match="disk full"):
        command.finalize_download(1, monthly_download, _completed_future(_metadata(csv_file)))

    assert not csv_file.exists()
    mock_upload.assert_not_called()


def test_cleanup_ignores_missing_files_and_continues_after_errors(command, tmp_path):
    existing = tmp_path / "exists.csv"
    existing.write_text("x")
    missing = tmp_path / "missing.csv"

    command.cleanup([missing, existing])

    assert not existing.exists()
