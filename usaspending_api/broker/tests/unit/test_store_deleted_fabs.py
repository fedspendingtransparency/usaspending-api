import csv
import io
from unittest.mock import patch

import pandas as pd

from usaspending_api.broker.helpers.store_deleted_fabs import _rows_to_csv, store_deleted_fabs

NORMAL_ID = "3620_-NONE-_18040416.0120739_64.012_-NONE-"
IDS_TO_BE_ESCAPED = [
    NORMAL_ID,
    "9100_FAIN,WITH,COMMAS_-NONE-_84.033_3",
    '9100_FAIN"WITH"QUOTES_-NONE-_84.033_3',
    "9100_FAIN\nWITH_NEWLINE_-NONE-_84.033_3",
    "=SUM(1+1)_-NONE-_84.033_3",
]


def test_rows_to_csv_special_characters():
    contents = _rows_to_csv(IDS_TO_BE_ESCAPED)
    rows = list(csv.reader(io.StringIO(contents, newline="")))

    assert rows[0] == ["afa_generated_unqiue"]
    assert [row[0] for row in rows[1:]] == IDS_TO_BE_ESCAPED
    assert all(len(row) == 1 for row in rows)


def test_rows_to_csv_with_no_ids_returns_only_header():
    rows = list(csv.reader(io.StringIO(_rows_to_csv([]), newline="")))

    assert rows == [["afa_generated_unique"]]


def test_store_deleted_fabs_local_file_can_be_read_back(settings, tmp_path):
    settings.IS_LOCAL = True
    settings.CSV_LOCAL_PATH = f"{tmp_path}/"

    store_deleted_fabs(IDS_TO_BE_ESCAPED)

    files = list(tmp_path.glob("*_FABSdeletions_*.csv"))
    assert len(files) == 1

    df = pd.read_csv(files[0])
    assert df["afa_generated_unique"].tolist() == IDS_TO_BE_ESCAPED


def test_store_deleted_fabs_s3_upload_body_is_escaped(settings):
    settings.IS_LOCAL = False
    settings.DELETED_TRANSACTION_JOURNAL_FILES = "test-deleted-journal-bucket"

    with patch("usaspending_api.broker.helpers.store_deleted_fabs.boto3.client") as mock_client:
        store_deleted_fabs(IDS_TO_BE_ESCAPED)

    mock_client.return_value.put_object.assert_called_once()
    kwargs = mock_client.return_value.put_object.call_args.kwargs
    assert kwargs["Bucket"] == "test-deleted-journal-bucket"
    assert kwargs["Key"].endswith(".csv") and "_FABSdeletions_" in kwargs["Key"]
    assert isinstance(kwargs["Body"], bytes)

    rows = list(csv.reader(io.StringIO(kwargs["Body"].decode("utf-8"), newline="")))
    assert [row[0] for row in rows[1:]] == IDS_TO_BE_ESCAPED
