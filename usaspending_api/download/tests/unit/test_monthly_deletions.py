import pandas as pd

from usaspending_api.download.delta_downloads.helpers.enums import AwardCategory
from usaspending_api.download.delta_downloads.helpers.monthly_deletions import (
    MonthlyDeletionRecords,
    append_deletions_to_file,
    append_deletions_to_files,
    get_deletion_file_date,
    split_transaction_id,
)

CONTRACT_FILE = "01-15-2020_delete_records_award_1234567890.csv"
ASSISTANCE_FILE = "2020-01-15_FABSdeletions_1234567890.csv"


def test_split_transaction_id():
    result = split_transaction_id("abc_def_-none-_1").tolist()

    assert result == ["ABC", "DEF", "-NONE-", "1", "ABC_DEF_-NONE-_1"]


def test_get_deletion_file_date_non_matching_name():
    assert get_deletion_file_date(AwardCategory.CONTRACT, ASSISTANCE_FILE, "2020-01-01") is None
    assert get_deletion_file_date(AwardCategory.ASSISTANCE, CONTRACT_FILE, "2020-01-01") is None
    assert get_deletion_file_date(AwardCategory.CONTRACT, "not_a_deletion_file.csv", "2020-01-01") is None


def test_get_deletion_file_date_start_boundary():
    # Contract files are made in the evening so the file on the start date is included; assistance is excluded
    assert get_deletion_file_date(AwardCategory.CONTRACT, CONTRACT_FILE, "2020-01-15") == "2020-01-15"
    assert get_deletion_file_date(AwardCategory.CONTRACT, CONTRACT_FILE, "2020-01-16") is None
    assert get_deletion_file_date(AwardCategory.ASSISTANCE, ASSISTANCE_FILE, "2020-01-15") is None
    assert get_deletion_file_date(AwardCategory.ASSISTANCE, ASSISTANCE_FILE, "2020-01-14") == "2020-01-15"


def test_get_deletion_file_date_end_boundary():
    # Contract files are made in the evening so the file on the end date is excluded; assistance is included
    assert get_deletion_file_date(AwardCategory.CONTRACT, CONTRACT_FILE, "2020-01-01", "2020-01-15") is None
    assert get_deletion_file_date(AwardCategory.CONTRACT, CONTRACT_FILE, "2020-01-01", "2020-01-16") == "2020-01-15"
    assert get_deletion_file_date(AwardCategory.ASSISTANCE, ASSISTANCE_FILE, "2020-01-01", "2020-01-15") == "2020-01-15"
    assert get_deletion_file_date(AwardCategory.ASSISTANCE, ASSISTANCE_FILE, "2020-01-01", "2020-01-14") is None


def _deletion_records(category: AwardCategory, unique_ids_by_date: dict[str, list[str]]) -> MonthlyDeletionRecords:
    records = MonthlyDeletionRecords("2020-01-01")
    records._subtier_codes = {"097": ["0091"], "012": ["0012"]}
    key = "detached_award_proc_unique" if category == AwardCategory.CONTRACT else "afa_generated_unique"
    for match_date, unique_ids in unique_ids_by_date.items():
        df = records._split_unique_identifier(category, pd.DataFrame({key: unique_ids}))
        records._deletions.setdefault(category, []).append((match_date, df))
    return records


def test_get_deletions_assistance_filters_agency_and_dedupes():
    records = _deletion_records(
        AwardCategory.ASSISTANCE,
        {
            "2020-01-10": ["0091_fain1_-none-_10.001_0", "0012_fain2_-none-_10.002_0"],
            "2020-01-12": ["0091_fain1_-none-_10.001_0"],
        },
    )
    columns = [
        "correction_delete_ind",
        "assistance_transaction_unique_key",
        "award_id_fain",
        "awarding_sub_agency_code",
        "recipient_name",
        "last_modified_date",
    ]

    result = records.get_deletions(AwardCategory.ASSISTANCE, "097", columns)

    assert list(result.columns) == columns
    assert len(result.index) == 1
    row = result.iloc[0]
    assert row["correction_delete_ind"] == "D"
    assert row["awarding_sub_agency_code"] == "0091"
    assert row["award_id_fain"] == "FAIN1"
    assert row["recipient_name"] == ""
    # The most recent record is the one that is kept
    assert row["last_modified_date"] == "2020-01-12"

    assert len(records.get_deletions(AwardCategory.ASSISTANCE, "all", columns).index) == 2


def test_get_deletions_contract_unique_columns():
    records = _deletion_records(AwardCategory.CONTRACT, {"2020-01-10": ["97_-none-_piid1_0_-none-_0"]})
    columns = [
        "correction_delete_ind",
        "agency_id",
        "contract_transaction_unique_key",
        "parent_award_agency_id",
        "award_id_piid",
        "modification_number",
        "parent_award_id_piid",
        "transaction_number",
        "federal_action_obligation",
    ]

    result = records.get_deletions(AwardCategory.CONTRACT, "all", columns)

    assert len(result.index) == 1
    assert result.iloc[0].to_dict() == {
        "correction_delete_ind": "D",
        "agency_id": "97",
        "contract_transaction_unique_key": "97_-NONE-_PIID1_0_-NONE-_0",
        "parent_award_agency_id": "",
        "award_id_piid": "PIID1",
        "modification_number": "0",
        "parent_award_id_piid": "",
        "transaction_number": "0",
        "federal_action_obligation": "",
    }


def test_get_deletions_no_records():
    records = MonthlyDeletionRecords("2020-01-01")
    columns = ["correction_delete_ind", "agency_id"]

    result = records.get_deletions(AwardCategory.CONTRACT, "all", columns)

    assert len(result.index) == 0
    assert list(result.columns) == columns


def test_append_deletions_to_file(tmp_path):
    file_path = tmp_path / "file.csv"
    # No trailing newline, like some Spark output
    file_path.write_text("a,b\n1,2")
    deletions = pd.DataFrame({"a": ["D", "D"], "b": ["x", "y,z"]})

    appended = append_deletions_to_file(deletions, file_path)

    assert appended == 2
    assert file_path.read_text() == 'a,b\n1,2\nD,x\nD,"y,z"\n'


def test_append_deletions_to_file_without_deletions(tmp_path):
    file_path = tmp_path / "file.csv"
    file_path.write_text("a,b\n")

    assert append_deletions_to_file(pd.DataFrame(columns=["a", "b"]), file_path) == 0
    assert file_path.read_text() == "a,b\n"


def test_count_deletions_matches_get_deletions():
    records = _deletion_records(
        AwardCategory.ASSISTANCE,
        {
            "2020-01-10": ["0091_fain1_-none-_10.001_0", "0012_fain2_-none-_10.002_0"],
            "2020-01-12": ["0091_fain1_-none-_10.001_0"],
        },
    )
    columns = ["correction_delete_ind", "awarding_sub_agency_code", "award_id_fain"]

    assert records.count_deletions(AwardCategory.ASSISTANCE, "097") == 1
    assert records.count_deletions(AwardCategory.ASSISTANCE, "all") == 2
    assert records.count_deletions(AwardCategory.ASSISTANCE, "097") == len(
        records.get_deletions(AwardCategory.ASSISTANCE, "097", columns).index
    )


def test_count_deletions_no_records():
    assert MonthlyDeletionRecords("2020-01-01").count_deletions(AwardCategory.CONTRACT, "all") == 0


def test_append_deletions_to_files_splits_evenly(tmp_path):
    file_paths = []
    for number in range(3):
        file_path = tmp_path / f"file_{number}.csv"
        file_path.write_text("a,b\n")
        file_paths.append(file_path)
    deletions = pd.DataFrame({"a": ["D"] * 7, "b": [str(number) for number in range(7)]})

    appended = append_deletions_to_files(deletions, file_paths)

    assert appended == 7
    # 7 rows over 3 files: the first file gets the remainder
    assert [len(path.read_text().splitlines()) - 1 for path in file_paths] == [3, 2, 2]
    # Every deletion is written exactly once and in order
    all_values = [line.split(",")[1] for path in file_paths for line in path.read_text().splitlines()[1:]]
    assert all_values == [str(number) for number in range(7)]


def test_append_deletions_to_files_without_deletions_or_files(tmp_path):
    file_path = tmp_path / "file.csv"
    file_path.write_text("a,b\n")

    assert append_deletions_to_files(pd.DataFrame(columns=["a", "b"]), [file_path]) == 0
    assert append_deletions_to_files(pd.DataFrame({"a": ["D"], "b": ["1"]}), []) == 0
    assert file_path.read_text() == "a,b\n"
