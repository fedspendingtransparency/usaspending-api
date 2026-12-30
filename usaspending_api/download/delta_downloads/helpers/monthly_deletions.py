"""
Deletion handling for monthly delta downloads.

This mirrors the logic of the Postgres-based `populate_monthly_delta_files` command: transactions deleted since the
start of the delta are read from the deleted transaction journal files in S3 and appended, with a correction/deletion
indicator of "D", to the end of the delta file.
"""

import io
import logging
import re
from datetime import date, datetime
from pathlib import Path

import pandas as pd
from django.conf import settings

from usaspending_api.common.helpers.s3_helpers import get_s3_bucket
from usaspending_api.download.delta_downloads.helpers.enums import AwardCategory
from usaspending_api.references.models import SubtierAgency

logger = logging.getLogger(__name__)

DELETION_INDICATOR = "D"

# TODO: This duplicates the mapping found at populate_monthly_delta_files.py:26. The Postgres implementation
#       should be removed in a future sprint. This is why the details are duplicated in this file.
DELETION_MAPPINGS = {
    AwardCategory.CONTRACT: {
        "agency_field": "agency_id",
        "column_headers": {
            0: "agency_id",
            1: "parent_award_agency_id",
            2: "award_id_piid",
            3: "modification_number",
            4: "parent_award_id_piid",
            5: "transaction_number",
            6: "contract_transaction_unique_key",
        },
        "match": re.compile(r"(?P<month>\d{2})-(?P<day>\d{2})-(?P<year>\d{4})_delete_records_(IDV|award)_\d{10}.csv"),
        "unique_iden": "detached_award_proc_unique",
    },
    AwardCategory.ASSISTANCE: {
        "agency_field": "awarding_sub_agency_code",
        "column_headers": {
            0: "awarding_sub_agency_code",
            1: "award_id_fain",
            2: "award_id_uri",
            3: "cfda_number",
            4: "modification_number",
            5: "assistance_transaction_unique_key",
        },
        "match": re.compile(r"(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})_FABSdeletions_\d{10}.csv"),
        "unique_iden": "afa_generated_unique",
    },
}


def split_transaction_id(tid: str) -> pd.Series:
    """
    Split the transaction id on underscores and append the original transaction id to the result. The returned
    components should conform to the column definitions provided in DELETION_MAPPINGS[category]["column_headers"].

    USAspending uppercases transaction unique ids, but older versions of Broker did not so we uppercase just to be
    safe. It won't hurt anything to uppercase an uppercased id.
    """
    tid = tid.upper()
    return pd.Series(tid.split("_") + [tid])


def get_deletion_file_date(  # noqa: PLR0911
    category: AwardCategory, file_name: str, start_date: str, end_date: str | None = None
) -> str | None:
    """
    Return the date (YYYY-MM-DD) of a deletion file if it is within the date range being processed; otherwise None.

    Contract deletion files are made in the evening and assistance files in the morning so the boundaries on each
    differ slightly: the file for the start date is included for contracts and excluded for assistance, and the file
    for the end date is excluded for contracts and included for assistance.
    """
    re_match = DELETION_MAPPINGS[category]["match"].match(file_name)
    if not re_match:
        return None

    year, month, day = re_match.group("year"), re_match.group("month"), re_match.group("day")
    file_date = date(int(year), int(month), int(day))
    start = datetime.strptime(start_date, "%Y-%m-%d").date()
    is_contract = category == AwardCategory.CONTRACT

    if (is_contract and file_date < start) or (not is_contract and file_date <= start):
        return None

    if end_date:
        end = datetime.strptime(end_date, "%Y-%m-%d").date()
        if (is_contract and file_date >= end) or (not is_contract and file_date > end):
            return None

    return f"{year}-{month}-{day}"


class MonthlyDeletionRecords:
    """
    Loads the FABS and FPDS files once and provides the deletion rows for any agency.

    All S3 and database access happens in `load` so that the lookups done while finalizing downloads (potentially
    from multiple threads) only read from memory.
    """

    def __init__(self, start_date: str, end_date: str | None = None):
        self.start_date = start_date
        self.end_date = end_date
        self._deletions: dict[AwardCategory, list[tuple[str, pd.DataFrame]]] = {}
        self._subtier_codes: dict[str, list[str]] = {}

    def load(self, categories: set[AwardCategory], agency_codes: list[str]) -> None:
        logger.info("Retrieving deletion records from S3 files")
        self._load_subtier_codes(agency_codes)

        bucket = get_s3_bucket(settings.DELETED_TRANSACTION_JOURNAL_FILES, region_name=settings.USASPENDING_AWS_REGION)
        for obj in bucket.objects.all():
            for category in categories:
                match_date = get_deletion_file_date(category, obj.key, self.start_date, self.end_date)
                if not match_date:
                    continue

                df = pd.read_csv(io.BytesIO(obj.get()["Body"].read()))
                df = self._split_unique_identifier(category, df)
                if len(df.index) == 0:
                    continue
                self._deletions.setdefault(category, []).append((match_date, df))

        for category in categories:
            total = sum(len(df.index) for _, df in self._deletions.get(category, []))
            logger.info(f"Found {total:,} {category.title} deletion records before agency filtering")

    def _load_subtier_codes(self, agency_codes: list[str]) -> None:
        toptier_codes = [code for code in agency_codes if code != "all"]
        rows = SubtierAgency.objects.filter(agency__toptier_agency__toptier_code__in=toptier_codes).values_list(
            "agency__toptier_agency__toptier_code", "subtier_code"
        )
        for toptier_code, subtier_code in rows:
            self._subtier_codes.setdefault(toptier_code, []).append(subtier_code)

    @staticmethod
    def _split_unique_identifier(category: AwardCategory, df: pd.DataFrame) -> pd.DataFrame:
        """Split the unique identifier into usable columns"""
        mapping = DELETION_MAPPINGS[category]
        return (
            df[mapping["unique_iden"]]
            .apply(split_transaction_id)
            .replace("-none-", "")
            .replace("-NONE-", "")
            .reset_index()  # adding to handle API bug which caused a Series to be returned
            .rename(columns=mapping["column_headers"])
        )

    def _deduplicate(self, category: AwardCategory, agency_code: str) -> tuple[pd.DataFrame, int]:
        """
        Returns the de-duplicated deletion records for the agency (or "all") and the number of duplicates removed.
        Only the identifying columns (and the date of the deletion file) are included so that this is inexpensive.
        """
        mapping = DELETION_MAPPINGS[category]
        header_columns = list(mapping["column_headers"].values())

        frames = []
        for match_date, df in self._deletions.get(category, []):
            if agency_code != "all":
                df = df[df[mapping["agency_field"]].isin(self._subtier_codes.get(agency_code, []))]
                if len(df.index) == 0:
                    continue
            frames.append(df[header_columns].assign(last_modified_date=match_date))

        if not frames:
            return pd.DataFrame(columns=[*header_columns, "last_modified_date"]), 0

        all_deletions = pd.concat(frames, ignore_index=True)
        all_deletions = all_deletions.sort_values(["last_modified_date"] + header_columns)
        deduped = all_deletions.drop_duplicates(subset=header_columns, keep="last")
        return deduped, len(all_deletions.index) - len(deduped.index)

    def count_deletions(self, category: AwardCategory, agency_code: str) -> int:
        """Returns the number of de-duplicated deletion records that will be added for the agency (or "all")"""
        deduped, _ = self._deduplicate(category, agency_code)
        return len(deduped.index)

    def get_deletions(self, category: AwardCategory, agency_code: str, ordered_columns: list[str]) -> pd.DataFrame:
        """
        Returns the de-duplicated deletion records for the agency (or "all") with the columns in the order they
        appear in the download file.
        """
        header_columns = list(DELETION_MAPPINGS[category]["column_headers"].values())
        ordered_columns = list(ordered_columns)
        if "correction_delete_ind" not in ordered_columns:
            ordered_columns = ["correction_delete_ind"] + ordered_columns

        deduped, removed = self._deduplicate(category, agency_code)
        logger.info(f"Removed {removed} duplicated deletion records for {category.title} agency '{agency_code}'")

        # The (very wide) download columns are not created until after the records have been de-duplicated
        return self._build_download_columns(deduped, header_columns, ordered_columns)

    @staticmethod
    def _build_download_columns(
        deduped: pd.DataFrame, header_columns: list[str], ordered_columns: list[str]
    ) -> pd.DataFrame:
        """Create all of the columns of the download, in order, in a single step"""
        columns = {}
        for column in ordered_columns:
            if column == "correction_delete_ind":
                columns[column] = DELETION_INDICATOR
            elif column == "last_modified_date" or column in header_columns:
                columns[column] = deduped[column]
            else:
                columns[column] = ""
        return pd.DataFrame(columns, index=deduped.index)


def append_deletions_to_file(deletions: pd.DataFrame, file_path: str | Path) -> int:
    """Append the deletion records to the end of a local CSV file and return the number of rows appended"""
    if len(deletions.index) == 0:
        return 0

    # Spark does not guarantee the output ends with a newline; avoid joining the first deletion to the last row
    with open(file_path, "rb+") as file:
        file.seek(0, 2)
        if file.tell() > 0:
            file.seek(-1, 2)
            if file.read(1) != b"\n":
                file.write(b"\n")

    deletions.to_csv(file_path, mode="a", header=False, index=False)
    return len(deletions.index)


def append_deletions_to_files(deletions: pd.DataFrame, file_paths: list[str | Path]) -> int:
    """
    Append the deletion records to the end of the local CSV files, split as evenly as possible between them so that
    no single file grows much beyond the others. Returns the number of rows appended.
    """
    if len(deletions.index) == 0 or not file_paths:
        return 0

    base_size, remainder = divmod(len(deletions.index), len(file_paths))
    start = 0
    for index, file_path in enumerate(file_paths):
        size = base_size + (1 if index < remainder else 0)
        append_deletions_to_file(deletions.iloc[start : start + size], file_path)
        start += size
    return len(deletions.index)
