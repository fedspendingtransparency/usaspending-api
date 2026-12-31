import concurrent.futures
import itertools
import logging
import re
from copy import deepcopy
from datetime import datetime
from pathlib import Path
from typing import Any, NamedTuple

import boto3
from django.core.management import BaseCommand, CommandParser
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

from usaspending_api import settings
from usaspending_api.common.helpers.download_csv_strategies import CSVDownloadMetadata, SparkToCSVStrategy
from usaspending_api.common.helpers.fiscal_year_helpers import create_fiscal_year_list, generate_fiscal_year
from usaspending_api.common.helpers.s3_helpers import delete_s3_objects, get_s3_bucket, upload_download_file_to_s3
from usaspending_api.common.helpers.spark_helpers import configure_spark_session, get_active_spark_session
from usaspending_api.common.helpers.timing_helpers import Timer as BaseTimer
from usaspending_api.common.spark.configs import DEFAULT_EXTRA_CONF
from usaspending_api.config import CONFIG
from usaspending_api.download.delta_downloads.abstract_factories.monthly_download_factory import (
    MonthlyDownload,
)
from usaspending_api.download.delta_downloads.filters.monthly_download_filters import MonthlyDownloadFilters
from usaspending_api.download.delta_downloads.helpers.enums import AwardCategory, MonthlyType
from usaspending_api.download.delta_downloads.helpers.monthly_deletions import (
    MonthlyDeletionRecords,
    append_deletions_to_files,
)
from usaspending_api.download.delta_downloads.transaction_assistance_monthly import (
    TransactionAssistanceMonthlyDownloadFactory,
)
from usaspending_api.download.delta_downloads.transaction_contract_monthly import (
    TransactionContractMonthlyDownloadFactory,
)
from usaspending_api.download.filestreaming.download_generation import EXCEL_ROW_LIMIT
from usaspending_api.download.filestreaming.zip_file import append_files_to_zip_file
from usaspending_api.references.models import ToptierAgency

logger = logging.getLogger(__name__)

# This command runs thousands of Spark jobs in a single Spark session. The Spark driver keeps the history of recent
# SQL executions, jobs and stages (including the description of each query plan, which for these downloads lists
# hundreds of columns) in memory for the UI and history server. These are static settings, so they only take effect
# when this command creates the Spark session; the defaults are 1000 for each of them.
SPARK_HISTORY_CONF = {
    "spark.sql.ui.retainedExecutions": "50",
    "spark.ui.retainedJobs": "100",
    "spark.ui.retainedStages": "100",
}


class DownloadFuture(NamedTuple):
    download: MonthlyDownload
    future: concurrent.futures.Future


class Timer(BaseTimer):
    def __init__(self, message: str | None = None):
        super().__init__(message=message, success_logger=logger.info, failure_logger=logger.error)


class Command(BaseCommand):
    bucket: "boto3.resources.factory.s3.Instance"
    deletion_records: MonthlyDeletionRecords | None = None
    empty_file_dfs: dict[AwardCategory, DataFrame]
    monthly_type = MonthlyType
    spark: SparkSession
    verbosity: int
    working_dir_path = Path(settings.CSV_LOCAL_PATH)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

        self.abbreviation_to_toptier_lookup = {}
        self.toptier_to_abbreviation_lookup = {}
        # All toptier agencies are used (a superset of the user selectable agencies) so that a file is available for
        # every agency that could be requested; the agencies without any data still don't produce a delta file
        for toptier_agency in ToptierAgency.objects.values("abbreviation", "toptier_code"):
            abbreviation, toptier_code = toptier_agency["abbreviation"], toptier_agency["toptier_code"]
            if abbreviation:
                self.abbreviation_to_toptier_lookup[abbreviation] = toptier_code
            self.toptier_to_abbreviation_lookup[toptier_code] = abbreviation

        # TODO: This could probably be updated to start at 2008 (similar to the settings.API_SEARCH_MIN_DATE),
        #       however, it is left at 2007 to match current usage of the Postgres command.
        self.fiscal_year_choices = create_fiscal_year_list(start_year=2007)

    def add_arguments(self, parser: CommandParser) -> None:
        parser.add_argument(
            "-o",
            "--overwrite",
            dest="overwrite",
            action="store_true",
            default=False,
            help="Generate and upload files regardless if they have already been uploaded that day",
        )
        parser.add_argument(
            "-ac",
            "--award-categories",
            dest="award_categories",
            nargs="*",
            default=[category.value for category in AwardCategory],
            choices=[category.value for category in AwardCategory],
            type=str,
            help="Specific award categories",
        )
        parser.add_argument(
            "-e",
            "--empty-files",
            dest="empty_files",
            nargs="*",
            default=[],
            type=str,
            choices=[category.value for category in AwardCategory],
            help="Which download should include an empty file",
        )
        parser.add_argument(
            "-s",
            "--skip-local-cleanup",
            dest="cleanup",
            action="store_true",
            default=False,
            help="Deletes the previous version of the newly generated file after uploading"
            " (only applies if --local is also provided).",
        )
        parser.add_argument(
            "-n",
            "--num-threads",
            dest="num_threads",
            default=1,
            type=int,
            help="Number of threads to use when processing monthly downloads",
        )
        parser.add_argument(
            "-m",
            "--monthly-type",
            dest="monthly_type",
            choices=[monthly_type.value for monthly_type in MonthlyType],
            type=str,
            required=True,
            help="Type of monthly download to generate",
        )
        parser.add_argument(
            "-b",
            "--bucket-name",
            dest="bucket_name",
            default=CONFIG.MONTHLY_DOWNLOAD_S3_BUCKET_NAME,
            type=str,
            help="Location where downloads will be stored",
        )
        parser.add_argument(
            "-ad",
            "--as-of-date",
            dest="as_of_date",
            type=str,
            default=None,
            help=(
                "Overwrite the dynamically generated 'as_of_date' used in the download file name. Requires a format "
                "of yyyyMMdd (e.g., 20260930). If not provided a default of the date the job started is used across "
                "all files generated."
            ),
        )

        agency_group = parser.add_mutually_exclusive_group()
        agency_group.add_argument(
            "-all",
            "--all-agencies",
            dest="all_agencies",
            action="store_true",
            default=False,
            help=(
                "Generates a download for each agency that is user selectable and the download that combines all "
                "agencies (the 'All' file). Cannot be used with '--agencies'."
            ),
        )
        agency_group.add_argument(
            "-a",
            "--agencies",
            dest="agencies",
            nargs="+",
            default=[],
            choices=[*self.abbreviation_to_toptier_lookup.keys(), *self.toptier_to_abbreviation_lookup.keys()],
            type=str,
            help="Specific toptier agency codes or abbreviations. Cannot be used with '--all-agencies'.",
        )
        parser.add_argument(
            "-iaf",
            "--include-all-file",
            dest="include_all_file",
            action="store_true",
            default=False,
            help=(
                "Also generates the download that combines all agencies (the 'All' file). Can be used on its own "
                "or with '--agencies'; it is already included by '--all-agencies'."
            ),
        )

        full_group = parser.add_argument_group(
            title="full", description=f"Options that are only valid for the '{MonthlyType.FULL.value}' monthly type"
        )
        full_group.add_argument(
            "-fy",
            "--fiscal-years",
            dest="fiscal_years",
            nargs="+",
            default=None,  # Default value is handled during validation
            choices=self.fiscal_year_choices,
            type=int,
            help="Specific fiscal years; defaults to all fiscal years",
        )

        delta_group = parser.add_argument_group(
            title="delta", description=f"Options that are only valid for the '{MonthlyType.DELTA.value}' monthly type"
        )
        delta_group.add_argument(
            "-d",
            "--delta-start-date",
            dest="delta_start_date",
            default=None,
            type=str,
            help=f"Start date for delta downloads (YYYY-MM-DD); required for '{MonthlyType.DELTA.value}' monthly type",
        )
        delta_group.add_argument(
            "-sd",
            "--skip-deleted",
            dest="skip_deleted",
            action="store_true",
            help=(
                "Skips the adding of deleted transactions from S3 into the download; this should only be used for "
                "debugging purposes"
            ),
        )
        delta_group.add_argument(
            "--debugging-end-date",
            dest="debugging_end_date",
            default=None,
            type=str,
            help=(
                "This was added to help with debugging and should not be used for production runs as the cutoff "
                "logic is imprecise. Only records updated before this date (YYYY-MM-DD) are included."
            ),
        )

    def handle(self, *args, **options) -> None:
        validated_options = self.validate_options(options)
        self.verbosity = validated_options["verbosity"]

        # This is the setting used by current download process(es). We override with monthly download bucket name
        # to provide more shared functionality between downloads.
        CONFIG.BULK_DOWNLOAD_S3_BUCKET_NAME = validated_options["bucket_name"]

        if not self.working_dir_path.exists():
            self.working_dir_path.mkdir()

        self.monthly_type = MonthlyType(validated_options["monthly_type"])
        self.bucket = get_s3_bucket(CONFIG.BULK_DOWNLOAD_S3_BUCKET_NAME)
        self.spark, spark_created_by_command = self.setup_spark_session()

        self.empty_file_dfs = {
            category: self.get_empty_dataframe(category) for category in validated_options["empty_files"]
        }

        current_date = validated_options["as_of_date"] or datetime.strftime(datetime.today(), "%Y%m%d")
        download_prefixes_to_skip = (
            [] if validated_options["overwrite"] else self.get_existing_download_file_prefixes(current_date)
        )

        downloads_to_process = self.get_downloads_to_process(current_date, download_prefixes_to_skip, validated_options)

        # Deleted transactions are only part of delta downloads; they are loaded once and then added to each download
        # while finalizing it.
        self.deletion_records = None
        if downloads_to_process and self.monthly_type == MonthlyType.DELTA and not validated_options["skip_deleted"]:
            self.deletion_records = MonthlyDeletionRecords(
                validated_options["delta_start_date"], validated_options["debugging_end_date"]
            )
            self.deletion_records.load(
                categories={download.category for download in downloads_to_process},
                agency_codes=validated_options["agencies"],
            )

        download_status = {"success": [], "failed": []}

        with (
            Timer(f"Generating {len(downloads_to_process)} downloads"),
            concurrent.futures.ThreadPoolExecutor(
                max_workers=validated_options["num_threads"]
            ) as generate_download_executor,
        ):
            # There is the possibility that generating the Spark downloads inside of threads may introduce a race
            # condition that fails randomly. This should be monitored, but the benefits of a threaded approach
            # outweigh the changes needed if it occurs. If the race condition does show and proves to be problem then
            # this should set "max_workers=1" in the thread pool above and move more into the finalizing of the
            # download.
            generate_download_futures = [
                DownloadFuture(
                    download=download,
                    future=generate_download_executor.submit(self.generate_download_files, index, download),
                )
                for index, download in enumerate(downloads_to_process, start=1)
            ]

            # This is left at the default to ensure number of workers are appropriate to the Spark Driver's resources.
            # These steps will be almost entirely Python processes that cannot be handed off to the Spark Executors.
            with concurrent.futures.ThreadPoolExecutor(
                max_workers=validated_options["num_threads"]
            ) as finalize_download_executor:
                finalize_download_futures = {
                    finalize_download_executor.submit(self.finalize_download, index, download, future): download
                    for index, (download, future) in enumerate(
                        generate_download_futures, start=1 + len(generate_download_futures)
                    )
                }
                for future in concurrent.futures.as_completed(finalize_download_futures):
                    download = finalize_download_futures[future]
                    try:
                        # We don't use the result, but want to make sure this didn't run into an exception
                        future.result()
                        download_status["success"].append(download)
                    except Exception:
                        # Log the exception, but continue processing; capture failed downloads at the end
                        logger.exception(f"Error occurred while finalizing download: {download.file_names[0]}")
                        download_status["failed"].append(download)

        if self.verbosity > 1:
            logger.info("The following downloads were successfully generated:")
            for download in sorted(download_status["success"], key=lambda d: d.file_name_prefix):
                logger.info(f"\t{download.file_names[0]}")

        if download_status["failed"]:
            logger.error("The following downloads failed to generate:")
            for download in sorted(download_status["failed"], key=lambda d: d.file_name_prefix):
                logger.info(f"\t{download.file_names[0]}")
            raise RuntimeError(
                f"{len(download_status['failed'])} of {len(downloads_to_process)} downloads failed to generate"
                " (see logs for more details)."
            )

        if spark_created_by_command:
            self.spark.stop()

    def validate_agency_options(self, options: dict[str, Any]) -> None:
        if not options["all_agencies"] and len(options["agencies"]) == 0 and not options["include_all_file"]:
            raise ValueError(
                "At least one of the following arguments is required: "
                "'--all-agencies', '--agencies', or '--include-all-file'"
            )

        if options["all_agencies"]:
            options["agencies"] = [*self.toptier_to_abbreviation_lookup.keys()]
        else:
            options["agencies"] = [
                val if val in self.toptier_to_abbreviation_lookup.keys() else self.abbreviation_to_toptier_lookup[val]
                for val in options["agencies"]
            ]

        # "all" is only used internally to represent the download that combines all agencies; it can't be provided
        # as an agency by the user. The "--all-agencies" option includes this file as well.
        if options["include_all_file"] or options["all_agencies"]:
            options["agencies"].append("all")

    def validate_options(self, options: dict[str, Any]) -> dict[str, Any]:
        """
        This validates the usage of the options, not the actual content.
        The content is validated by Pydantic within the filter classes themselves.
        """
        result = deepcopy(options)
        self.validate_agency_options(result)

        match result["monthly_type"]:
            case MonthlyType.DELTA:
                if result["delta_start_date"] is None:
                    raise ValueError(f"--delta-start-date is required for '{MonthlyType.DELTA.value}' monthly type")
                if result["fiscal_years"] is not None:
                    raise ValueError(f"--fiscal-years is not supported for '{MonthlyType.DELTA.value}' monthly type")
            case MonthlyType.FULL:
                if result.get("fiscal_years") is None:
                    # This is handled outside the "default" value in argparse so delta logic can correct user input
                    # if fiscal_years is provided
                    result["fiscal_years"] = self.fiscal_year_choices
                if result["skip_deleted"]:
                    raise ValueError(f"--skip-deleted is not supported for '{MonthlyType.FULL.value}' monthly type")
                if result["debugging_end_date"] is not None:
                    raise ValueError(
                        f"--debugging-end-date is not supported for '{MonthlyType.FULL.value}' monthly type"
                    )
        return result

    def get_downloads_to_process(
        self, as_of_date: str, downloads_prefixes_to_skip: list[str], options: dict[str, Any]
    ) -> list[MonthlyDownload]:
        """Build the downloads for the validated options of the monthly type, excluding any that should be skipped"""
        award_categories = set(options["award_categories"]) | set(self.empty_file_dfs)

        if self.monthly_type == MonthlyType.DELTA:
            return self._get_delta_downloads(
                as_of_date,
                downloads_prefixes_to_skip,
                options["agencies"],
                award_categories,
                options["delta_start_date"],
                options["debugging_end_date"],
            )
        return self._get_full_downloads(
            as_of_date, downloads_prefixes_to_skip, options["agencies"], options["fiscal_years"], award_categories
        )

    def _get_delta_downloads(
        self,
        as_of_date: str,
        downloads_prefixes_to_skip: list[str],
        agencies: list[str],
        award_categories: set[AwardCategory],
        delta_start_date: str,
        debugging_end_date: str | None,
    ) -> list[MonthlyDownload]:
        # For DELTA downloads, we don't iterate over fiscal years
        result = []
        for agency_code, award_category in itertools.product(agencies, award_categories):
            filter_kwargs = {
                "as_of_date": as_of_date,
                "delta_start_date": delta_start_date,
                "debugging_end_date": debugging_end_date,
            }
            download = self._build_download(agency_code, award_category, filter_kwargs, downloads_prefixes_to_skip)
            if download is not None:
                result.append(download)
        return result

    def _get_full_downloads(
        self,
        as_of_date: str,
        downloads_prefixes_to_skip: list[str],
        agencies: list[str],
        fiscal_years: list[int],
        award_categories: set[AwardCategory],
    ) -> list[MonthlyDownload]:
        result = []
        for agency_code, fiscal_year, award_category in itertools.product(agencies, fiscal_years, award_categories):
            filter_kwargs = {"as_of_date": as_of_date, "fiscal_year": fiscal_year}
            download = self._build_download(agency_code, award_category, filter_kwargs, downloads_prefixes_to_skip)
            if download is not None:
                result.append(download)
        return result

    def _build_download(
        self,
        agency_code: str,
        award_category: AwardCategory,
        filter_kwargs: dict[str, Any],
        downloads_prefixes_to_skip: list[str],
    ) -> MonthlyDownload | None:
        """Returns the download for the agency and award category, or None if it should be skipped"""
        if agency_code != "all":
            filter_kwargs = {**filter_kwargs, "awarding_toptier_agency_code": agency_code}
        download_filters = MonthlyDownloadFilters(**filter_kwargs)
        factory_class = (
            TransactionAssistanceMonthlyDownloadFactory
            if award_category == AwardCategory.ASSISTANCE
            else TransactionContractMonthlyDownloadFactory
        )
        download = factory_class(self.spark, download_filters).get_download(self.monthly_type)

        if download.file_name_prefix in downloads_prefixes_to_skip:
            logger.info(f"Skipping {download.file_names[0]}")
            return None
        return download

    def get_existing_download_file_prefixes(self, as_of_date: str) -> list[str]:
        result = []
        for obj in self.bucket.objects.all():
            pattern = rf"^(.*_{self.monthly_type.title})_{as_of_date}.zip$"
            match = re.fullmatch(pattern, obj.key)
            if match:
                result.append(match.group(1))
        return result

    def setup_spark_session(self) -> tuple[SparkSession, bool]:
        spark = get_active_spark_session()
        spark_created_by_command = False
        if not spark:
            spark_created_by_command = True
            spark = configure_spark_session(**DEFAULT_EXTRA_CONF, **SPARK_HISTORY_CONF, spark_context=spark)
        return spark, spark_created_by_command

    def cleanup(self, path_list: list[Path | str]) -> None:
        for path in path_list:
            if isinstance(path, str):
                path = Path(path)
            if self.verbosity > 1:
                logger.info(f"Removing {path}")
            try:
                path.unlink(missing_ok=True)
            except OSError:
                # Cleanup is best-effort; a failure here must not mask the original error or abort other removals.
                logger.exception(f"Unable to remove {path}")

    def generate_download_files(self, index: int, monthly_download: MonthlyDownload) -> CSVDownloadMetadata:
        with Timer(self.thread_log_message(index, f"Generate download for {monthly_download.file_names[0]}")):
            try:
                df = self.empty_file_dfs.get(monthly_download.category, monthly_download.dataframes[0])
                download_file_name = monthly_download.file_names[0]
                zip_file_path = self.working_dir_path / f"{download_file_name}.zip"
                download_metadata = SparkToCSVStrategy(logger).download_to_csv(
                    source_sql=None,
                    destination_path=str(self.working_dir_path / download_file_name),
                    destination_file_name=download_file_name,
                    working_dir_path=str(self.working_dir_path),
                    download_zip_path=str(zip_file_path),
                    source_df=df,
                    spark=self.spark,
                    skip_s3_delete=True,
                    skip_zip_file=True,
                    extra_rows=self.get_deletion_count(monthly_download),
                )
            finally:
                # This only concerns in-memory Python objects in this process, not the generated files. The
                # "MonthlyDownload" objects stay referenced until the command finishes (by the list of downloads, the
                # futures, and the success / failed results reported at the end). Each object caches its Spark
                # DataFrame, and a DataFrame keeps its wide query plan in the memory of the Spark driver for as long
                # as it is referenced. Release it now that the data has been written so the driver's memory doesn't
                # grow with every download that is generated.
                monthly_download.release_dataframes()
            logger.info(self.thread_log_message(index, f"Download contains {download_metadata.number_of_rows} rows"))
        return download_metadata

    def finalize_download(
        self, index: int, monthly_download: MonthlyDownload, generate_download_future: concurrent.futures.Future
    ) -> CSVDownloadMetadata:
        file_name = monthly_download.file_names[0]
        try:
            download_metadata = generate_download_future.result()
        except Exception:
            logger.exception(
                self.thread_log_message(index, f"Error occurred while generating download for '{file_name}'")
            )
            raise

        with Timer(self.thread_log_message(index, f"Finalizing download for {file_name}")):
            file_paths = download_metadata.filepaths
            object_keys = download_metadata.object_keys
            zip_file_path = self.working_dir_path / f"{file_name}.zip"
            row_count = download_metadata.number_of_rows

            try:
                # Append the deleted transactions to the end of the files, split evenly between them; this isn't done
                # for the files that are explicitly requested to be empty. The number of files was chosen to leave room
                # for these records (see "get_deletion_count" which is used when generating the files).
                if self.deletion_records is not None and monthly_download.category not in self.empty_file_dfs:
                    deletions = self.deletion_records.get_deletions(
                        monthly_download.category,
                        monthly_download.filters.awarding_toptier_agency_code or "all",
                        monthly_download.column_names,
                    )
                    if row_count + len(deletions.index) > len(file_paths) * EXCEL_ROW_LIMIT:
                        raise RuntimeError(
                            f"Unable to add {len(deletions.index):,} deletion records to {file_name} without "
                            f"exceeding the limit of {EXCEL_ROW_LIMIT:,} rows per file"
                        )
                    deletion_count = append_deletions_to_files(deletions, file_paths)
                    row_count += deletion_count
                    logger.info(self.thread_log_message(index, f"Appended {deletion_count:,} deletion records"))

                # Like the Postgres monthly delta files, don't keep a delta download without any rows unless an empty
                # file was explicitly requested for the award category
                if (
                    self.monthly_type == MonthlyType.DELTA
                    and row_count == 0
                    and monthly_download.category not in self.empty_file_dfs
                ):
                    logger.info(self.thread_log_message(index, "No new, modified, or deleted data; discarding file"))
                    delete_s3_objects(CONFIG.BULK_DOWNLOAD_S3_BUCKET_NAME, key_list=object_keys)
                    return download_metadata

                if zip_file_path.exists():
                    logger.warning(self.thread_log_message(index, f"Removing pre-existing zip file {zip_file_path}"))
                    zip_file_path.unlink()

                logger.info(self.thread_log_message(index, f"Adding {len(file_paths)} files to zip file"))
                append_files_to_zip_file(file_paths, zip_file_path)

                logger.info(self.thread_log_message(index, "Uploading zip file to S3"))
                upload_download_file_to_s3(zip_file_path)

                logger.info(self.thread_log_message(index, f"Attempting to delete {len(object_keys)} S3 objects"))
                deleted_keys = delete_s3_objects(CONFIG.BULK_DOWNLOAD_S3_BUCKET_NAME, key_list=object_keys)

                if self.verbosity > 1:
                    logger.info(self.thread_log_message(index, f"Deleted {len(deleted_keys)} S3 objects"))
                    for key in deleted_keys:
                        logger.info(self.thread_log_message(index, f"Deleted key: {key}"))
            finally:
                # Always remove local artifacts (CSVs and the zip), including when an error occurs above, so
                # nothing is left behind to be picked up by a subsequent run.
                logger.info(self.thread_log_message(index, "Cleaning up"))
                self.cleanup([*file_paths, zip_file_path])

            return download_metadata

    def get_deletion_count(self, monthly_download: MonthlyDownload) -> int:
        """The number of deletion records that will be added to the download (0 if none are used for the download)"""
        if self.deletion_records is None or monthly_download.category in self.empty_file_dfs:
            return 0
        return self.deletion_records.count_deletions(
            monthly_download.category, monthly_download.filters.awarding_toptier_agency_code or "all"
        )

    @staticmethod
    def thread_log_message(index: int, message: str) -> str:
        """Convenience method to consistently format logs across threads"""
        return f"Thread #{index:05d} -- {message}"

    def get_empty_dataframe(self, category: AwardCategory) -> DataFrame:
        """
        Generate temporary download factory, filters, and downloads for the purpose of creating a blank file
        that matches the exact structure of the downloads generated with data.
        """
        if category == AwardCategory.ASSISTANCE:
            factory_class = TransactionAssistanceMonthlyDownloadFactory
        else:
            factory_class = TransactionContractMonthlyDownloadFactory

        # Generic filters for the purpose of bypassing the Pydantic checks
        if self.monthly_type == MonthlyType.DELTA:
            monthly_filters = MonthlyDownloadFilters(delta_start_date="2024-01-01")
        else:
            monthly_filters = MonthlyDownloadFilters(fiscal_year=generate_fiscal_year(datetime.today()))

        download = factory_class(self.spark, monthly_filters).get_download(self.monthly_type)

        # Create a schema using StringTypes for simplicity as the dataframe won't contain any data
        schema = StructType([StructField(col._jc.named().name(), StringType()) for col in download.select_cols])

        return self.spark.createDataFrame([], schema=schema)
