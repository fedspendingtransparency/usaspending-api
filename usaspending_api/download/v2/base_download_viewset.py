import json
from datetime import datetime, timezone
from typing import List, Optional, Type

from django.conf import settings
from django.db.models import Max
from pydantic import BaseModel, Field
from rest_framework.request import Request
from rest_framework.response import Response
from rest_framework.views import APIView

from usaspending_api.broker.lookups import EXTERNAL_DATA_TYPE_DICT
from usaspending_api.broker.models import ExternalDataLoadDate
from usaspending_api.common.api_versioning import (
    API_TRANSFORM_FUNCTIONS,
    api_transformations,
)
from usaspending_api.common.exceptions import InvalidParameterException
from usaspending_api.common.helpers.dict_helpers import order_nested_object
from usaspending_api.common.spark.jobs import LocalStrategy, SparkJobs
from usaspending_api.common.sqs.sqs_handler import DownloadLogic, get_sqs_queue
from usaspending_api.config import CONFIG
from usaspending_api.download.download_utils import (
    create_unique_filename,
    log_new_download_job,
)
from usaspending_api.download.filestreaming import download_generation
from usaspending_api.download.filestreaming.s3_handler import S3Handler
from usaspending_api.download.helpers import write_to_download_log as write_to_log
from usaspending_api.download.lookups import JOB_STATUS_DICT, VALUE_MAPPINGS
from usaspending_api.download.models.download_job import DownloadJob
from usaspending_api.download.v2.download_column_historical_lookups import query_paths
from usaspending_api.download.v2.request_validations import DownloadValidatorBase
from usaspending_api.submissions.models import DABSSubmissionWindowSchedule


class DownloadJobMessage(BaseModel):
    download_job_id: int = Field(gt=0)
    download_logic: DownloadLogic
    job_name: str | None = None

    @classmethod
    def from_json(cls, body: str) -> "DownloadJobMessage":
        return cls.model_validate_json(body)


@api_transformations(api_version=settings.API_VERSION, function_list=API_TRANSFORM_FUNCTIONS)
class BaseDownloadViewSet(APIView):
    def post(
        self,
        request: Request,
        validator_type: Type[DownloadValidatorBase],
        origination: Optional[str] = None,
    ) -> Response:
        validator = validator_type(request.data)
        json_request = validator.json_request
        self.validate_columns(json_request)

        sorted_json_request = order_nested_object(json_request)

        # Keeps specified columns in the same order
        if "columns" in json_request:
            sorted_json_request["columns"] = json_request["columns"]

        # Keeps spending_level in the same order (deduplicated but not sorted)
        if "spending_level" in json_request:
            sorted_json_request["spending_level"] = json_request["spending_level"]

        # Keeps download_types in the same order (derived from spending_level order)
        if "download_types" in json_request:
            sorted_json_request["download_types"] = json_request["download_types"]

        # Check if download is pre-generated
        pre_generated_download = sorted_json_request.pop("pre_generated_download", None)
        if pre_generated_download:
            download_job = (
                DownloadJob.objects.filter(
                    file_name__startswith=pre_generated_download["name_match"],
                    json_request__contains=pre_generated_download["request_match"],
                    error_message__isnull=True,
                )
                .order_by("-update_date")
                .first()
            )
            return self.build_download_response(download_job)

        # Check if the same request has been called today
        ordered_json_request = json.dumps(sorted_json_request)
        cached_download = self._get_cached_download(ordered_json_request, sorted_json_request.get("download_types", []))

        if cached_download and not settings.IS_LOCAL:
            # By returning the cached files, there should be no duplicates on a daily basis
            write_to_log(message=f"Generating file from cached download job ID: {cached_download.download_job_id}")
            return self.build_download_response(cached_download)

        final_output_zip_name = create_unique_filename(sorted_json_request, origination=origination)
        download_job = DownloadJob.objects.create(
            job_status_id=JOB_STATUS_DICT["ready"],
            file_name=final_output_zip_name,
            json_request=json.dumps(sorted_json_request),
        )

        log_new_download_job(request, download_job)
        self.process_request(download_job, sorted_json_request)

        return self.build_download_response(download_job)

    @staticmethod
    def is_spark_download(json_request: dict) -> bool:
        return json_request["request_type"] == "account" and "award_financial" in json_request["download_types"]

    @staticmethod
    def is_duckdb_download(json_request: dict) -> bool:
        # TODO: Update the `spark_jobs` line in `process_request()` below to use DuckDB locally when
        #  DuckDB is fully integrated and tested
        return json_request["request_type"] == "account" and not (
            set(json_request.get("download_types", set())).isdisjoint(
                ["account_balances", "object_class_program_activity", "award_financial"]
            )
        )

    @staticmethod
    def validate_columns(json_request: dict) -> None:
        """Reject requested columns that none of the download's sources can produce.

        Uses the same query_paths lookup as get_download_sources() so that bad column names are returned as a 400 here
        instead of failing in the download worker.
        """

        requested_columns = json_request.get("columns", [])
        if not requested_columns:
            return

        available_columns = set()
        for download_type in json_request.get("download_types", []):
            mapping = VALUE_MAPPINGS.get(download_type, {})
            if mapping.get("sources_type") == "account":
                column_sets = [query_paths[mapping["table_name"]][json_request["account_level"]]]
            elif mapping.get("sources_type") == "disaster":
                column_sets = [query_paths["disaster"][mapping["table_name"]]]
            else:
                column_sets = query_paths[mapping["table_name"]].values()
            for columns in column_sets:
                available_columns.update(columns)

        invalid_columns = set(requested_columns) - available_columns
        if invalid_columns:
            raise InvalidParameterException(f"Unknown columns: {sorted(invalid_columns)}")

    def process_request(self, download_job: DownloadJob, json_request: dict) -> None:
        job_name = f"{settings.BULK_DOWNLOAD_SPARK_JOB_NAME_PREFIX}-{json_request['request_type']}"

        if settings.IS_LOCAL and settings.RUN_LOCAL_DOWNLOAD_IN_PROCESS:
            # Eagerly execute the download in this running process
            # if self.is_duckdb_download(json_request):
            #     spark_jobs = SparkJobs(DuckDBStrategy())
            #     spark_jobs.start(
            #         job_name=job_name,
            #         command_name="generate_spark_download",
            #         command_options=[
            #             f"--download-job-id={download_job.download_job_id}",
            #             "--skip-local-cleanup",
            #             "--use-duckdb"
            #         ],
            #         run_as_container=False,
            #     )
            if self.is_spark_download(json_request):
                spark_jobs = SparkJobs(LocalStrategy())
                spark_jobs.start(
                    job_name=job_name,
                    command_name="generate_spark_download",
                    command_options=[
                        f"--download-job-id={download_job.download_job_id}",
                        "--skip-local-cleanup",
                    ],
                    run_as_container=False,
                )
            else:
                download_generation.generate_download(download_job)
        else:
            # The keys used in the message bodies below are specific values expected by the SQS handlers
            if self.is_spark_download(json_request):
                # Fallback to the non-priority queue if the priority queue isn't setup
                queue_name = settings.PRIORITY_DOWNLOAD_SQS_QUEUE_NAME or settings.BULK_DOWNLOAD_SQS_QUEUE_NAME
                message_body = DownloadJobMessage(
                    download_job_id=download_job.download_job_id,
                    job_name=job_name,
                    download_logic=DownloadLogic.SPARK,
                ).model_dump_json()

            else:
                queue_name = settings.BULK_DOWNLOAD_SQS_QUEUE_NAME
                message_body = DownloadJobMessage(
                    download_job_id=download_job.download_job_id,
                    download_logic=DownloadLogic.POSTGRES,
                ).model_dump_json()

            # Send a SQS message that will be processed by another server which will eventually run
            # download_generation.generate_download(download_source) for Postgres downloads
            # or generate_spark_download management command for Spark downloads (see download_sqs_worker.py)
            write_to_log(
                message=f"Passing download_job {download_job.download_job_id} to SQS {queue_name}",
                download_job=download_job,
            )
            queue = get_sqs_queue(queue_name=queue_name)
            queue.send_message(MessageBody=message_body)

    def build_download_response(self, download_job: DownloadJob) -> Response:
        """
        Generate download response which encompasses various elements to provide accurate status for state of a
        download job
        """
        # Compile url to file
        file_path = get_file_path(download_job.file_name)

        # Generate the status endpoint for the file
        status_url = self._get_status_url(download_job.file_name)

        response = {
            "status_url": status_url,
            "file_name": download_job.file_name,
            "file_url": file_path,
            "download_request": json.loads(download_job.json_request),
        }

        return Response(response)

    def _get_status_url(self, file_name: str) -> str:
        protocol = "https"
        host = settings.SERVER_BASE_URL
        if settings.IS_LOCAL:
            protocol = "http"
            host = "localhost:8000"
        elif settings.USE_LEGACY_SERVER_URL:
            host = f"api.{settings.SERVER_BASE_URL}"
            if settings.DOWNLOAD_ENV != "production":
                host = f"{settings.DOWNLOAD_ENV}-{host}"

        return f"{protocol}://{host}/api/v2/download/status?file_name={file_name}"

    @staticmethod
    def _get_cached_download(
        ordered_json_request: str, download_types: Optional[List[str]] = None
    ) -> Optional[DownloadJob]:
        # External data types that directly affect download results
        external_data_type_name_list = []
        if download_types and "elasticsearch_transactions" in download_types:
            external_data_type_name_list.append("es_transactions")
        if download_types and "elasticsearch_awards" in download_types:
            external_data_type_name_list.append("es_awards")
        if external_data_type_name_list == []:
            external_data_type_name_list = [
                "fpds",
                "fabs",
                "es_transactions",
                "es_awards",
            ]

        external_data_type_id_list = [
            id for name, id in EXTERNAL_DATA_TYPE_DICT.items() if name in external_data_type_name_list
        ]

        # Clear the download "cache" based on most recent date in the list of relevant ExternalDataLoadDate objects
        updated_date_timestamp = ExternalDataLoadDate.objects.filter(
            external_data_type_id__in=external_data_type_id_list
        ).aggregate(Max("last_load_date"))["last_load_date__max"]

        # Conditional put in place for local development where the external dates may not be defined
        cached_download = None
        if updated_date_timestamp:
            recent_submission_window_date = DABSSubmissionWindowSchedule.objects.filter(
                submission_reveal_date__lt=datetime.max.replace(tzinfo=timezone.utc)
            ).aggregate(Max("submission_reveal_date"))["submission_reveal_date__max"]
            cached_download = (
                DownloadJob.objects.filter(
                    json_request=ordered_json_request,
                    update_date__gte=max(updated_date_timestamp, recent_submission_window_date),
                )
                .order_by("-update_date")
                .exclude(job_status_id=JOB_STATUS_DICT["failed"])
                .first()
            )
        return cached_download


def get_file_path(file_name: str) -> str:
    if settings.IS_LOCAL:
        file_path = settings.CSV_LOCAL_PATH + file_name
    else:
        s3_handler = S3Handler(
            bucket_name=CONFIG.BULK_DOWNLOAD_S3_BUCKET_NAME,
            redirect_dir=settings.BULK_DOWNLOAD_S3_REDIRECT_DIR,
        )
        file_path = s3_handler.get_simple_url(file_name=file_name)

    return file_path
