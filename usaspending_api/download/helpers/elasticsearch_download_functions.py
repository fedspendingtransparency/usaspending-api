import logging
import time
from abc import ABCMeta, abstractmethod
from datetime import datetime, timezone

from django.conf import settings
from django.db.models import Model, QuerySet

from usaspending_api.common.elasticsearch.search_wrappers import (
    AwardSearch,
    SubawardSearch,
    TransactionSearch,
)
from usaspending_api.common.query_with_filters import QueryWithFilters
from usaspending_api.download.helpers import write_to_download_log as write_to_log
from usaspending_api.download.models import DownloadJob
from usaspending_api.download.models.download_job_lookup import DownloadJobLookup
from usaspending_api.search.filters.elasticsearch.filter import QueryType
from usaspending_api.search.filters.time_period.decorators import (
    NewAwardsOnlyTimePeriod,
)
from usaspending_api.search.filters.time_period.query_types import (
    AwardSearchTimePeriod,
    SubawardSearchTimePeriod,
    TransactionSearchTimePeriod,
)
from usaspending_api.search.models import AwardSearch as DBAwardSearch
from usaspending_api.search.models import SubawardSearch as DBSubawardSearch
from usaspending_api.search.models import TransactionSearch as DBTransactionSearch

logger = logging.getLogger(__name__)


class OpenSearchDownloadIdMismatchError(Exception):
    """Raised when the number of ids pulled from OpenSearch for a download differs from the number expected."""


class _ElasticsearchDownload(metaclass=ABCMeta):
    _source_field = None
    _search_type = None
    _base_model: Model = None
    _query_with_filters = None

    @classmethod
    def _get_download_ids(
        cls, search: AwardSearch | TransactionSearch | SubawardSearch, id_count: int, keep_alive_minutes: int = 5
    ) -> list[int] | None:
        ids = []
        start_time = time.time()
        timeout = keep_alive_minutes * 60
        while len(ids) < id_count:
            r = search.handle_execute(retries=10)
            if r is None:
                raise Exception("Unable to reach cluster.")
            if len(r.hits) == 0:
                logger.warning(
                    f"No more hits returned after pulling {len(ids)} of {id_count} expected ids. "
                    "Exiting _get_download_ids()."
                )
                break
            ids.extend([getattr(hit, cls._source_field) for hit in r.hits])
            search = search.extra(search_after=r.hits[-1].meta.sort)
            if time.time() - start_time > timeout:
                logger.warning("Timeout reached. Exiting _get_download_ids().  List of ids may not be complete.")
                break
        return ids

    @classmethod
    def _pull_ids_and_expected_count(
        cls, filter_query: dict, size: int, keep_alive_minutes: int = 5
    ) -> tuple[list, int]:
        """
        Returns the ids pulled from OpenSearch for the filter query along with the number of ids that were expected.
        Both are retrieved using the same point in time (PIT) so that they see the same snapshot of the index.
        """
        pit = cls._search_type().client.transport.perform_request(
            "POST",
            f"/{cls._search_type._index_name}/_search/point_in_time",
            params={"keep_alive": f"{keep_alive_minutes}m"},
        )
        pit_id = pit.get("pit_id")
        index_name = cls._search_type._index_name
        try:
            cls._search_type._index_name = None  # When using a PIT, index name must be None
            pit_params = {"id": pit_id, "keep_alive": f"{keep_alive_minutes}m"}
            base_search = cls._search_type().filter(filter_query).source([cls._source_field])

            # The _count API does not support a PIT, so the expected number of ids is taken from the total hits of a
            # search that uses the same PIT as the search used to pull the ids. This ensures both see the same
            # snapshot of the index even if documents are added/removed while the download is running.
            count_response = base_search.extra(size=0, track_total_hits=True, pit=pit_params).handle_execute(retries=10)
            if count_response is None:
                raise Exception("Unable to reach cluster.")
            id_count = count_response.hits.total.value

            search = base_search.sort(cls._source_field).extra(size=size, pit=pit_params)
            ids = cls._get_download_ids(search, id_count, keep_alive_minutes=keep_alive_minutes)
        finally:
            cls._search_type._index_name = index_name  # Reset the index name
            cls._search_type().client.transport.perform_request(
                "DELETE", "/_search/point_in_time", body={"pit_id": [pit_id]}
            )
        return ids, id_count

    @classmethod
    def _populate_download_lookups(
        cls, filters: dict, download_job: DownloadJob, size: int = 10_000, **filter_options
    ) -> None:
        """
        Takes a dictionary of the different download filters and returns a flattened list of ids.
        """
        filter_query = cls._query_with_filters.generate_elasticsearch_query(filters, **filter_options)
        ids, id_count = cls._pull_ids_and_expected_count(filter_query, size)

        # The ids can come back incomplete (e.g. the timeout in _get_download_ids() was reached) or inconsistent with
        # the count (e.g. the index changed between the count and the search). Fail the download rather than
        # silently generating a file that is missing (or has extra) records.
        if len(ids) != id_count:
            message = (
                f"Expected {id_count} {cls._source_field} values from OpenSearch based on filters but pulled {len(ids)}"
            )
            write_to_log(message=message, is_error=True, download_job=download_job)
            raise OpenSearchDownloadIdMismatchError(message)

        lookup_id_type = cls._search_type.type_as_string()
        now = datetime.now(timezone.utc)
        download_lookup_obj_list = [
            DownloadJobLookup(
                created_at=now,
                download_job_id=download_job.download_job_id,
                lookup_id=es_id,
                lookup_id_type=lookup_id_type,
            )
            for es_id in ids
        ]
        write_to_log(
            message=f"Found {len(download_lookup_obj_list)} {cls._source_field} based on filters",
            download_job=download_job,
        )

        created_obj_list = DownloadJobLookup.objects.bulk_create(download_lookup_obj_list, batch_size=10000)
        number_of_created_objects = len(created_obj_list)
        write_to_log(
            message=f"Inserted {number_of_created_objects} rows into download_job_lookup",
            download_job=download_job,
        )

        # Wait for download lookup to be populated on the replica in the case of replication lag
        if number_of_created_objects != 0:
            # Waiting 10 minutes maximum for replication;
            # Should be enough time except for extreme cases of replication lag
            wait_start_time = time.time()
            time_to_wait_in_seconds = 60 * 10
            is_lookup_replicated = (
                DownloadJobLookup.objects.using(settings.DOWNLOAD_DB_ALIAS)
                .filter(download_job_id=download_job.download_job_id)
                .exists()
            )
            while not is_lookup_replicated and time.time() - wait_start_time < time_to_wait_in_seconds:
                time.sleep(30)  # Wait 30 seconds before checking again; should catch majority of cases
                is_lookup_replicated = (
                    DownloadJobLookup.objects.using(settings.DOWNLOAD_DB_ALIAS)
                    .filter(download_job_id=download_job.download_job_id)
                    .exists()
                )
                write_to_log(message="Waiting on replication for Download Lookup", download_job=download_job)

            if is_lookup_replicated:
                write_to_log(
                    message="Download Lookup records have been replicated (if applicable)", download_job=download_job
                )
            else:
                message = f"Download Lookup failed to replicate in under {time_to_wait_in_seconds} seconds"
                write_to_log(message=message, is_error=True, download_job=download_job)
                raise TimeoutError(message)

    @classmethod
    def download_lookup_queryset(cls, base_queryset: QuerySet, download_job: DownloadJob) -> QuerySet:
        """
        Adds onto a queryset the necessary filter in order to find IDs that are relevant to the specific
        Download type and job.
        """
        download_job_id = download_job.download_job_id
        download_lookup_table_name = DownloadJobLookup._meta.db_table
        search_table_name = cls._base_model._meta.db_table
        queryset = base_queryset.extra(
            tables=[download_lookup_table_name],
            where=[
                f'"{download_lookup_table_name}"."download_job_id" = {download_job_id} '
                f'AND "{download_lookup_table_name}"."lookup_id" = "{search_table_name}"."{cls._source_field}" '
                f'AND "{download_lookup_table_name}"."lookup_id_type" = \'{search_table_name}\''
            ],
        )
        return queryset

    @classmethod
    @abstractmethod
    def query(cls, filters: dict, download_job: DownloadJob, size: int) -> QuerySet:
        pass


class AwardsElasticsearchDownload(_ElasticsearchDownload):
    _source_field = "award_id"
    _query_with_filters = QueryWithFilters(QueryType.AWARDS)
    _search_type = AwardSearch
    _base_model = DBAwardSearch

    @classmethod
    def query(cls, filters: dict, download_job: DownloadJob, size: int = 10_000) -> QuerySet:
        filter_options = {}
        time_period_obj = AwardSearchTimePeriod(
            default_end_date=settings.API_MAX_DATE, default_start_date=settings.API_SEARCH_MIN_DATE
        )
        new_awards_only_decorator = NewAwardsOnlyTimePeriod(
            time_period_obj=time_period_obj, query_type=QueryType.AWARDS
        )
        filter_options["time_period_obj"] = new_awards_only_decorator
        base_queryset = DBAwardSearch.objects.all()
        cls._populate_download_lookups(filters, download_job, size, **filter_options)

        return cls.download_lookup_queryset(base_queryset, download_job)


class TransactionsElasticsearchDownload(_ElasticsearchDownload):
    _source_field = "transaction_id"
    _query_with_filters = QueryWithFilters(QueryType.TRANSACTIONS)
    _search_type = TransactionSearch
    _base_model = DBTransactionSearch

    @classmethod
    def query(cls, filters: dict, download_job: DownloadJob, size: int = 10_000) -> QuerySet:
        filter_options = {}
        time_period_obj = TransactionSearchTimePeriod(
            default_end_date=settings.API_MAX_DATE, default_start_date=settings.API_SEARCH_MIN_DATE
        )
        new_awards_only_decorator = NewAwardsOnlyTimePeriod(
            time_period_obj=time_period_obj, query_type=QueryType.TRANSACTIONS
        )
        filter_options["time_period_obj"] = new_awards_only_decorator
        base_queryset = DBTransactionSearch.objects.all()
        cls._populate_download_lookups(filters, download_job, size, **filter_options)

        return cls.download_lookup_queryset(base_queryset, download_job)


class SubawardsElasticsearchDownload(_ElasticsearchDownload):
    _source_field = "broker_subaward_id"
    _query_with_filters = QueryWithFilters(QueryType.SUBAWARDS)
    _search_type = SubawardSearch
    _base_model = DBSubawardSearch

    @classmethod
    def query(cls, filters: dict, download_job: DownloadJob, size: int = 10_000) -> QuerySet:
        filter_options = {}
        time_period_obj = SubawardSearchTimePeriod(
            default_end_date=settings.API_MAX_DATE, default_start_date=settings.API_MIN_DATE
        )
        filter_options["time_period_obj"] = time_period_obj
        base_queryset = DBSubawardSearch.objects.all()
        cls._populate_download_lookups(filters, download_job, size, **filter_options)

        return cls.download_lookup_queryset(base_queryset, download_job)
