from types import SimpleNamespace
from unittest.mock import ANY, MagicMock, patch

import pytest

from usaspending_api.download.helpers import elasticsearch_download_functions as es_download
from usaspending_api.download.helpers.elasticsearch_download_functions import (
    AwardsElasticsearchDownload,
    OpenSearchDownloadIdMismatchError,
)


def _hit(award_id):
    return SimpleNamespace(award_id=award_id, meta=SimpleNamespace(sort=[award_id]))


def _fake_search(pages):
    """Build a stand-in for a Search object that returns each page of hits in turn."""
    search = MagicMock()
    search.extra.return_value = search
    search.handle_execute.side_effect = [SimpleNamespace(hits=page) for page in pages]
    return search


def test_get_download_ids_pulls_all_ids():
    search = _fake_search([[_hit(1), _hit(2)], [_hit(3)]])

    assert AwardsElasticsearchDownload._get_download_ids(search, 3) == [1, 2, 3]


def test_get_download_ids_stops_on_empty_page():
    # Fewer ids exist than were expected; this used to raise an IndexError on the empty page.
    search = _fake_search([[_hit(1), _hit(2)], []])

    assert AwardsElasticsearchDownload._get_download_ids(search, 5) == [1, 2]


def test_get_download_ids_stops_on_timeout():
    search = _fake_search([[_hit(1)], [_hit(2)]])

    # Patch the module's reference to `time` so other users of time.time() (e.g. logging) are unaffected.
    with patch.object(es_download, "time", MagicMock(time=MagicMock(side_effect=[0, 10_000]))):
        assert AwardsElasticsearchDownload._get_download_ids(search, 5) == [1]


@pytest.mark.parametrize("pulled_ids", [[1, 2], [1, 2, 3, 4]])
def test_populate_download_lookups_fails_on_id_count_mismatch(pulled_ids):
    download_job = SimpleNamespace(download_job_id=1, file_name="test.zip", json_request="{}", error_message=None)
    search_type = MagicMock()
    base_search = search_type.return_value.filter.return_value.source.return_value
    base_search.extra.return_value.handle_execute.return_value = SimpleNamespace(
        hits=SimpleNamespace(total=SimpleNamespace(value=3))
    )

    with (
        patch.object(AwardsElasticsearchDownload, "_search_type", search_type),
        patch.object(AwardsElasticsearchDownload, "_query_with_filters", MagicMock()),
        patch.object(AwardsElasticsearchDownload, "_get_download_ids", return_value=pulled_ids),
        patch.object(es_download.DownloadJobLookup.objects, "bulk_create") as bulk_create,
        patch.object(es_download, "write_to_log") as write_to_log,
        pytest.raises(OpenSearchDownloadIdMismatchError) as err,
    ):
        AwardsElasticsearchDownload._populate_download_lookups({}, download_job)

    expected_message = f"Expected 3 award_id values from OpenSearch based on filters but pulled {len(pulled_ids)}"
    assert str(err.value) == expected_message
    # The expected count must come from the same PIT as the search used to pull the ids.
    base_search.extra.assert_called_once_with(size=0, track_total_hits=True, pit=ANY)
    write_to_log.assert_called_once_with(message=expected_message, is_error=True, download_job=download_job)
    bulk_create.assert_not_called()
