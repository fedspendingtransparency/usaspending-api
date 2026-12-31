from unittest.mock import MagicMock, patch

from usaspending_api.download.delta_downloads.abstract_downloads.base_download import AbstractDownload
from usaspending_api.download.delta_downloads.transaction_contract_monthly import ContractDeltaMonthlyDownload


class _SimpleDownload(AbstractDownload):
    def _build_file_names(self) -> list[str]:
        return ["file"]

    def _build_dataframes(self) -> list:
        return [MagicMock(), MagicMock()]


def test_release_dataframes_forces_dataframes_to_be_rebuilt():
    download = _SimpleDownload(MagicMock(), MagicMock(), MagicMock())
    first = download.dataframes
    assert download.dataframes is first

    download.release_dataframes()

    assert "dataframes" not in download.__dict__
    assert download.dataframes is not first


def test_release_dataframes_before_dataframes_are_built():
    download = _SimpleDownload(MagicMock(), MagicMock(), MagicMock())

    download.release_dataframes()

    assert "dataframes" not in download.__dict__


def _monthly_download() -> ContractDeltaMonthlyDownload:
    # Bypass __init__ which requires an active Spark session
    return ContractDeltaMonthlyDownload.__new__(ContractDeltaMonthlyDownload)


def test_monthly_column_names_remain_after_release():
    download = _monthly_download()
    dataframe = MagicMock()
    dataframe.columns = ["correction_delete_ind", "agency_id"]

    with patch.object(ContractDeltaMonthlyDownload, "_build_dataframes", return_value=[dataframe]) as mock_build:
        assert download.dataframes == [dataframe]
        download.release_dataframes()

        assert "dataframes" not in download.__dict__
        assert download.column_names == ["correction_delete_ind", "agency_id"]
        # The dataframes were not built again just to get the column names
        mock_build.assert_called_once()


def test_monthly_release_without_building_dataframes_does_not_build_them():
    download = _monthly_download()

    with patch.object(ContractDeltaMonthlyDownload, "_build_dataframes") as mock_build:
        download.release_dataframes()

    mock_build.assert_not_called()
