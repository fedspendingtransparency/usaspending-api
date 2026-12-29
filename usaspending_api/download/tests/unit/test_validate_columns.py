import pytest

from usaspending_api.common.exceptions import InvalidParameterException
from usaspending_api.download.v2.base_download_viewset import BaseDownloadViewSet


@pytest.mark.parametrize(
    "json_request",
    [
        pytest.param({"download_types": ["elasticsearch_awards"]}, id="no-columns-key"),
        pytest.param({"download_types": ["elasticsearch_awards"], "columns": []}, id="empty-columns"),
        pytest.param({"download_types": ["elasticsearch_awards"], "columns": ["award_id_piid"]}, id="award-d1-column"),
        pytest.param({"download_types": ["elasticsearch_awards"], "columns": ["award_id_fain"]}, id="award-d2-column"),
        pytest.param(
            {
                "download_types": ["elasticsearch_awards", "elasticsearch_sub_awards"],
                "columns": ["award_id_piid", "subaward_number", "prime_award_base_transaction_description"],
            },
            id="awards-and-subawards",
        ),
        pytest.param(
            {"download_types": ["elasticsearch_transactions"], "columns": ["modification_number"]},
            id="transactions",
        ),
        pytest.param(
            {"download_types": ["prime_awards"], "columns": ["modification_number"]},
            id="bulk-download-prime-awards",
        ),
        pytest.param(
            {
                "download_types": ["idv_orders", "idv_transaction_history", "idv_federal_account_funding"],
                "account_level": "treasury_account",
                "columns": ["award_id_piid", "treasury_account_symbol"],
            },
            id="idv",
        ),
        pytest.param(
            {
                "download_types": ["account_balances"],
                "account_level": "treasury_account",
                "columns": ["treasury_account_symbol"],
            },
            id="account-treasury-level",
        ),
        pytest.param(
            {
                "download_types": [
                    "gtas_balances",
                    "object_class_program_activity",
                    "elasticsearch_awards",
                    "elasticsearch_sub_awards",
                ],
                "account_level": "treasury_account",
                "columns": ["treasury_account_symbol", "award_id_piid", "subaward_number"],
            },
            id="disaster-account-and-award-types",
        ),
        pytest.param(
            {"download_types": ["disaster_recipient"], "columns": ["recipient", "award_obligations"]},
            id="disaster-recipient",
        ),
    ],
)
def test_validate_columns_accepts_available_columns(json_request):
    BaseDownloadViewSet.validate_columns(json_request)


@pytest.mark.parametrize(
    "json_request,expected_invalid",
    [
        pytest.param(
            {
                "download_types": ["elasticsearch_awards", "elasticsearch_sub_awards"],
                "columns": ["award_id_piid", "award_description"],
            },
            ["award_description"],
            id="award-description-from-dlq",
        ),
        pytest.param(
            {"download_types": ["elasticsearch_awards"], "columns": ["zeta", "award_id_piid", "alpha"]},
            ["alpha", "zeta"],
            id="multiple-bad-columns-sorted",
        ),
        pytest.param(
            {"download_types": ["elasticsearch_awards"], "columns": ["treasury_account_symbol"]},
            ["treasury_account_symbol"],
            id="account-column-on-award-download",
        ),
        pytest.param(
            {
                "download_types": ["account_balances"],
                "account_level": "federal_account",
                "columns": ["treasury_account_symbol"],
            },
            ["treasury_account_symbol"],
            id="treasury-column-on-federal-account-level",
        ),
        pytest.param(
            {"download_types": ["idv_orders"], "columns": ["award_id_fain"]},
            ["award_id_fain"],
            id="idv-orders-only-has-d1",
        ),
        pytest.param(
            {"download_types": ["assistance_transactions"], "columns": ["award_id_piid"]},
            ["award_id_piid"],
            id="assistance-transactions-only-has-d2",
        ),
        pytest.param(
            {"download_types": ["disaster_recipient"], "columns": ["award_id_piid"]},
            ["award_id_piid"],
            id="disaster-recipient",
        ),
    ],
)
def test_validate_columns_rejects_unavailable_columns(json_request, expected_invalid):
    with pytest.raises(InvalidParameterException) as exc_info:
        BaseDownloadViewSet.validate_columns(json_request)

    assert str(exc_info.value.detail) == f"Unknown columns: {expected_invalid}"
