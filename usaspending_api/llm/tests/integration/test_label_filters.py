"""DEV-16859: defCode, setAside, extentCompeted and pricingType are chosen by label and persisted as codes.

The llm's input is validated with LLM_INPUT_CONTEXT (labels only); without it, raw codes are still accepted so
persisted filters keep loading.
"""

import pytest
from model_bakery import baker
from pydantic import ValidationError

from usaspending_api.llm.models.py_models import (
    LLM_INPUT_CONTEXT,
    ExecuteFilterInput,
    Filters,
    build_defc_description,
    clear_defc_rows_cache,
)
from usaspending_api.llm.tools.exceptions import FilterValidationError
from usaspending_api.llm.tools.execute_filter import execute_filter
from usaspending_api.references.models import FilterHash


def llm_filters(**kwargs) -> Filters:
    """Validate the way execute_filter does for the llm's input."""
    return Filters.model_validate(kwargs, context=LLM_INPUT_CONTEXT)


STATIC_LABEL_CASES = {
    "setAside": [
        ("Buy Indian", "BI"),
        ("HUBZone Set-Aside", "HZC"),
        ("8(a) Sole Source", "8AN"),
        ("Service-Disabled Veteran-Owned Small Business Set-Aside", "SDVOSBC"),
        ("Economically Disadvantaged Women Owned Small Business Sole Source", "EDWOSBSS"),
    ],
    "extentCompeted": [
        ("Full and Open Competition", "A"),
        ("Full and Open Competition after exclusion of sources", "D"),
        ("Competed under SAP", "F"),
        ("Competitive Delivery Order", "CDO"),
        ("Non-Competitive Delivery Order", "NDO"),
    ],
    "pricingType": [
        ("Fixed Price Redetermination", "A"),
        ("Firm Fixed Price", "J"),
        ("Time and Materials", "Y"),
        ("Order Dependent", "1"),
        ("Other", "3"),
    ],
}
CASES = [(field, label, code) for field, cases in STATIC_LABEL_CASES.items() for label, code in cases]
BAD_VALUES = {
    "setAside": ("NOT A SET ASIDE", "Buy Indian Business"),
    "extentCompeted": ("Competed Somehow", "Full Competition"),
    "pricingType": ("Pricey", "Fixed Price"),
}


class TestStaticLabelFilters:
    @pytest.mark.parametrize("field, label, code", CASES)
    def test_label_converts_to_code(self, field, label, code):
        assert getattr(llm_filters(**{field: [label]}), field) == [code]

    @pytest.mark.parametrize("field, label, code", CASES)
    def test_label_ignores_case_and_extra_spaces(self, field, label, code):
        messy = "  " + "   ".join(label.upper().split(" ")) + " "

        assert getattr(llm_filters(**{field: [messy]}), field) == [code]

    @pytest.mark.parametrize("field", STATIC_LABEL_CASES)
    def test_multiple_labels_keep_order_and_drop_duplicates(self, field):
        (first, first_code), (second, second_code) = STATIC_LABEL_CASES[field][:2]

        filters = llm_filters(**{field: [second, first, second.lower()]})

        assert getattr(filters, field) == [second_code, first_code]

    @pytest.mark.parametrize("field, label, code", CASES)
    def test_llm_input_rejects_codes_and_lists_valid_labels(self, field, label, code):
        with pytest.raises(ValidationError) as exc_info:
            llm_filters(**{field: [code]})

        message = str(exc_info.value)
        assert f"Invalid {field} value(s): ['{code}']" in message
        assert f"'{label}'" in message

    @pytest.mark.parametrize("field", STATIC_LABEL_CASES)
    def test_llm_input_rejects_unknown_labels_and_lists_valid_labels(self, field):
        unknown = BAD_VALUES[field][0]

        with pytest.raises(ValidationError) as exc_info:
            llm_filters(**{field: [unknown]})

        message = str(exc_info.value)
        assert f"Invalid {field} value(s): ['{unknown}']" in message
        assert f"'{STATIC_LABEL_CASES[field][0][0]}'" in message

    @pytest.mark.parametrize("field", STATIC_LABEL_CASES)
    def test_one_unknown_value_rejects_the_whole_list(self, field):
        with pytest.raises(ValidationError):
            llm_filters(**{field: [STATIC_LABEL_CASES[field][0][0], BAD_VALUES[field][1]]})

    @pytest.mark.parametrize("field, label, code", CASES)
    def test_persisted_codes_are_still_read(self, field, label, code):
        assert getattr(Filters(**{field: [code]}), field) == [code]

    @pytest.mark.parametrize("field", STATIC_LABEL_CASES)
    def test_persisted_unknown_codes_are_still_rejected(self, field):
        with pytest.raises(ValidationError):
            Filters(**{field: ["NOT_A_CODE"]})

    @pytest.mark.parametrize("field, label, code", CASES)
    def test_tool_schema_lists_labels_and_keeps_codes_as_context(self, field, label, code):
        properties = ExecuteFilterInput.model_json_schema()["properties"][field]

        assert label in properties["items"]["enum"]
        assert f"'{label}' [{code}]" in properties["description"]

    def test_set_aside_recipient_type_hint(self):
        with pytest.raises(ValidationError) as exc_info:
            llm_filters(setAside=["native_american_owned_business"])

        assert "are recipientType values, not set-asides" in str(exc_info.value)

    def test_llm_input_can_leave_filters_empty(self):
        filters = llm_filters()

        assert (filters.setAside, filters.extentCompeted, filters.pricingType) == ([], [], [])


@pytest.mark.django_db
class TestDefcLabels:
    COVID_CODES = ["L", "M", "N", "O", "P", "U", "V"]
    INFRASTRUCTURE_CODES = ["Z", "1"]

    @pytest.fixture(autouse=True)
    def seed_defc_codes(self):
        clear_defc_rows_cache()
        for code in self.COVID_CODES:
            baker.make(
                "references.DisasterEmergencyFundCode",
                code=code,
                public_law=f"PUBLIC LAW FOR CODE {code}",
                title=f"TITLE FOR CODE {code}",
                group_name="covid_19",
            )
        # Both infrastructure codes share one title, as in the real data; the public law tells them apart.
        for code, public_law in [("Z", "Emergency P.L. 117-58"), ("1", "Non-emergency P.L. 117-58")]:
            baker.make(
                "references.DisasterEmergencyFundCode",
                code=code,
                public_law=public_law,
                title="Infrastructure Investment and Jobs Act",
                group_name="infrastructure",
            )
        baker.make(
            "references.DisasterEmergencyFundCode",
            code="A",
            public_law="PUBLIC LAW FOR CODE A",
            title="TITLE FOR CODE A",
            group_name=None,
        )
        yield
        clear_defc_rows_cache()

    def test_label_converts_to_code(self):
        assert llm_filters(defCode=["TITLE FOR CODE N (PUBLIC LAW FOR CODE N)"]).defCode == ["N"]

    def test_labels_with_the_same_title_stay_distinct(self):
        title = "Infrastructure Investment and Jobs Act"

        assert llm_filters(defCode=[f"{title} (Non-emergency P.L. 117-58)"]).defCode == ["1"]
        assert llm_filters(defCode=[f"{title} (Emergency P.L. 117-58)"]).defCode == ["Z"]

    def test_group_labels_select_every_code_in_the_group(self):
        assert llm_filters(defCode=["COVID-19"]).defCode == self.COVID_CODES
        assert llm_filters(defCode=["Infrastructure"]).defCode == ["1", "Z"]

    def test_group_and_individual_labels_combine_without_duplicates(self):
        filters = llm_filters(defCode=["TITLE FOR CODE V (PUBLIC LAW FOR CODE V)", "covid-19", "INFRASTRUCTURE"])

        assert filters.defCode == ["V", "L", "M", "N", "O", "P", "U", "1", "Z"]

    def test_label_ignores_case_and_extra_spaces(self):
        assert llm_filters(defCode=["  title for   code l (public law for  code L) "]).defCode == ["L"]
        assert llm_filters(defCode=["  covid-19  "]).defCode == self.COVID_CODES

    @pytest.mark.parametrize("code", ["L", "l", "Z", "1"])
    def test_llm_input_rejects_codes_and_lists_valid_labels(self, code):
        with pytest.raises(ValidationError) as exc_info:
            llm_filters(defCode=[code])

        message = str(exc_info.value)
        assert f"Invalid defCode value(s): ['{code}']" in message
        assert "'COVID-19'" in message
        assert "'TITLE FOR CODE L (PUBLIC LAW FOR CODE L)'" in message

    def test_llm_input_rejects_unknown_labels(self):
        with pytest.raises(ValidationError, match="Invalid defCode value"):
            llm_filters(defCode=["Ukraine Aid"])

    def test_unsupported_group_is_not_a_valid_label(self):
        """Code A is not in a supported group, so neither it nor its title is valid."""
        with pytest.raises(ValidationError, match="Invalid defCode value"):
            llm_filters(defCode=["TITLE FOR CODE A (PUBLIC LAW FOR CODE A)"])

    def test_persisted_codes_are_still_read(self):
        assert Filters(defCode=["l", "Z", "1"]).defCode == ["L", "Z", "1"]

    def test_persisted_codes_do_not_need_the_database(self):
        clear_defc_rows_cache()

        assert Filters(defCode=["L"]).defCode == ["L"]

    def test_legacy_def_codes_require_is_still_read_as_codes(self):
        assert Filters(defCodes={"require": ["L"]}).defCode == ["L"]

    def test_labels_also_work_without_the_llm_context(self):
        assert Filters(defCode=["Infrastructure"]).defCode == ["1", "Z"]

    def test_tool_schema_description_lists_labels_with_codes_as_context(self):
        description = build_defc_description()

        assert "'COVID-19' [L, M, N, O, P, U, V]" in description
        assert "'TITLE FOR CODE L (PUBLIC LAW FOR CODE L)' [L]" in description
        assert "'Infrastructure Investment and Jobs Act (Non-emergency P.L. 117-58)' [1]" in description


@pytest.mark.django_db(transaction=True)
class TestExecuteFilterPersistsCodes:
    @pytest.fixture(autouse=True)
    def seed_defc_codes(self):
        clear_defc_rows_cache()
        baker.make(
            "references.DisasterEmergencyFundCode",
            code="L",
            public_law="PUBLIC LAW FOR CODE L",
            title="TITLE FOR CODE L",
            group_name="covid_19",
        )
        yield
        clear_defc_rows_cache()

    async def test_labels_are_persisted_as_codes(self):
        result = await execute_filter(
            defCode=["COVID-19"],
            setAside=["Buy Indian"],
            extentCompeted=["Full and Open Competition"],
            pricingType=["Firm Fixed Price"],
        )

        saved = (await FilterHash.objects.aget(hash=result.results["hash"])).filter["filters"]
        assert saved["defCode"] == ["L"]
        assert saved["setAside"] == ["BI"]
        assert saved["extentCompeted"] == ["A"]
        assert saved["pricingType"] == ["J"]

    @pytest.mark.parametrize(
        "kwargs, label",
        [
            ({"defCode": ["L"]}, "COVID-19"),
            ({"setAside": ["BI"]}, "Buy Indian"),
            ({"extentCompeted": ["A"]}, "Full and Open Competition"),
            ({"pricingType": ["J"]}, "Firm Fixed Price"),
        ],
    )
    async def test_codes_from_the_llm_are_rejected_with_the_valid_labels(self, kwargs, label):
        with pytest.raises(FilterValidationError) as exc_info:
            await execute_filter(**kwargs)

        assert label in exc_info.value.model_detail


def test_persisted_none_is_not_read_as_a_set_aside_code():
    with pytest.raises(ValidationError):
        Filters(setAside=[None])
