import html
import re
from abc import ABC, abstractmethod
from datetime import date
from enum import StrEnum, auto
from functools import cached_property
from typing import Annotated, Any, Callable, Iterator, Literal, Union, get_args

from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    FieldSerializationInfo,
    RootModel,
    Tag,
    ValidationInfo,
    computed_field,
    create_model,
    field_serializer,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticCustomError

from usaspending_api.awards.v2.lookups.lookups import (
    all_awards_types_to_category,
    new_to_old_award_type_mapping,
    old_to_new_award_type_mapping,
)
from usaspending_api.common.validator.filter_expression import MAX_DEPTH, MAX_LEAVES, MIN_CHILDREN
from usaspending_api.data.gsdm_maps import gsdm_maps
from usaspending_api.llm.tools.helpers.code_counts import build_naics_counts, build_psc_counts, build_tas_counts
from usaspending_api.llm.tools.helpers.code_paths import build_psc_path, resolve_tas_path
from usaspending_api.references.helpers import aget_defc_code_details, get_defc_code_details
from usaspending_api.references.models.cfda import Cfda
from usaspending_api.references.v2.views.filter_tree.psc_filter_tree import PSC_GROUPS


class InferenceConfig(BaseModel):
    """Model for AI inference configuration parameters.

    All fields accept None to allow the AI model to use its own defaults.
    When None, the parameter will be omitted from the inference request.
    """

    model_config = ConfigDict(extra="forbid")

    temperature: float | None = Field(
        default=0.0, ge=0.0, le=1.0, description="Temperature (0.0-1.0). Set to null to use model default."
    )
    topP: float | None = Field(
        default=1.0, ge=0.0, le=1.0, description="Top P sampling (0.0-1.0). Set to null to use model default."
    )
    maxTokens: int | None = Field(
        default=5000, gt=0, description="Maximum tokens to generate. Set to null to use model default."
    )
    stopSequences: list[str] | None = Field(
        default_factory=list,
        description="Stop sequences ([] for none, null for model default).",
    )


class AIToolDescription(BaseModel):
    name: str
    description: str
    input_schema: dict[str, Any]


class AITool(BaseModel):
    description: AIToolDescription
    function: Callable
    logging: Callable = lambda tool_use: print(f"Tool: {tool_use.name} with {tool_use.input}")


class AIToolResult(BaseModel):
    results: dict = Field(default_factory=dict, description="Tool output to be incorporated into resulting filter")
    instructions: str | None = Field(default=None, description="Instructions for llm in certain tool return cases")


class LocationFilter(BaseModel):
    country: str = "USA"
    state: str | None = Field(default=None, description="Two-letter state code (e.g., 'MO', 'TX', 'CA')")
    county: str | None = Field(default=None, description="Three-digit county code (e.g., '095')")
    city: str | None = Field(default=None, description="City name in uppercase (e.g., 'KANSAS CITY')")
    district_original: str | None = Field(
        default=None, description="The congressional district at the time of the contract date (e.g., '05')"
    )
    district_current: str | None = Field(default=None, description="The current congressional district (e.g., '04')")
    zip: str | None = Field(default=None, description="Five-digit zip code (e.g., '64198')")


class LocationDisplay(BaseModel):
    """Model for location display information"""

    entity: Literal[
        "Country",
        "State",
        "County",
        "City",
        "Current congressional district",
        "Original congressional district",
        "ZIP Code",
    ] = Field(description="The type of geographic entity")
    standalone: str = Field(description="Short location name for filter chips (e.g., 'Texas', 'Chicago', '64198')")
    title: str = Field(
        description="Display name for the location filter UI. Cities include state (e.g., 'KANSAS CITY, MISSOURI')"
    )


class SelectedLocation(BaseModel):
    """Model for a selected location"""

    identifier: str = Field(
        description=(
            "Unique identifier using underscore-separated format: "
            "COUNTRY_STATE_DETAIL (e.g., 'USA_TX', 'USA_IL_CHICAGO', 'USA_64198')"
        )
    )
    filter: LocationFilter
    display: LocationDisplay


class TimePeriod(BaseModel):
    """Time period with start and end dates"""

    start_date: Annotated[
        str,
        Field(
            description="Start date in YYYY-MM-DD format (e.g., '2023-01-15')",
            json_schema_extra={"pattern": "^\\d{4}-\\d{2}-\\d{2}$", "examples": ["2023-01-15", "2024-06-30"]},
        ),
    ]
    end_date: Annotated[
        str,
        Field(
            description="End date in YYYY-MM-DD format (e.g., '2024-12-31')",
            json_schema_extra={"pattern": "^\\d{4}-\\d{2}-\\d{2}$", "examples": ["2023-12-31", "2024-12-31"]},
        ),
    ]

    @field_validator("start_date", "end_date")
    @classmethod
    def validate_date_format(cls, value: str) -> str:
        """Dates must be parseable in YYYY-MM-DD format."""
        try:
            date.fromisoformat(value)
        except ValueError as exc:
            raise ValueError(f"'{value}' is not a valid date; dates must be in YYYY-MM-DD format.") from exc
        return value


class ToptierAgency(BaseModel):
    """Model for toptier agency information"""

    id: int
    toptier_code: str
    abbreviation: str = ""
    name: str

    @field_validator("abbreviation", mode="before")
    @classmethod
    def default_missing_abbreviation(cls, value: str | None) -> str:
        """Some toptier agencies have no abbreviation in the DB; the frontend reads this field
        unconditionally, so fall back to "" rather than rejecting the agency."""
        return value or ""


class SubtierAgency(BaseModel):
    """Model for subtier agency information"""

    abbreviation: str = ""
    name: str

    @field_validator("abbreviation", mode="before")
    @classmethod
    def default_missing_abbreviation(cls, value: str | None) -> str:
        """Some subtier agencies have no abbreviation in the DB (lookup_agencies returns None
        for them). The frontend reads this field unconditionally, so it must always be a
        string -- fall back to "" rather than rejecting the input."""
        return value or ""


class SelectedAgency(BaseModel):
    """Model for a selected agency"""

    id: int
    toptier_flag: bool
    toptier_agency: ToptierAgency
    subtier_agency: SubtierAgency | None = None
    agencyType: Literal["toptier", "subtier"] = "toptier"

    @model_validator(mode="after")
    def default_subtier_agency(self) -> "SelectedAgency":
        """Ensure subtier_agency is always populated

        If a subtier agency is not provided use the toptier agency's own name/abbreviation into
        subtier_agency rather than leaving it None -- which, combined with `exclude_none=True`
        on serialization, drops the key entirely and causes as error. A subtier selection, on
        the other hand, must supply its own subtier_agency; it can't be defaulted.
        """
        if self.subtier_agency is None:
            if self.agencyType == "subtier":
                raise ValueError("subtier_agency is required when agencyType='subtier'.")
            self.subtier_agency = SubtierAgency(
                abbreviation=self.toptier_agency.abbreviation, name=self.toptier_agency.name
            )
        return self


class SelectedCFDA(BaseModel):
    """Model for a selected CFDA (Assistance Listing) program, keyed by its program number."""

    identifier: str
    program_number: str
    program_title: str
    popular_name: str | None = None

    @model_validator(mode="after")
    def identifier_matches_program_number(self) -> "SelectedCFDA":
        if self.identifier != self.program_number:
            raise PydanticCustomError(
                "identifier_mismatch", "'identifier' must equal 'program_number' for a selected CFDA."
            )
        return self


def _validate_cfda_keys_match_identifier(value: dict[str, SelectedCFDA]) -> dict[str, SelectedCFDA]:
    """Shared check for Filters/ExecuteFilterInput: selectedCFDA must be keyed by its own identifier."""
    mismatched = [key for key, cfda in value.items() if key != cfda.identifier]
    if mismatched:
        raise PydanticCustomError(
            "cfda_key_mismatch",
            "Each selectedCFDA key must equal its entry's 'identifier' (the CFDA program number).",
            {"mismatched_keys": mismatched},
        )
    return value


class CodeDisplay(BaseModel):
    """Summary of one root node (e.g. a NAICS sector, PSC Tier1 group, or TAS agency) selected by a CodeLists.

    These are only ever calculated from the codes in 'require' and 'exclude' (see tools/helpers/code_counts.py);
    they are never provided by the llm.
    """

    model_config = ConfigDict(frozen=True)

    count: Annotated[
        int,
        Field(
            gt=0,
            description=(
                "The number of leaf nodes under the root node that remain after applying 'require' and 'exclude'"
            ),
            json_schema_extra={"examples": [279]},
        ),
    ]
    label: Annotated[
        str,
        Field(
            description="The name or description of the root node", json_schema_extra={"examples": ["Manufacturing"]}
        ),
    ]
    value: Annotated[
        str,
        Field(description="The code of the root node", json_schema_extra={"examples": ["33"]}),
    ]


class CodeLists(BaseModel, ABC):
    """Base model for code lists, e.g. NAICS, PSC, and TAS codes.

    The shape of 'require'/'exclude' differs by code type (flat codes for NAICS, hierarchical paths for PSC/TAS), so
    each subclass declares its own typed fields along with the validation for them. The base class owns 'counts'.

    'counts' is a computed field rather than an input: it is derived from 'require' and 'exclude' so it can't
    disagree with them. Computed fields are left out of the validation JSON schema, which means the llm is never asked
    to provide it, and any value included in the input is ignored. It is included when the model is dumped.

    Calculating 'counts' queries the database with the synchronous ORM. When dumping from async code, run the dump
    through sync_to_async.
    """

    require: list
    exclude: list

    @abstractmethod
    def _build_counts(self) -> list[dict[str, Any]]:
        """Return the count details ('value', 'label', and 'count') for each root node left after 'exclude'."""

    @computed_field(
        description="Details about the root nodes represented by the codes in 'require'.",
        json_schema_extra={"examples": [[{"count": 279, "label": "Manufacturing", "value": "33"}]]},
    )
    @cached_property
    def counts(self) -> list[CodeDisplay]:
        return [CodeDisplay(**count) for count in self._build_counts()]


class NaicsCodeLists(CodeLists):
    require: Annotated[
        list[str],
        Field(
            default_factory=list,
            description="List of NAICS codes that must be present.",
            json_schema_extra={"examples": [["336411", "336412"]]},
        ),
    ]
    exclude: Annotated[
        list[str],
        Field(
            default_factory=list,
            description="List of NAICS codes to exclude.",
            json_schema_extra={"examples": [["336413"]]},
        ),
    ]

    def _build_counts(self) -> list[dict[str, Any]]:
        return build_naics_counts(self.require, self.exclude)


class PscCodeLists(CodeLists):
    require: Annotated[
        list[list[str]],
        Field(
            default_factory=list,
            description=(
                "List of PSC paths. Each path is [Tier1 group label, ...PSC code segments]. The first "
                "element must be one of the PSC Tier1 group labels ('Research and Development', "
                "'Service', 'Product'); any remaining elements are alphanumeric PSC codes."
            ),
            json_schema_extra={"examples": [[["Research and Development", "AC"], ["Service", "D"]]]},
        ),
    ]
    exclude: Annotated[
        list[list[str]],
        Field(
            default_factory=list,
            description="List of PSC paths to exclude, same shape as 'require'.",
            json_schema_extra={"examples": [[["Service", "D", "D3"]]]},
        ),
    ]

    @field_validator("require", "exclude", mode="before")
    @classmethod
    def rebuild_psc_paths(cls, paths: Any) -> Any:
        """A path is fully determined by its last code, so rebuild it rather than trusting the llm to assemble every
        tier correctly (e.g. ["Research and Development", "AA11"] becomes [..., "AA", "AA1", "AA11"]). Anything that
        doesn't look like a path ending in a code is left alone for the validation below to reject."""
        if not isinstance(paths, list):
            return paths

        code_pattern = re.compile(r"[A-Z0-9]{1,4}")
        return [
            (
                build_psc_path(path[-1])
                if isinstance(path, list)
                and len(path) > 1
                and all(isinstance(segment, str) for segment in path)
                and code_pattern.fullmatch(path[-1])
                else path
            )
            for path in paths
        ]

    @field_validator("require", "exclude", mode="after")
    @classmethod
    def validate_psc_paths(cls, paths: list[list[str]]) -> list[list[str]]:
        code_pattern = re.compile(r"[A-Z0-9]{1,4}")
        for path in paths:
            if not path or path[0] not in PSC_GROUPS:
                raise PydanticCustomError(
                    "invalid_psc_root",
                    f"The first element of each PSC path must be one of: {[str(key) for key in PSC_GROUPS]}.",
                    {"path": path},
                )
            invalid_codes = [code for code in path[1:] if not code_pattern.fullmatch(code)]
            if invalid_codes:
                raise PydanticCustomError(
                    "invalid_psc_code",
                    "PSC codes must be one to four character uppercased alphanumeric strings.",
                    {"codes": invalid_codes},
                )
        return paths

    def _build_counts(self) -> list[dict[str, Any]]:
        return build_psc_counts(self.require, self.exclude)


class TasCodeLists(CodeLists):
    require: Annotated[
        list[list[str]],
        Field(
            default_factory=list,
            description=(
                "List of hierarchical TAS paths, each 1-3 elements: [agency_code] or "
                "[agency_code, agency_code-main_account, full_tas_rendering_label]."
            ),
            json_schema_extra={"examples": [[["310"], ["535", "535-2724", "535-2020/2021-2724-000"]]]},
        ),
    ]
    exclude: Annotated[
        list[list[str]],
        Field(
            default_factory=list,
            description="List of hierarchical TAS paths to exclude, same shape as 'require'.",
            json_schema_extra={"examples": [[["535", "535-2724"]]]},
        ),
    ]

    @field_validator("require", "exclude", mode="before")
    @classmethod
    def rebuild_tas_paths(cls, paths: Any) -> Any:
        """Rebuild full paths from their TAS rendering label, which determines the federal account and agency above
        it, rather than trusting the llm to assemble them (e.g. ["310", "310-2012", "310-2012/2012-3200-000"] becomes
        ["310", "310-3200", "310-2012/2012-3200-000"]). The agency is that of the TAS's federal account, which is not
        always the AID in the label. Shorter paths, and paths whose TAS isn't found, are left as they are."""
        if not isinstance(paths, list):
            return paths

        rebuilt = []
        for path in paths:
            if isinstance(path, list) and len(path) == 3 and all(isinstance(segment, str) for segment in path):
                path = resolve_tas_path(path[2]) or path
            rebuilt.append(path)
        return rebuilt

    @field_validator("require", "exclude", mode="after")
    @classmethod
    def validate_tas_paths(cls, paths: list[list[str]]) -> list[list[str]]:
        invalid_paths = [path for path in paths if not path or len(path) > 3]
        if invalid_paths:
            raise PydanticCustomError(
                "invalid_tas_path", "Each TAS path must have between 1 and 3 elements.", {"paths": invalid_paths}
            )
        return paths

    def _build_counts(self) -> list[dict[str, Any]]:
        return build_tas_counts(self.require, self.exclude)


# DEV-16859: execute_filter validates the llm's input with this context so code-valued filters (defCode, setAside,
# extentCompeted, pricingType) take labels only. Without it (persisted filters, eval expected outputs) raw codes are
# still accepted.
LLM_INPUT_CONTEXT = {"labels_only": True}


def _label_key(value: Any) -> str:
    """Labels match ignoring case and extra spaces."""
    return " ".join(str(value).lower().split())


def _labels_only(info: ValidationInfo) -> bool:
    return bool(info.context and info.context.get("labels_only"))


def resolve_labels(
    field: str,
    values: list[Any],
    codes_by_label: dict[str, list[str]],
    *,
    labels_only: bool,
    is_code: Callable[[str], bool],
    hint: Callable[[list[Any]], str] | None = None,
) -> list[str]:
    """Resolve labels (and, unless labels_only, raw codes) to their de-duplicated codes. Anything else is rejected
    with an error listing the valid labels so the llm can retry."""
    labels_by_key = {_label_key(label): codes for label, codes in codes_by_label.items()}
    resolved: dict[str, None] = {}
    unknown = []
    for value in values:
        key = _label_key(value)
        code = str(value).strip().upper()
        if key in labels_by_key:
            resolved.update(dict.fromkeys(labels_by_key[key]))
        elif not labels_only and value is not None and is_code(code):
            resolved[code] = None
        else:
            unknown.append(value)
    if unknown:
        raise ValueError(
            f"Invalid {field} value(s): {unknown}.{hint(unknown) if hint else ''} Use only the labels below, not "
            f"codes. Valid {field} labels: {'; '.join(repr(label) for label in codes_by_label)}."
        )
    return list(resolved)


DEFC_GROUPS = ("covid_19", "infrastructure")
DEFC_GROUP_LABELS = {"covid_19": "COVID-19", "infrastructure": "Infrastructure"}

# Shared by get_defc_rows()/aget_defc_rows() -- hits the DB once per process (whichever of the sync/async
# getters is called first), then every subsequent call (sync or async) just reads this cache. A plain
# module-level cache is used instead of @lru_cache since lru_cache can't safely work with async
_defc_rows_cache: tuple[dict, ...] | None = None


def clear_defc_rows_cache() -> None:
    """Test helper: reset the process-wide DEFC rows cache shared by get_defc_rows()/aget_defc_rows()."""
    global _defc_rows_cache
    _defc_rows_cache = None


def get_defc_rows() -> tuple[dict, ...]:
    """DEFC rows for the frontend-supported groups; hits the DB once per process, then cached.

    Sync entry point -- used by the (necessarily synchronous) Pydantic validator in DEFCodeDict.
    See aget_defc_rows() for the async-safe counterpart.
    """
    global _defc_rows_cache
    if _defc_rows_cache is None:
        _defc_rows_cache = tuple(get_defc_code_details(list(DEFC_GROUPS)))
    return _defc_rows_cache


async def aget_defc_rows() -> tuple[dict, ...]:
    """Async counterpart to get_defc_rows(); safe to call from an async context."""
    global _defc_rows_cache
    if _defc_rows_cache is None:
        _defc_rows_cache = tuple(await aget_defc_code_details(list(DEFC_GROUPS)))
    return _defc_rows_cache


async def aget_valid_def_codes() -> frozenset[str]:
    return frozenset(row["code"] for row in await aget_defc_rows())


def _defc_label(row: dict) -> str:
    """The label for one DEFC row. The title alone is not unique (e.g. both Infrastructure codes share one), so the
    public law is included."""
    title, public_law = row["title"], row["public_law"]
    return f"{title} ({public_law})" if title else public_law


def _defc_codes_by_label(rows: tuple[dict, ...]) -> dict[str, list[str]]:
    """Group labels (every DEFC in the group) followed by one label per DEFC row."""
    codes_by_label: dict[str, list[str]] = {}
    for group_name in DEFC_GROUPS:
        group_codes = [row["code"] for row in rows if row["group_name"] == group_name]
        if group_codes:
            codes_by_label[DEFC_GROUP_LABELS[group_name]] = group_codes
    for row in rows:
        codes_by_label.setdefault(_defc_label(row), []).append(row["code"])
    return codes_by_label


def _format_defc_description(rows: tuple[dict, ...]) -> str:
    lines = [
        "Disaster/Emergency Fund Codes (DEFC) filter. Select DEFCs by label, not by code. Only COVID-19 and "
        "Infrastructure DEFCs are supported (matching what the Advanced Search page allows). A group label selects "
        "every DEFC in the group; use an individual label for a specific DEFC. The codes in brackets are context only.",
    ]
    for group_name in DEFC_GROUPS:
        group_rows = [row for row in rows if row["group_name"] == group_name]
        codes = ", ".join(row["code"] for row in group_rows)
        lines.append(f"  '{DEFC_GROUP_LABELS[group_name]}' [{codes}]")
        for row in group_rows:
            lines.append(f"    '{_defc_label(row)}' [{row['code']}]")
    return "\n".join(lines)


def build_defc_description() -> str:
    """LLM-facing description for the defCodes field, built from the DB rows above."""
    return _format_defc_description(get_defc_rows())


async def abuild_defc_description() -> str:
    """Async counterpart to build_defc_description(); safe to call from an async context."""
    return _format_defc_description(await aget_defc_rows())


def _resolve_defc_values(value: Any, info: ValidationInfo) -> Any:
    """Convert DEFC labels to codes. Raw codes are only accepted outside llm input, where they are passed on
    (upper-cased) for execute_filter's existing DB check."""
    if not isinstance(value, list) or not value:
        return value
    labels_only = _labels_only(info)
    if not labels_only and all(re.fullmatch(r"[A-Za-z0-9]{1,3}", str(item).strip()) for item in value):
        # Persisted filters hold only codes; skip the DB lookup that resolving labels needs.
        return list(dict.fromkeys(str(item).strip().upper() for item in value))
    return resolve_labels(
        "defCode",
        value,
        _defc_codes_by_label(get_defc_rows()),
        labels_only=labels_only,
        is_code=lambda _code: True,
    )


RecipientType = Literal[
    "business",
    "small_business",
    "other_than_small_business",
    "corporate_entity_tax_exempt",
    "corporate_entity_not_tax_exempt",
    "partnership_or_limited_liability_partnership",
    "sole_proprietorship",
    "manufacturer_of_goods",
    "subchapter_s_corporation",
    "limited_liability_corporation",
    "minority_owned_business",
    "alaskan_native_corporation_owned_firm",
    "american_indian_owned_business",
    "asian_pacific_american_owned_business",
    "black_american_owned_business",
    "hispanic_american_owned_business",
    "native_american_owned_business",
    "native_hawaiian_organization_owned_firm",
    "subcontinent_asian_indian_american_owned_business",
    "tribally_owned_firm",
    "other_minority_owned_business",
    "woman_owned_business",
    "women_owned_small_business",
    "economically_disadvantaged_women_owned_small_business",
    "joint_venture_women_owned_small_business",
    "joint_venture_economically_disadvantaged_women_owned_small_business",
    "veteran_owned_business",
    "service_disabled_veteran_owned_business",
    "special_designations",
    "8a_program_participant",
    "ability_one_program",
    "dot_certified_disadvantaged_business_enterprise",
    "emerging_small_business",
    "federally_funded_research_and_development_corp",
    "historically_underutilized_business_firm",
    "labor_surplus_area_firm",
    "sba_certified_8a_joint_venture",
    "self_certified_small_disadvanted_business",
    "small_agricultural_cooperative",
    "community_developed_corporation_owned_firm",
    "us_owned_business",
    "foreign_owned_and_us_located_business",
    "foreign_owned",
    "foreign_government",
    "international_organization",
    "domestic_shelter",
    "hospital",
    "veterinary_hospital",
    "nonprofit",
    "foundation",
    "community_development_corporations",
    "higher_education",
    "public_institution_of_higher_education",
    "private_institution_of_higher_education",
    "minority_serving_institution_of_higher_education",
    "school_of_forestry",
    "veterinary_college",
    "government",
    "national_government",
    "interstate_entity",
    "regional_and_state_government",
    "regional_organization",
    "us_territory_or_possession",
    "council_of_governments",
    "local_government",
    "indian_native_american_tribal_government",
    "authorities_and_commissions",
    "individuals",
]

SetAsideCode = Literal[
    "NONE",
    "SBA",
    "SBP",
    "RSB",
    "VSB",
    "ESB",
    "8A",
    "8AN",
    "8AC",
    "HZC",
    "HZS",
    "HS2",
    "HS3",
    "SDVOSBC",
    "SDVOSBS",
    "VSA",
    "VSS",
    "WOSB",
    "WOSBSS",
    "EDWOSB",
    "EDWOSBSS",
    "HMT",
    "HMP",
    "BI",
    "IEE",
    "ISBEE",
]

ExtentCompetedCode = Literal[
    "A",
    "B",
    "C",
    "D",
    "E",
    "F",
    "G",
    "CDO",
    "NDO",
]

PRICING_TYPE_CODES = tuple(code for code in gsdm_maps["type_of_contract_pricing_map"] if code != "_DEFAULT")
PricingTypeCode = Literal[PRICING_TYPE_CODES]

# The llm picks these labels (same names the frontend and API show) and they are converted to codes.
SET_ASIDE_CODES_BY_LABEL = {gsdm_maps["type_set_aside_map"][code]: [code] for code in get_args(SetAsideCode)}
EXTENT_COMPETED_CODES_BY_LABEL = {
    gsdm_maps["extent_competed_map"][code]: [code] for code in get_args(ExtentCompetedCode)
}
PRICING_TYPE_CODES_BY_LABEL = {gsdm_maps["type_of_contract_pricing_map"][code]: [code] for code in PRICING_TYPE_CODES}
SetAsideLabel = Literal[tuple(SET_ASIDE_CODES_BY_LABEL)]
ExtentCompetedLabel = Literal[tuple(EXTENT_COMPETED_CODES_BY_LABEL)]
PricingTypeLabel = Literal[tuple(PRICING_TYPE_CODES_BY_LABEL)]

DEFCodeList = Annotated[list[str], BeforeValidator(_resolve_defc_values)]


class DEFCodesDict(BaseModel):
    """Validation model for DEFC code lists"""

    require: list[str] = Field(default_factory=list)
    exclude: list[str] = Field(default_factory=list)
    counts: list[dict] = Field(default_factory=list)


# The frontend's predefined award-amount buckets and their fixed bounds (see
# https://github.com/fedspendingtransparency/usaspending-website/blob/master/src/js/dataMapping/search/awardAmount.js).
# None means the bound is open ended. Buckets may be combined with each other (OR semantics); a custom range instead
# uses the single 'specific' key.
AWARD_AMOUNT_RANGES: dict[str, list[int | None]] = {
    "range-0": [None, 1000000],
    "range-1": [1000000, 25000000],
    "range-2": [25000000, 100000000],
    "range-3": [100000000, 500000000],
    "range-4": [500000000, None],
}
AWARD_AMOUNT_KEYS = set(AWARD_AMOUNT_RANGES) | {"specific"}


class AwardAmounts(RootModel[dict[str, list[int | None]]]):
    """Validation model for the award-amount filter blob.

    The frontend stores award-amount filters as a dict of {key: [min, max]}, where a None bound is open
    ended. A key is either one or more of the predefined range buckets (range-0 .. range-4) — each of which
    carries fixed bounds — or the single 'specific' key holding a custom [min, max], which must stand alone.
    """

    @model_validator(mode="after")
    def validate_amounts(self) -> "AwardAmounts":
        amounts = self.root

        unknown = [key for key in amounts if key not in AWARD_AMOUNT_KEYS]
        if unknown:
            raise ValueError(f"Invalid award amount key(s): {unknown}. Valid keys are {sorted(AWARD_AMOUNT_KEYS)}.")

        if "specific" in amounts and len(amounts) > 1:
            raise ValueError("'specific' award amount must be the only key; it cannot be combined with range buckets.")

        for key, bounds in amounts.items():
            if key in AWARD_AMOUNT_RANGES:
                # Range buckets have fixed bounds; a custom range must use 'specific' instead.
                if bounds != AWARD_AMOUNT_RANGES[key]:
                    raise ValueError(
                        f"Award amount '{key}' must be {AWARD_AMOUNT_RANGES[key]}; use the 'specific' key "
                        f"for a custom range."
                    )
                continue

            # 'specific': a free-form [min, max] pair.
            if len(bounds) != 2:
                raise ValueError(f"Award amount '{key}' must be a [min, max] pair; got {bounds}.")
            lower, upper = bounds
            if lower is not None and lower < 0:
                raise ValueError(f"Award amount '{key}' min must be non-negative; got {lower}.")
            if upper is not None and upper < 0:
                raise ValueError(f"Award amount '{key}' max must be non-negative; got {upper}.")
            if lower is not None and upper is not None and upper < lower:
                raise ValueError(f"Award amount '{key}' max ({upper}) must be greater than or equal to min ({lower}).")

        return self


def _with_legacy_codes(codes: Any) -> list[str]:
    """Expand award-type codes so historic awards (which kept their legacy numeric codes) still match:
    every code is normalized to its current code, then all legacy codes for that current code are added."""
    expanded = set()
    for code in codes:
        current = old_to_new_award_type_mapping.get(code, code)
        expanded.add(current)
        expanded.update(new_to_old_award_type_mapping.get(current, []))
    return sorted(expanded)


# Award-type names as shown in the Advanced Search frontend's award type filter.
AWARD_TYPE_GROUP_LABELS: dict[str, list[str]] = {
    "Contracts": ["A", "B", "C", "D"],
    "Contract IDVs": ["IDV_A", "IDV_B", "IDV_B_A", "IDV_B_B", "IDV_B_C", "IDV_C", "IDV_D", "IDV_E"],
    "Grants": ["02", "03", "04", "F001"],
    "Cooperative Agreement": ["05", "F002"],
    "Direct Payments": ["06", "10", "F006", "F007"],
    "Loans": ["07", "08", "F003", "F004"],
    "Other": ["-1", "09", "11", "F005", "F008", "F009", "F010"],
}
ALL_AWARD_TYPE_CODES = frozenset(code for codes in AWARD_TYPE_GROUP_LABELS.values() for code in codes)
AWARD_TYPE_LABELS: dict[str, list[str]] = {
    # Not frontend checkboxes: shortcuts for selections the LLM otherwise spells out group by group.
    # "All Award Types" selects every code, which resolve_award_types collapses to no awardType filter.
    "All Award Types": sorted(ALL_AWARD_TYPE_CODES),
    "Financial Assistance": sorted(
        code
        for group in ("Grants", "Cooperative Agreement", "Direct Payments", "Loans")
        for code in AWARD_TYPE_GROUP_LABELS[group]
    ),
    **AWARD_TYPE_GROUP_LABELS,
    # Contracts
    "Blanket Purchase Agreements (BPA) Calls": ["A"],
    "Purchase Orders (PO)": ["B"],
    "Delivery Orders (DO)": ["C"],
    "Definitive Contracts": ["D"],
    # Contract IDVs
    "Government-Wide Acquisition Contract (GWAC)": ["IDV_A"],
    "Indefinite Delivery / Requirements Contract": ["IDV_B_A"],
    "Indefinite Delivery / Indefinite Quantity (IDIQ) Contract": ["IDV_B_B"],
    "Indefinite Delivery / Definite Quantity Contract": ["IDV_B_C"],
    "Federal Supply Schedule (FSS)": ["IDV_C"],
    "Basic Ordering Agreement (BOA)": ["IDV_D"],
    "Blanket Purchase Agreements (BPA)": ["IDV_E"],
    # Direct Payments
    "Direct Payment with Unrestricted Use": _with_legacy_codes(["F007"]),
    "Direct Payment for Specified Use": _with_legacy_codes(["F006"]),
    # Loans
    "Direct Loans": _with_legacy_codes(["F003"]),
    "Loan Guarantees": _with_legacy_codes(["F004"]),
    # Other
    "Indemnity/Insurance (non-loan)": _with_legacy_codes(["F005"]),
    "Asset Forfeiture/Equitable Sharing": _with_legacy_codes(["F008"]),
    "Sale, Exchange, or Donation of Property and Goods": _with_legacy_codes(["F009"]),
    "Other Financial Assistance": _with_legacy_codes(["F010"]),
    "Not Specified": ["-1"],
}
AwardTypeLabel = Literal[tuple(AWARD_TYPE_LABELS)]
_AWARD_TYPE_LABELS_BY_KEY = {" ".join(label.lower().split()): codes for label, codes in AWARD_TYPE_LABELS.items()}


def resolve_award_types(values: list[Any]) -> list[str]:
    """Resolve award-type names (or raw codes) to the sorted, legacy-expanded codes they select.

    Selecting every award group is the same as not filtering by award type, so it resolves to [].
    """
    codes: set[str] = set()
    unknown = []
    for value in values:
        key = " ".join(value.lower().split()) if isinstance(value, str) else None
        if key in _AWARD_TYPE_LABELS_BY_KEY:
            codes.update(_AWARD_TYPE_LABELS_BY_KEY[key])
        elif value in all_awards_types_to_category:
            codes.update(_with_legacy_codes([value]))
        else:
            unknown.append(value)
    if unknown:
        raise ValueError(
            f"Unknown awardType value(s): {unknown}. Use the award type names listed in the awardType "
            "description (e.g. 'Contracts', 'Grants', 'Direct Loans'), or omit awardType to include all award types."
        )
    if codes >= ALL_AWARD_TYPE_CODES:
        return []
    return sorted(codes)


class LeafFilters(BaseModel):
    """Validation model for one set of filter criteria. The top-level `Filters` adds the optional filterExpression;
    a leaf of that expression is one of these."""

    model_config = ConfigDict(extra="forbid")

    keyword: list[str] = Field(default_factory=list)
    timePeriodType: Literal["fy", "dr"] = "fy"
    timePeriodFY: list[str] = []
    time_period: list[TimePeriod] = Field(default_factory=list)
    selectedLocations: dict[str, SelectedLocation] = Field(default_factory=dict)
    locationDomesticForeign: Literal["all", "foreign"] = "all"
    selectedFundingAgencies: dict[str, SelectedAgency] = Field(default_factory=dict)
    selectedAwardingAgencies: dict[str, SelectedAgency] = Field(default_factory=dict)
    selectedRecipients: list[str] = Field(default_factory=list, max_length=50)
    recipientDomesticForeign: Literal["all", "foreign"] = "all"
    recipientType: list[RecipientType] = Field(default_factory=list)
    selectedRecipientLocations: dict[str, Any] = Field(default_factory=dict)
    awardType: list[str] = Field(default_factory=list)
    selectedAwardIDs: list[str] = Field(default_factory=list)
    awardAmounts: AwardAmounts = Field(default_factory=lambda: AwardAmounts({}))
    selectedCFDA: dict[str, SelectedCFDA] = Field(default_factory=dict)
    naicsCodes: NaicsCodeLists = Field(default_factory=NaicsCodeLists)
    pscCodes: PscCodeLists = Field(default_factory=PscCodeLists)
    defCode: DEFCodeList = Field(default_factory=list)
    defCodes: DEFCodesDict = Field(default_factory=DEFCodesDict)
    pricingType: list[PricingTypeCode] = Field(default_factory=list)
    setAside: list[SetAsideCode] = Field(default_factory=list)
    extentCompeted: list[ExtentCompetedCode] = Field(default_factory=list)
    treasuryAccounts: dict[str, Any] = Field(default_factory=dict)
    tasCodes: TasCodeLists = Field(default_factory=TasCodeLists)
    awardDescription: str = ""
    filterNewAwardsOnlySelected: bool = False
    filterNewAwardsOnlyActive: bool = False
    filterNaoActiveFromFyOrDateRange: bool = False

    @field_validator("selectedAwardingAgencies", "selectedFundingAgencies", mode="before")
    @classmethod
    def rekey_selected_agencies(cls, value: Any) -> Any:
        """Re-key agency dicts by "{id}_{agencyType}".

        The frontend keys selected agencies by "{id}_{agencyType}" (e.g. "1173_toptier"), but the
        LLM does not reliably reproduce that key. Since each value already carries `id` and
        `agencyType`, rebuild the key from the value so the persisted filter is always correctly
        keyed regardless of what key the model emitted.
        """
        if not isinstance(value, dict):
            return value

        rekeyed = {}
        for original_key, agency in value.items():
            if isinstance(agency, dict):
                agency_id = agency.get("id")
                agency_type = agency.get("agencyType")
            else:
                agency_id = getattr(agency, "id", None)
                agency_type = getattr(agency, "agencyType", None)
            # Fall back to the original key if the value is missing the pieces we need; the
            # SelectedAgency validation below will then surface the real problem.
            key = f"{agency_id}_{agency_type}" if agency_id is not None and agency_type else original_key
            rekeyed[key] = agency
        return rekeyed

    @field_validator("selectedCFDA", mode="before")
    @classmethod
    def rebuild_selected_cfda(cls, value: Any) -> Any:
        """The title and popular name of a program come from the Cfda table, not from the llm, so a program can't be
        sent with a made up title or without its popular name (an empty string when it has none). Only the program
        number is taken from the llm. A key that is not a program (e.g. an agency) is left as it is."""
        if not isinstance(value, dict):
            return value

        program_numbers = [key for key in value if isinstance(key, str)]
        programs = {
            program.program_number: program for program in Cfda.objects.filter(program_number__in=program_numbers)
        }
        return {
            key: (
                {
                    "identifier": key,
                    "program_number": key,
                    "program_title": programs[key].program_title or "",
                    "popular_name": programs[key].popular_name or "",
                }
                if key in programs
                else entry
            )
            for key, entry in value.items()
        }

    @field_validator("selectedCFDA", mode="after")
    @classmethod
    def validate_selected_cfda(cls, value: dict[str, SelectedCFDA]) -> dict[str, SelectedCFDA]:
        return _validate_cfda_keys_match_identifier(value)

    @field_validator("setAside", mode="before")
    @classmethod
    def validate_set_aside(cls, value: Any, info: ValidationInfo) -> Any:
        """The llm selects set-asides by label (see SET_ASIDE_CODES_BY_LABEL); persist them as codes. The error
        names the valid labels for the llm to have additional context."""
        if not isinstance(value, list):
            return value

        def recipient_type_hint(unknown: list[Any]) -> str:
            recipient_types = [item for item in unknown if item in get_args(RecipientType)]
            if not recipient_types:
                return ""
            return f" {recipient_types} are recipientType values, not set-asides -- put them in recipientType."

        return resolve_labels(
            "setAside",
            value,
            SET_ASIDE_CODES_BY_LABEL,
            labels_only=_labels_only(info),
            is_code=lambda code: code in get_args(SetAsideCode),
            hint=recipient_type_hint,
        )

    @field_validator("extentCompeted", mode="before")
    @classmethod
    def resolve_extent_competed(cls, value: Any, info: ValidationInfo) -> Any:
        """The llm selects extent competed by label (see EXTENT_COMPETED_CODES_BY_LABEL); persist them as codes."""
        if not isinstance(value, list):
            return value
        return resolve_labels(
            "extentCompeted",
            value,
            EXTENT_COMPETED_CODES_BY_LABEL,
            labels_only=_labels_only(info),
            is_code=lambda code: code in get_args(ExtentCompetedCode),
        )

    @field_validator("pricingType", mode="before")
    @classmethod
    def resolve_pricing_type(cls, value: Any, info: ValidationInfo) -> Any:
        """The llm selects pricing types by label (see PRICING_TYPE_CODES_BY_LABEL); persist them as codes."""
        if not isinstance(value, list):
            return value
        return resolve_labels(
            "pricingType",
            value,
            PRICING_TYPE_CODES_BY_LABEL,
            labels_only=_labels_only(info),
            is_code=lambda code: code in PRICING_TYPE_CODES,
        )

    @field_validator("timePeriodFY", mode="before")
    @classmethod
    def clean_time_period_fy(cls, value: Any) -> Any:
        """The LLM sometimes wraps years in HTML-escaped or literal quotes (e.g. '&quot;2025&quot;') and cannot see
        that it is doing so, so validation errors alone send it into a retry loop. Strip that noise first."""
        if not isinstance(value, list):
            return value
        return [html.unescape(year).strip().strip("\"'").strip() if isinstance(year, str) else year for year in value]

    @field_validator("timePeriodFY")
    @classmethod
    def validate_time_period_fy(cls, value: list[str]) -> list[str]:
        """Fiscal years must be bare four-digit strings (e.g. '2026'), not 'FY2026'."""
        invalid = [year for year in value if not re.fullmatch(r"\d{4}", year)]
        if invalid:
            raise ValueError(
                f"Invalid fiscal year(s) in timePeriodFY: {invalid}. Fiscal years must be four-digit strings "
                "(e.g. '2026'), without a 'FY' prefix."
            )
        return value

    @field_validator("awardType", mode="before")
    @classmethod
    def resolve_award_type(cls, value: Any) -> Any:
        """The LLM selects award types by frontend name (see AWARD_TYPE_LABELS); persist them as codes. Raw codes
        are still accepted so code-based callers and previously persisted filters keep working."""
        if not isinstance(value, list) or not value:
            return value
        return resolve_award_types(value)

    @model_validator(mode="after")
    def validate_time_period_consistency(self) -> "LeafFilters":
        """Ensure only the correct time period field is populated"""
        if self.timePeriodType == "fy":
            if self.time_period:
                raise ValueError(
                    "When timePeriodType='fy', use timePeriodFY (list of years), not time_period (date ranges)"
                )

        elif self.timePeriodType == "dr":
            if self.timePeriodFY:
                raise ValueError(
                    "When timePeriodType='dr', use time_period (date ranges), not timePeriodFY (fiscal years)"
                )

        return self

    @model_validator(mode="before")
    @classmethod
    def move_def_codes_to_def_code(cls, data: Any) -> Any:
        """Currently (as of November 2026) the defCodes filter is not actually populated in the API request, so we move
        any values in it to the defCode filter which is used. defCodes is only kept so the filter keeps its shape.
        """
        if not isinstance(data, dict) or not data.get("defCodes"):
            return data
        data = dict(data)
        legacy = data.pop("defCodes")
        if isinstance(legacy, dict):
            if legacy.get("exclude"):
                raise ValueError("Excluding DEFC codes is not supported. Use defCode, a list of DEFC codes to include.")
            legacy = legacy.get("require", [])
        data["defCode"] = [*(data.get("defCode") or []), *legacy]
        return data


# ---- filterExpression: combine sets of filters with and / or / not -------------------------------------------------
#
# The same tree is used by the llm tool schema (leaves are ExecuteFilterFields) and by validation (leaves are
# LeafFilters). It is unrolled to the depth the API accepts instead of being recursive, so the schema sent to the model
# is plain and the depth limit is part of the schema itself.

EXPRESSION_LEAF_DESCRIPTION = (
    "A set of filters, using the same fields and the same lookup tool results as the top-level filters. Several "
    "filters in one leaf must ALL match; several values of one filter match ANY."
)
EXPRESSION_GROUP_DESCRIPTION = "'and': an award must match every child. 'or': an award must match at least one child."
EXPRESSION_NOT_DESCRIPTION = "'not': an award must not match the child."


class _ExpressionNode(BaseModel):
    model_config = ConfigDict(extra="forbid")


class _ExpressionLeafBase(_ExpressionNode):
    @field_serializer("filters", check_fields=False)
    def serialize_sparse(self, value: BaseModel, info: FieldSerializationInfo) -> dict[str, Any]:
        """Persist only the fields the leaf set. The website fills the rest from its own defaults, and the stored
        blob stays readable."""
        dumped = value.model_dump(mode=info.mode, exclude_none=True)
        return {key: item for key, item in dumped.items() if key in value.model_fields_set}


def _expression_node_tag(value: Any) -> str:
    op = value.get("op") if isinstance(value, dict) else getattr(value, "op", None)
    if op == "not":
        return "not"
    return "group" if op in ("and", "or") else "leaf"


def _build_expression_type(leaf_model: type[BaseModel], prefix: str) -> Any:
    """Return the type of the root of an expression whose leaves hold `leaf_model`."""
    leaf = create_model(
        f"{prefix}ExpressionLeaf",
        __base__=_ExpressionLeafBase,
        __doc__=EXPRESSION_LEAF_DESCRIPTION,
        filters=(leaf_model, ...),
    )
    child: Any = leaf
    for level in range(MAX_DEPTH, 0, -1):
        group = create_model(
            f"{prefix}ExpressionGroup{level}",
            __base__=_ExpressionNode,
            __doc__=EXPRESSION_GROUP_DESCRIPTION,
            op=(Literal["and", "or"], ...),
            children=(list[child], Field(min_length=MIN_CHILDREN, max_length=MAX_LEAVES)),
        )
        negation = create_model(
            f"{prefix}ExpressionNot{level}",
            __base__=_ExpressionNode,
            __doc__=EXPRESSION_NOT_DESCRIPTION,
            op=(Literal["not"], ...),
            child=(child, ...),
        )
        members = {"group": group, "not": negation, **({"leaf": leaf} if level > 1 else {})}
        child = Annotated[
            Union[tuple(Annotated[model, Tag(tag)] for tag, model in members.items())],  # noqa: UP007
            Discriminator(_expression_node_tag),
        ]
    return child


def iter_expression_leaves(node: Any) -> Iterator[Any]:
    """Yield the filters of every leaf of a validated expression (None yields nothing)."""
    if node is None:
        return
    if hasattr(node, "filters"):
        yield node.filters
    elif hasattr(node, "children"):
        for child in node.children:
            yield from iter_expression_leaves(child)
    else:
        yield from iter_expression_leaves(node.child)


FILTER_EXPRESSION_DESCRIPTION = (
    "Combines sets of filters with and / or / not. The top-level filters are combined with AND, and several values "
    "of one filter are already ORed. When two or more ways of searching the same topic fit (a NAICS code, a PSC "
    "code, an assistance listing, a keyword) you MUST combine them here with op 'or', one leaf for each, and not as "
    "top-level filters, where they would be ANDed and drop awards that match only one. Also use it when the user asks "
    'for alternatives of different kinds ("X or Y", "either") or for exclusions with op not ("except", "not", '
    '"excluding"). The top-level filters apply in addition to the expression, so put anything that must hold for '
    "every result (time period, award type, an agency, a recipient type, an amount) at the top level. A leaf takes "
    "the same fields as the top level; look up codes, agencies, locations and recipients with the lookup tools "
    "exactly as you would at the top level."
)


class Filters(LeafFilters):
    """Validation model for all filter criteria and the persisted FilterHash blob."""

    filterExpression: _build_expression_type(LeafFilters, "") | None = Field(default=None)

    @model_validator(mode="after")
    def validate_expression_size(self) -> "Filters":
        leaves = sum(1 for _ in iter_expression_leaves(self.filterExpression))
        if leaves > MAX_LEAVES:
            raise ValueError(f"filterExpression has {leaves} leaves; the most allowed is {MAX_LEAVES}")
        return self


# This model is decoupled from LeafFilters. LeafFilters provides comprehensive validation; this one is a lighter
# version that excludes the enumerated values, to reduce the payload sent to the llm with every call.
class ExecuteFilterFields(BaseModel):
    """One set of filters."""

    model_config = ConfigDict(extra="forbid")

    keyword: list[str] = Field(
        default_factory=list,
        description=(
            "Free-text keywords. Only for discrete terms with no matching structured filter. For literal "
            "descriptive phrases, product/item names, addresses, or multi-term OR-style searches, use "
            "awardDescription instead (comma-separate terms there for OR logic). Never put boolean operators "
            "(AND/OR), quotation marks, or HTML entities in either field. Each keyword is searched on its own and the "
            "keywords are ORed, so a keyword must name the whole concept (e.g. 'space technology'), never one of its "
            "words ('space', 'technology'), and never a generic word."
        ),
        json_schema_extra={"examples": [["bridge repair"], ["wind power", "wind turbine"]]},
    )
    timePeriodType: Literal["fy", "dr"] = Field(
        default="fy",
        description=(
            "Time period mode: 'fy' populates timePeriodFY; 'dr' populates time_period. Populate only one. "
            "Leave BOTH timePeriodFY and time_period empty/omitted unless the query names or clearly implies "
            "a year, date, or date range — do not default to the current year or to all available years just "
            "because no time period was mentioned. Use 'fy' only when the query names one or more whole "
            "federal fiscal years (e.g. 'in FY2023', 'since 2022'). Use 'dr' for anything involving quarters, "
            "months, or explicit calendar dates. The federal fiscal year runs Oct 1 - Sep 30 of the following "
            "calendar year, so a fiscal quarter must be converted to calendar dates for 'dr': FY Q1 = "
            "Oct 1 - Dec 31 (previous calendar year), Q2 = Jan 1 - Mar 31, Q3 = Apr 1 - Jun 30, Q4 = Jul 1 - "
            "Sep 30 (all calendar-year dates matching the fiscal year's number). Example: 'Q2 FY2024' -> "
            'timePeriodType=\'dr\', time_period=[{"start_date": "2024-01-01", "end_date": "2024-03-31"}] '
            "(NOT a calendar-year Q2). For relative phrases ('last year', 'this quarter'), compute the actual "
            "dates from the current date given in the system prompt."
        ),
    )
    timePeriodFY: Annotated[
        list[str],
        Field(
            description=(
                "Fiscal years as four-digit strings. Only when timePeriodType='fy'. Leave empty unless the query names "
                "specific fiscal year(s)."
            ),
            json_schema_extra={"examples": [["2023", "2024"]], "pattern": "^\\d{4}$"},
        ),
    ] = []
    time_period: Annotated[
        list[TimePeriod],
        Field(
            default_factory=list,
            description=(
                "Custom date ranges (YYYY-MM-DD). Only when timePeriodType='dr'. Leave empty unless the query "
                "implies specific dates, months, or quarters. See timePeriodType's description for how to "
                "convert fiscal quarters to calendar dates."
            ),
            json_schema_extra={"examples": [[{"start_date": "2023-01-01", "end_date": "2023-12-31"}]]},
        ),
    ]
    selectedLocations: Annotated[
        dict[str, SelectedLocation],
        Field(
            default_factory=dict,
            description=(
                "Selected locations keyed by identifier. Use the lookup_location tool to build these; "
                "do not construct them manually."
            ),
        ),
    ]
    locationDomesticForeign: Literal["all", "foreign"] = Field(
        default="all", description='Use "foreign" to search all foreign locations. Otherwise use "all".'
    )
    selectedAwardingAgencies: dict[str, SelectedAgency] = Field(
        default_factory=dict,
        description=(
            'Awarding agencies keyed by "{id}_{agencyType}" (e.g. "1173_toptier"). Must call the '
            "lookup_agency tool to attain valid selected agency objects; pass the tool's returned "
            "dictionary through unchanged, preserving its keys. Prefer awarding agency filter over funding agency "
            "filter."
        ),
    )
    selectedFundingAgencies: dict[str, SelectedAgency] = Field(
        default_factory=dict,
        description=(
            'Funding agencies keyed by "{id}_{agencyType}" (e.g. "1173_toptier"). Must call the '
            "lookup_agency tool to attain valid selected agency objects; pass the tool's returned "
            "dictionary through unchanged, preserving its keys."
        ),
    )

    selectedRecipients: list[str] = Field(
        default_factory=list,
        max_length=50,
        description=(
            "Named recipients only (specific companies/organizations), resolved via the lookup_recipient "
            "tool. May include multiple recipients (up to 50). Do NOT use this for generic/demographic/category "
            "terms (e.g. 'veteran-owned', 'small business', 'minority-owned') - those belong in recipientType via "
            "list_recipient_types instead. Once a term has been resolved to a recipientType code, do not "
            "also call lookup_recipient for that same term."
        ),
        json_schema_extra={
            "examples": [
                ["LOCKHEED MARTIN CORPORATION"],
                ["HR1JA12FSM63"],
                ["BOEING", "SPACE EXPLORATION TECHNOLOGIES CORP."],
            ]
        },
    )
    recipientDomesticForeign: Literal["all", "foreign"] = Field(
        default="all", description='Use "foreign" to search all foreign recipient locations. Otherwise use "all".'
    )
    recipientType: list[str] = Field(
        default_factory=list,
        description=(
            "Business/organization type filter for award recipients (e.g. 'small_business'). "
            "Call list_recipient_types for all valid values grouped by category. Use this for "
            "generic/demographic/category terms (e.g. 'veteran-owned', 'minority-owned', 'small business') - "
            "do not treat these as named recipients for selectedRecipients/lookup_recipient."
        ),
        json_schema_extra={"examples": [["small_business"], ["woman_owned_business", "minority_owned_business"]]},
    )
    selectedRecipientLocations: dict[str, Any] = Field(
        default_factory=dict,
        description="Recipient locations keyed by identifier. Use the lookup_location tool to build these.",
    )
    awardType: list[AwardTypeLabel] = Field(
        default_factory=list,
        description=(
            "Award type filter, using the award type names below. Set it when the query names a specific award "
            "vehicle (contracts, IDVs, grants, cooperative agreements, loans, direct payments, insurance, etc.) \n"
            "Shortcuts:\n"
            "  'All Award Types': every award type (the same as leaving awardType empty).\n"
            "  'Financial Assistance': every non-contract type (Grants, Cooperative Agreement, Direct Payments, "
            "Loans, Other). Use it for 'financial assistance' or 'assistance awards'.\n"
            "Use a group name to select every type in that group, or individual names for specific types:\n"
            "  'Contracts': 'Blanket Purchase Agreements (BPA) Calls', 'Purchase Orders (PO)', "
            "'Delivery Orders (DO)', 'Definitive Contracts'\n"
            "  'Contract IDVs': 'Government-Wide Acquisition Contract (GWAC)', "
            "'Indefinite Delivery / Requirements Contract', "
            "'Indefinite Delivery / Indefinite Quantity (IDIQ) Contract', "
            "'Indefinite Delivery / Definite Quantity Contract', 'Federal Supply Schedule (FSS)', "
            "'Basic Ordering Agreement (BOA)', 'Blanket Purchase Agreements (BPA)'\n"
            "  'Grants' (no sub-types)\n"
            "  'Cooperative Agreement' (no sub-types)\n"
            "  'Direct Payments': 'Direct Payment with Unrestricted Use', 'Direct Payment for Specified Use'\n"
            "  'Loans': 'Direct Loans', 'Loan Guarantees'\n"
            "  'Other': 'Indemnity/Insurance (non-loan)', 'Asset Forfeiture/Equitable Sharing', "
            "'Sale, Exchange, or Donation of Property and Goods', 'Other Financial Assistance', 'Not Specified'\n"
            "'Grants' does not include cooperative agreements; only add 'Cooperative Agreement' when the query asks "
            "for cooperative agreements. 'Blanket Purchase Agreements (BPA) Calls' is a contract type; "
            "'Blanket Purchase Agreements (BPA)' is an IDV type. Combine names from different groups when the query "
            "names several vehicles (e.g. 'grants and loans' -> ['Grants', 'Loans'])."
        ),
        json_schema_extra={
            "examples": [["Contracts"], ["Grants", "Loans"], ["Direct Loans"], ["Financial Assistance"]]
        },
    )
    selectedAwardIDs: list[str] = Field(
        default_factory=list,
        description="Award ID (PIID/FAIN/URI) filter.",
        json_schema_extra={"examples": [["N0002417C2117"], ["N0002417C2117", "B-18-DP-72-0002"]]},
    )
    awardAmounts: dict[str, list[int | None]] = Field(
        default_factory=dict,
        description=(
            "Award amount ranges as {key: [min, max]}; None = unbounded (never use a large sentinel number "
            "like 999999999999 for an open-ended bound - use None). Predefined buckets have fixed "
            "bounds and are combinable: range-0 [,1M], range-1 [1M,25M], range-2 [25M,100M], "
            "range-3 [100M,500M], range-4 [500M,]. Only use range-N buckets when the query's thresholds "
            "match those exact boundaries. For ANY other arbitrary user-stated threshold (e.g. 'over $1 "
            "million', 'between $500k and $2M', 'at least $750,000'), use 'specific': [min, max] instead - "
            "'specific' must be the only key when used, and its bounds are NOT limited to the range-N "
            "boundaries."
        ),
        json_schema_extra={
            "examples": [
                {"range-0": [None, 1000000], "range-2": [25000000, 100000000]},
                {"specific": [5000000, 50000000]},
                {"specific": [1000000, None]},
            ]
        },
    )
    selectedCFDA: dict[str, SelectedCFDA] = Field(
        default_factory=dict,
        description=(
            "CFDA / Assistance Listing filter keyed by program number. Grants and assistance programs for a "
            "subject are found with the lookup_codes tool using code_type 'cfda'. For each program you choose from "
            "its results, use the program's filter_value as the value."
        ),
    )
    naicsCodes: NaicsCodeLists = Field(
        default_factory=NaicsCodeLists,
        description=(
            "Industry (NAICS) filter for the kind of business that received the award. Find the codes with the "
            "lookup_codes tool using code_type 'naics' and use the filter_value of each code you choose."
        ),
    )
    pscCodes: PscCodeLists = Field(
        default_factory=PscCodeLists,
        description=(
            "Product and Service Code (PSC) filter for what is being purchased: products, services, and research "
            "and development. Find the codes with the lookup_codes tool using code_type 'psc' and use the "
            "filter_value of each code you choose."
        ),
    )
    defCode: DEFCodeList = Field(
        default_factory=list,
        description=(
            "Disaster/Emergency Fund Codes (DEFC) filter, selected by label (not by code). Only COVID-19 and "
            "Infrastructure DEFCs are supported."
        ),
        json_schema_extra={"examples": [["COVID-19"], ["Infrastructure"]]},
    )
    pricingType: list[PricingTypeLabel] = Field(
        default_factory=list,
        description=(
            "Contract pricing type filter, selected by label (not by code). The code each label becomes is in "
            "brackets for context only; do not send the codes:\n"
            + "\n".join(f"  '{label}' [{codes[0]}]" for label, codes in PRICING_TYPE_CODES_BY_LABEL.items())
        ),
        json_schema_extra={"examples": [["Firm Fixed Price"], ["Cost Plus Fixed Fee", "Time and Materials"]]},
    )
    setAside: list[SetAsideLabel] = Field(
        default_factory=list,
        description=(
            "Type-of-set-aside filter, selected by label (not by code). The code each label becomes is in "
            "brackets for context only; do not send the codes:\n"
            + "\n".join(f"  '{label}' [{codes[0]}]" for label, codes in SET_ASIDE_CODES_BY_LABEL.items())
            + "\nUse this field (not recipientType or selectedRecipients) for set-aside/socioeconomic "
            "program language like 'Native American owned', 'HUBZone', '8(a)', or 'SDVOSB set-aside'."
        ),
        json_schema_extra={"examples": [["HUBZone Set-Aside"], ["Veteran Set-Aside", "Veteran Sole Source"]]},
    )
    extentCompeted: list[ExtentCompetedLabel] = Field(
        default_factory=list,
        description=(
            "Extent-competed filter, selected by label (not by code). The code each label becomes is in "
            "brackets for context only; do not send the codes:\n"
            + "\n".join(f"  '{label}' [{codes[0]}]" for label, codes in EXTENT_COMPETED_CODES_BY_LABEL.items())
        ),
        json_schema_extra={"examples": [["Full and Open Competition"], ["Not Competed", "Not Competed under SAP"]]},
    )
    tasCodes: TasCodeLists = Field(
        default_factory=TasCodeLists,
        description=(
            "Treasury account (TAS) filter. Find the accounts with the lookup_codes tool using code_type 'tas' and "
            "use the filter_value of each one you choose. Only for specific treasury accounts; dates, fiscal "
            "years, and time periods belong in the time period filters instead."
        ),
        json_schema_extra={
            "examples": [
                {"require": [["310"]]},
                {
                    "require": [["535", "535-2724"]],
                    "exclude": [["535", "535-2724", "535-2026/2027-2724-000"]],
                },
            ]
        },
    )
    awardDescription: str = Field(
        default="",
        description=(
            "Free-text award description search term for literal descriptive phrases, product/item names, "
            "or addresses meant to match verbatim. For multiple terms with OR logic, comma-separate them "
            "(e.g. 'jeep,toyota') - do not use boolean or HTML-escaped syntax."
        ),
    )
    filterNewAwardsOnlySelected: bool = Field(default=False, description="When true, limit results to new awards only.")
    filterNewAwardsOnlyActive: bool = Field(
        default=False, description="When true, the new-awards-only filter is active."
    )
    filterNaoActiveFromFyOrDateRange: bool = Field(
        default=False, description="When true, derive the new-awards-only window from the selected FY or date range."
    )

    @field_validator("selectedCFDA", mode="after")
    @classmethod
    def validate_selected_cfda(cls, value: dict[str, SelectedCFDA]) -> dict[str, SelectedCFDA]:
        return _validate_cfda_keys_match_identifier(value)


class ExecuteFilterInput(ExecuteFilterFields):
    """Model for the input schema for the execute_filter tool: the filter fields plus the optional filterExpression."""

    filterExpression: _build_expression_type(ExecuteFilterFields, "Tool") | None = Field(
        default=None, description=FILTER_EXPRESSION_DESCRIPTION
    )

    @classmethod
    def tool_input_schema(cls) -> dict[str, Any]:
        """The JSON schema sent to the llm. A leaf of filterExpression takes the same fields as the top level, so its
        field descriptions and examples (most of the schema's size) are dropped; the field names, types and allowed
        values stay."""
        schema = cls.model_json_schema()
        leaf_fields = schema["$defs"][ExecuteFilterFields.__name__]
        leaf_fields["description"] = "The same fields, with the same meaning, as the top-level filters."
        for field_schema in leaf_fields["properties"].values():
            field_schema.pop("description", None)
            field_schema.pop("examples", None)
        return schema


class FilterRequest(BaseModel):
    """Main model for the filter request"""

    filters: Filters
    version: str = "2020-06-01"
    smartAssistSearchId: str | None = None


class FilterResponse(BaseModel):
    """Model for the API response"""

    hash: str


class FilterSearchInput(BaseModel):
    query: str = Field(
        ...,
        min_length=1,
        max_length=1000,
        description="The natural language query describing what the user wants to search for",
        json_schema_extra={"examples": ["How many contracts did the Department of Energy award in fiscal year 2025?"]},
    )


class FilterSearchEvent(BaseModel):
    search_id: str | None = None
    tool_use_id: str | None = None
    type: Literal[
        "search_start",
        "search_error",
        "search_complete",
        "tool_start",
        "tool_complete",
        "tool_error",
        "search_blocked",
        "out_of_scope",
    ]
    message: str
    result: Any = None


class QueryReviewVerdict(StrEnum):
    ANSWERABLE = auto()
    ANSWERABLE_AFTER_REPHRASE = auto()
    OUT_OF_SCOPE = auto()


class QueryReviewDecision(BaseModel):
    """The structured decision the model submits; also used as the tool input schema."""

    verdict: QueryReviewVerdict = Field(
        description=(
            "answerable: filters can be built from the query as written. "
            "answerable_after_rephrase: filters can be built only after the query is reworded. "
            "out_of_scope: no useful set of filters can be built."
        ),
    )
    message: str = Field(
        "",
        description=(
            "One or two plain sentences for the user. Required unless the verdict is answerable. "
            "Refer to the product as Smart Assist, never 'the tool'. Say what Smart Assist cannot do, or what the "
            "rewritten query will search for."
        ),
    )
    rewritten_query: str | None = Field(
        None,
        description=(
            "The reworded query, describing exactly ONE search. Only for answerable_after_rephrase. "
            "Never invent dates, amounts or names, and never combine several searches into one."
        ),
    )


class QueryReviewOutput(QueryReviewDecision):
    search_id: str | None = Field(
        default=None,
        description="Id of the Smart Assist search. Send it back with the filter search request for the same search.",
    )
