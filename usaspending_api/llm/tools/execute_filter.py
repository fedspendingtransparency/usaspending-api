import json
import logging

from asgiref.sync import sync_to_async
from pydantic import ValidationError

from usaspending_api.llm.models.py_models import (
    LLM_INPUT_CONTEXT,
    AITool,
    AIToolDescription,
    AIToolResult,
    ExecuteFilterInput,
    FilterRequest,
    Filters,
    LeafFilters,
    SelectedAgency,
    aget_valid_def_codes,
    iter_expression_leaves,
)
from usaspending_api.llm.tools.exceptions import (
    FINAL_TOOL_RETRY_INSTRUCTIONS,
    AgencyNotRecognizedError,
    AwardAmountNotParseableError,
    AwardNotRecognizedError,
    DefcCodeNotRecognizedError,
    FilterValidationError,
    RecipientNotRecognizedError,
    TimePeriodNotParseableError,
    ToolUseRuntimeError,
)
from usaspending_api.llm.tools.lookup_award import lookup_award_tool
from usaspending_api.llm.tools.lookup_recipient import lookup_recipient_tool
from usaspending_api.references.helpers import create_hash
from usaspending_api.references.models import FilterHash
from usaspending_api.references.models.agency import Agency
from usaspending_api.search.models.mv_agency_autocomplete import AgencyAutocompleteMatview

logger = logging.getLogger(__name__)

_SINGLE_FIELD_ERRORS = {
    "awardAmounts": AwardAmountNotParseableError,
    "time_period": TimePeriodNotParseableError,
}

GENERIC_USER_MESSAGE = "Failed to select filters."
LOOKUP_OBJECT_INSTRUCTIONS = (
    "Selected locations, agencies, recipients, and award IDs must be passed exactly as returned by their lookup "
    "tool, unchanged. Do not construct them yourself; call the lookup tool again if you no longer have the result."
)
EXPRESSION_INSTRUCTIONS = (
    "Every set of filters inside filterExpression takes the same fields as the top level, and the same rules apply: "
    "use the lookup tools and pass their results through unchanged. An 'and' or 'or' needs at least two children, and "
    "a 'not' exactly one child."
)
LOOKUP_OBJECT_FIELDS = {
    "selectedLocations",
    "selectedAwardingAgencies",
    "selectedFundingAgencies",
    "selectedRecipients",
    "selectedAwardIDs",
}


def _build_user_message(field: str, kwargs: dict) -> str:
    if field == "awardAmounts":
        message = f"Unable to filter awards based on the criteria {kwargs.get('awardAmounts')}."
    else:
        message = "Unable to filter based on the specified time period. Try rephrasing the dates you're looking for."
    return message


async def _agency_exists(agency: SelectedAgency) -> bool:
    """Whether the selected agency id exists with the stated type under the stated toptier agency.

    Checked directly by id: lookup_agencies' exact/prefix path returns ids from the agency autocomplete matview and its
    semantic path returns agency-table ids, so a selection is valid if either source has it.
    """
    is_toptier = agency.agencyType == "toptier"
    toptier_agency_id = agency.toptier_agency.id
    if await AgencyAutocompleteMatview.objects.filter(
        agency_autocomplete_id=agency.id, toptier_flag=is_toptier, toptier_agency_id=toptier_agency_id
    ).aexists():
        return True
    return await Agency.objects.filter(
        id=agency.id, toptier_flag=is_toptier, toptier_agency_id=toptier_agency_id
    ).aexists()


async def _validate_agencies_exist(filters: LeafFilters) -> None:
    """Confirm every selected agency is a real agency selection as returned by lookup_agencies."""
    invalid = []
    for field in ("selectedAwardingAgencies", "selectedFundingAgencies"):
        for agency in getattr(filters, field).values():
            if not await _agency_exists(agency):
                invalid.append(agency.subtier_agency.name if agency.subtier_agency else agency.toptier_agency.name)
    if invalid:
        raise AgencyNotRecognizedError(
            f"Unable to filter. These agencies could not be verified: {', '.join(invalid)}.",
            model_detail=(
                f"Unresolvable selected agencies: {invalid}. Use the agency entries exactly as returned by "
                "lookup_agencies (same id, agencyType, and toptier_agency)."
            ),
            instructions=f"{LOOKUP_OBJECT_INSTRUCTIONS} {FINAL_TOOL_RETRY_INSTRUCTIONS}",
        )


async def _validate_recipients_exist(filters: LeafFilters) -> None:
    """Confirm every selected recipient name is resolvable via lookup_recipient."""
    invalid = []
    for name in filters.selectedRecipients:
        result = await lookup_recipient_tool.function(query=name)
        found = {n.upper() for n in result.results.get("selectedRecipients", [])}
        if name.upper() not in found:
            invalid.append(name)
    if invalid:
        raise RecipientNotRecognizedError(
            f"Unable to filter. These recipients could not be verified: {', '.join(invalid)}. "
            "Call lookup_recipient for each and choose one of the returned recipient names.",
            model_detail=f"Unresolvable selected recipients: {invalid}",
            instructions=(
                "Call lookup_recipient for each unresolved name and use one of the returned recipient names exactly. "
                f"{FINAL_TOOL_RETRY_INSTRUCTIONS}"
            ),
        )


async def _validate_award_ids_exist(filters: LeafFilters) -> None:
    """Confirm every selected award ID is resolvable via lookup_award, and replace each with the
    PIID/FAIN/URI the search award ID filter actually matches (a generated_unique_award_id matches nothing)."""
    if not filters.selectedAwardIDs:
        return

    invalid = []
    canonical = []
    for award_id in filters.selectedAwardIDs:
        try:
            lookup = await lookup_award_tool.function(query=award_id)
        except AwardNotRecognizedError:
            invalid.append(award_id)
            continue
        resolved = lookup.results.get("award_id") or award_id
        if resolved not in canonical:
            canonical.append(resolved)
    filters.selectedAwardIDs = canonical
    if invalid:
        raise AwardNotRecognizedError(
            f"Unable to filter. These award IDs could not be verified: {', '.join(invalid)}. "
            "Call lookup_award for each and confirm it exists before retrying.",
            model_detail=(
                f"Unresolvable selected award IDs: {invalid}. These may be recipient identifiers (UEI, DUNS) "
                "or names rather than award IDs -- call lookup_recipient with each and, if it matches, use "
                "selectedRecipients instead of selectedAwardIDs."
            ),
            instructions=FINAL_TOOL_RETRY_INSTRUCTIONS,
        )


async def _validate_def_codes_exist(filters: LeafFilters) -> None:
    # Safety net: defCode labels are converted to codes from the same DB rows, so this only fails if they change
    # between validation and here.
    if not filters.defCode:
        return

    valid_codes = await aget_valid_def_codes()
    invalid = [code for code in filters.defCode if code not in valid_codes]

    if invalid:
        raise DefcCodeNotRecognizedError(
            f"DEF code not found: {', '.join(invalid)}",
            model_detail=(
                f"Invalid DEF code(s): {invalid}. Only COVID-19 and Infrastructure DEF codes are supported. "
                "Use only the defCode labels listed in the field description."
            ),
            instructions=FINAL_TOOL_RETRY_INSTRUCTIONS,
        )


def _canonicalize_filter_set(filter_set: dict) -> None:
    """Put one dumped set of filters (the top level or a leaf of the expression) in the shape the website stores."""
    for field in ("keyword", "selectedAwardIDs"):
        if field in filter_set:
            filter_set[field] = {v: v for v in filter_set[field]}


def _leaf_filter_sets(node: dict | None) -> list[dict]:
    """The dumped filters of every leaf of a dumped expression."""
    if not node:
        return []
    if "filters" in node:
        return [node["filters"]]
    children = node["children"] if "children" in node else [node["child"]]
    return [leaf for child in children for leaf in _leaf_filter_sets(child)]


def _filter_request_from_filters(filters: Filters, search_id: str | None = None) -> dict:
    """Canonicalize an already-validated Filters instance into the persisted filter request shape."""
    filter_request = FilterRequest(filters=filters, smartAssistSearchId=search_id).model_dump(exclude_none=True)
    top_level = filter_request["filters"]
    for filter_set in (top_level, *_leaf_filter_sets(top_level.get("filterExpression"))):
        _canonicalize_filter_set(filter_set)

    return filter_request


def build_filter_request(filter_input: dict) -> dict:
    """
    Validate and canonicalize filter input before it is hashed or evaluated.

    ValidationError is intentionally propagated so callers can preserve their
    own error handling while sharing one canonical filter representation.
    """
    filters = Filters(**filter_input)
    return _filter_request_from_filters(filters)


async def execute_filter(**kwargs) -> AIToolResult:
    logger.info(f"Starting execute_filter with {len(kwargs)} filter parameter(s)", extra={"filter_count": len(kwargs)})

    # Filters is configured with extra="forbid", so a stray smartAssistSearchId would fail validation.
    # Popping it first keeps Filters strict and moves the id to where it belongs.
    search_id = kwargs.pop("smartAssistSearchId", None)

    try:
        # Validating and dumping the filters use the synchronous ORM, so keep both off the event loop.
        # The llm context makes code-valued filters (e.g. defCode, setAside) accept labels only.
        filters = await sync_to_async(Filters.model_validate)(kwargs, context=LLM_INPUT_CONTEXT)
    except ValidationError as exc:
        fields = {error["loc"][0] if error["loc"] else None for error in exc.errors()}
        model_detail = str(exc)
        instructions = FINAL_TOOL_RETRY_INSTRUCTIONS
        if fields & LOOKUP_OBJECT_FIELDS:
            instructions = f"{LOOKUP_OBJECT_INSTRUCTIONS} {instructions}"
        if "filterExpression" in fields:
            instructions = f"{EXPRESSION_INSTRUCTIONS} {instructions}"
        if len(fields) == 1 and (field := next(iter(fields))) in _SINGLE_FIELD_ERRORS:
            raise _SINGLE_FIELD_ERRORS[field](
                _build_user_message(field, kwargs), model_detail=model_detail, instructions=instructions
            ) from exc
        raise FilterValidationError(GENERIC_USER_MESSAGE, model_detail=model_detail, instructions=instructions) from exc

    # The top-level filters and every leaf of the expression hold the same kinds of selections
    for filter_set in (filters, *iter_expression_leaves(filters.filterExpression)):
        await _validate_def_codes_exist(filter_set)
        await _validate_agencies_exist(filter_set)
        await _validate_recipients_exist(filter_set)
        await _validate_award_ids_exist(filter_set)

    filter_request = await sync_to_async(_filter_request_from_filters)(filters, search_id)

    logger.debug(f"Filter validation successful: {list(kwargs.keys())}")

    filter_json = json.dumps(filter_request, sort_keys=True)
    hash_key = create_hash(filter_json.encode("utf-8"))
    logger.info(f"Generated filter hash: {hash_key}", extra={"hash": hash_key, "filter_keys": list(kwargs.keys())})

    try:
        await FilterHash.objects.aget(hash=hash_key)
        logger.info(f"Filter hash already exists in database: {hash_key}", extra={"hash": hash_key, "is_new": False})
    except FilterHash.DoesNotExist:
        logger.info(f"Filter hash not found, creating new entry: {hash_key}", extra={"hash": hash_key, "is_new": True})
        try:
            fh = FilterHash(hash=hash_key, filter=filter_request)
            await fh.asave()
            logger.info(f"Successfully saved new filter hash: {hash_key}", extra={"hash": hash_key})
        except Exception as e:
            raise ToolUseRuntimeError(
                "There was an error saving the search filters. Please try again.",
                model_detail=f"There was an error saving the filter hash: {e}",
                instructions="Call execute_filter again with the same input.",
            ) from e

    logger.info(f"Execute filter completed successfully: hash={hash_key}", extra={"hash": hash_key})
    return AIToolResult(results={"hash": hash_key})


execute_filter_tool = AITool(
    function=execute_filter,
    logging=lambda _: "Selecting filters",
    description=AIToolDescription(
        name="execute_filter",
        description="""
            This tool selects filters for a USAspending advanced search.
            Use multiple filters if necessary to filter the results to the user's intent.
            Filters are combined with an AND operator.
            Awards will only appear if they meet all of the filter conditions.
            To search a topic in several ways at once (a NAICS code, a PSC code, an assistance listing, a keyword),
            or for alternatives ("or") and exclusions ("not"), combine sets of filters with filterExpression.
        """,
        input_schema=ExecuteFilterInput.tool_input_schema(),
    ),
)
