"""
Build the "further reading" suggestions shown after a Smart Assist search completes.

Suggestions are derived from the final, validated filters, so they only include entities that ended up in the search.
They are returned as identifiers, never URLs: the frontend owns routing and builds each link from these details.
"""

import logging
from typing import Any

from usaspending_api.accounts.models import FederalAccount
from usaspending_api.recipient.models import RecipientProfile, StateData
from usaspending_api.references.models import Definition, FilterHash

logger = logging.getLogger(__name__)

MAX_GLOSSARY_TERMS = 3

# Glossary slugs (see references.Definition) for the filters that were used in a search, in the order they are
# suggested. A slug is only suggested if it exists in the glossary, so an entry here that doesn't match a term is
# skipped rather than producing a broken link.
GLOSSARY_SLUGS_BY_FILTER = {
    "selectedAwardingAgencies": "awarding-agency",
    "selectedFundingAgencies": "funding-agency",
    "awardType": "award-type",
    "selectedAwardIDs": "award-id",
    "awardAmounts": "award-amount",
    "selectedCFDA": "assistance-listings-cfda-program",
    "naicsCodes": "north-american-industry-classification-system-naics-code",
    "pscCodes": "product-and-service-code-psc",
    "defCode": "disaster-emergency-fund-code-defc",
    "tasCodes": "treasury-account-symbol-tas",
}


def _is_used(filters: dict[str, Any], field: str) -> bool:
    value = filters.get(field)
    if isinstance(value, dict) and ("require" in value or "exclude" in value):
        return bool(value.get("require") or value.get("exclude"))
    return bool(value)


async def _states(filters: dict[str, Any]) -> list[dict[str, str]]:
    codes = []
    for location in (filters.get("selectedLocations") or {}).values():
        location_filter = location.get("filter") or {}
        state = location_filter.get("state")
        if state and location_filter.get("country", "USA") == "USA" and state not in codes:
            codes.append(state)

    states = []
    for code in codes:
        row = await StateData.objects.filter(code=code).order_by("-year").values("code", "name", "fips").afirst()
        if row:
            states.append({"code": row["code"], "name": row["name"], "fips": row["fips"]})
    return states


def _agencies(filters: dict[str, Any]) -> list[dict[str, str]]:
    agencies: dict[str, dict[str, str]] = {}
    for field in ("selectedAwardingAgencies", "selectedFundingAgencies"):
        for agency in (filters.get(field) or {}).values():
            toptier = agency.get("toptier_agency") or {}
            toptier_code = toptier.get("toptier_code")
            if toptier_code and toptier_code not in agencies:
                agencies[toptier_code] = {
                    "toptier_code": toptier_code,
                    "name": toptier.get("name"),
                    "abbreviation": toptier.get("abbreviation") or None,
                }
    return list(agencies.values())


async def _recipients(filters: dict[str, Any]) -> list[dict[str, str]]:
    recipients: dict[str, dict[str, str]] = {}
    for name in filters.get("selectedRecipients") or []:
        profile = (
            await RecipientProfile.objects.filter(recipient_name__iexact=name, recipient_hash__isnull=False)
            .order_by("-last_12_months")
            .values("recipient_hash", "recipient_level", "recipient_name")
            .afirst()
        )
        # A recipient without a profile has no page to link to.
        if profile:
            key = f"{profile['recipient_hash']}-{profile['recipient_level']}"
            recipients.setdefault(
                key,
                {
                    "name": profile["recipient_name"],
                    "recipient_hash": str(profile["recipient_hash"]),
                    "recipient_level": profile["recipient_level"],
                },
            )
    return list(recipients.values())


async def _federal_accounts(filters: dict[str, Any]) -> list[dict[str, str]]:
    # TAS paths are [agency, federal account code, TAS rendering label]; only paths with a federal account count.
    codes = []
    for path in (filters.get("tasCodes") or {}).get("require") or []:
        if len(path) >= 2 and path[1] not in codes:
            codes.append(path[1])

    accounts = []
    for code in codes:
        row = await FederalAccount.objects.filter(federal_account_code=code).values("account_title").afirst()
        if row:
            accounts.append({"account_code": code, "name": row["account_title"]})
    return accounts


async def _glossary_terms(filters: dict[str, Any]) -> list[dict[str, str]]:
    slugs = [slug for field, slug in GLOSSARY_SLUGS_BY_FILTER.items() if _is_used(filters, field)]
    if not slugs:
        return []

    terms_by_slug = {
        slug: term async for slug, term in Definition.objects.filter(slug__in=slugs).values_list("slug", "term")
    }
    return [{"slug": slug, "term": terms_by_slug[slug]} for slug in slugs if slug in terms_by_slug][:MAX_GLOSSARY_TERMS]


async def build_further_reading(filter_hash: str) -> dict[str, list[dict[str, str]]]:
    """Suggested further reading for the filters stored under a hash.

    Returns a dict with any of the keys "states", "agencies", "recipients", "federal_accounts" and "glossary_terms",
    each a list of identifiers the frontend builds a link from. Groups with nothing to suggest are left out, so the
    result is empty when there is nothing to suggest. Never raises: a failure here must not fail the search.
    """
    try:
        filter_hash_row = await FilterHash.objects.aget(hash=filter_hash)
        filters = (filter_hash_row.filter or {}).get("filters") or {}

        further_reading = {
            "states": await _states(filters),
            "agencies": _agencies(filters),
            "recipients": await _recipients(filters),
            "federal_accounts": await _federal_accounts(filters),
            "glossary_terms": await _glossary_terms(filters),
        }
        return {key: value for key, value in further_reading.items() if value}
    except Exception:
        logger.exception("Unable to build further reading", extra={"hash": filter_hash})
        return {}
