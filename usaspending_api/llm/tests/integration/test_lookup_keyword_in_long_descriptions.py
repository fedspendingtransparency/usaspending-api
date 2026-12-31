"""
A short keyword has to be found inside a longer description. Trigram similarity compares the whole query to the whole
field, so "guns" scores 0.18 against "GUNS, OVER 125MM THROUGH 150MM" and the row was dropped by the minimum hybrid
score (see eval case 100). These tests give every row the same, modest semantic similarity to the query, so the text
score is what decides whether a row is returned.
"""

import dataclasses
import math
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from asgiref.sync import sync_to_async
from model_bakery import baker

from usaspending_api.llm.tools.exceptions import AssistanceListingNotRecognizedError, PscCodeNotRecognizedError
from usaspending_api.llm.tools.helpers import text_similarity
from usaspending_api.llm.tools.helpers.text_similarity import find_generic_words
from usaspending_api.llm.tools.lookup_agency import AgencyLookupTool
from usaspending_api.llm.tools.lookup_code import CODE_TYPE_CONFIGS, MAX_OBJECTIVES_LENGTH, CodeLookupTool
from usaspending_api.references.models import ToptierAgency
from usaspending_api.references.models.agency import Agency
from usaspending_api.references.models.cfda import Cfda
from usaspending_api.references.models.psc import PSC

pytestmark = pytest.mark.django_db(transaction=True)

SAVE_NO_EMBED = {"auto_generate_embedding": False}
# With the query's own vector at index 0, a row with this cosine similarity to it adds 0.5 * 0.4 = 0.2 to the hybrid
# score. That is under SEMANTIC_MIN_SCORE (0.3) on its own, so only a text match can bring a row into the results.
MODEST_SIMILARITY = 0.4
# A cosine distance of 1.0, past the 0.75 cutoff for a row's embedding to count as near the query's
FAR_SIMILARITY = 0.0

# Real PSC descriptions (a few of the 12 codes eval case 100 expects, and the rest of the guns), plus unrelated codes
PSC_DESCRIPTIONS = {
    "1005": "GUNS, THROUGH 30MM",
    "1010": "GUNS, OVER 30MM UP TO 75MM",
    "1015": "GUNS, 75MM THROUGH 125MM",
    "1020": "GUNS, OVER 125MM THROUGH 150MM",
    "1025": "GUNS, OVER 150MM THROUGH 200MM",
    "1030": "GUNS, OVER 200MM THROUGH 300MM",
    "1035": "GUNS, OVER 300MM",
    "1040": "CHEMICAL WEAPONS AND EQUIPMENT",
    "1045": "LAUNCHERS, TORPEDO AND DEPTH CHARGE",
    "1355": "TORPEDOS AND COMPONENTS, INERT",
    "1356": "TORPEDOS AND COMPONENTS, EXPLOSIVE",
    "4921": "TORPEDO MAINTENANCE, REPAIR, AND CHECKOUT SPECIALIZED EQUIPMENT",
    "68": "CHEMICALS AND CHEMICAL PRODUCTS",
    "2820": "STEAM ENGINES, RECIPROCATING; AND COMPONENTS",
    "7010": "INFORMATION TECHNOLOGY EQUIPMENT SYSTEM CONFIGURATION",
}
ALL_GUNS = {"1005", "1010", "1015", "1020", "1025", "1030", "1035"}
ALL_TORPEDOS = {"1045", "1355", "1356", "4921"}

CFDA_VACCINE_TITLE = "Research, Monitoring and Outcomes Definitions for Vaccine Safety"


def _query_vector(dimensions: int) -> list[float]:
    vector = [0.0] * dimensions
    vector[0] = 1.0
    return vector


def _vector_with_similarity(dimensions: int, similarity: float) -> list[float]:
    """A vector whose cosine similarity to the query vector (1.0 at index 0) is the similarity given."""
    vector = [0.0] * dimensions
    vector[0] = similarity
    vector[1] = math.sqrt(1 - similarity**2)
    return vector


async def _make_with_embedding(model, similarity=MODEST_SIMILARITY, **fields):
    obj = await sync_to_async(baker.make)(model, _save_kwargs=SAVE_NO_EMBED, **fields)
    obj.embedding = _vector_with_similarity(getattr(model, "embedding_dimensions", 256), similarity)
    await sync_to_async(obj.save)(**SAVE_NO_EMBED)
    return obj


async def _make_psc_codes() -> None:
    for code, description in PSC_DESCRIPTIONS.items():
        await _make_with_embedding(PSC, code=code, description=description, length=len(code))


def _tree_nodes(result) -> dict[str, dict]:
    def walk(nodes):
        for node in nodes:
            yield node
            yield from walk(node.get("children", []))

    return {node["code"]: node for node in walk(result.results["tree"])}


def _matched_codes(result) -> set[str]:
    return {code for code, node in _tree_nodes(result).items() if node["matched"]}


@pytest.fixture
def mock_code_embeddings():
    with (
        patch("usaspending_api.llm.tools.lookup_code.EmbeddingGenerator") as mock_cls,
        patch("usaspending_api.llm.tools.lookup_code.AIModel.objects.aget", new_callable=AsyncMock) as mock_aget,
        patch("usaspending_api.llm.tools.lookup_code.expand_query", new_callable=AsyncMock) as mock_expand,
    ):
        mock_aget.return_value = MagicMock()
        mock_expand.side_effect = lambda query, model, query_fanout: [query]
        mock_instance = MagicMock()
        mock_instance.agenerate_embedding = AsyncMock(side_effect=lambda query: _query_vector(256))
        mock_cls.return_value = mock_instance
        yield mock_instance


@pytest.fixture
def mock_agency_embeddings():
    with (
        patch("usaspending_api.llm.tools.lookup_agency.EmbeddingGenerator") as mock_cls,
        patch("usaspending_api.llm.tools.lookup_agency.AIModel.objects.aget", new_callable=AsyncMock) as mock_aget,
    ):
        mock_aget.return_value = MagicMock()
        mock_instance = MagicMock()
        mock_instance.agenerate_embedding = AsyncMock(return_value=_query_vector(256))
        mock_cls.return_value = mock_instance
        yield mock_instance


class TestKeywordInLongPscDescriptions:
    @pytest.mark.parametrize(
        "query, expected_codes",
        [
            # The three searches of eval case 100, which found only 6 of the 12 codes it expects
            ("guns", ALL_GUNS),
            ("torpedos", ALL_TORPEDOS),
            ("chemical weapons", {"1040"}),
            # The singular and a misspelling of the same keyword
            ("torpedo", ALL_TORPEDOS),
            ("torpedoe", ALL_TORPEDOS),
            ("chemical weapon", {"1040"}),
        ],
    )
    async def test_keyword_finds_the_codes_that_name_it(self, mock_code_embeddings, query, expected_codes):
        await _make_psc_codes()

        result = await CodeLookupTool().lookup_codes(query, "psc", query_fanout=None)

        assert expected_codes <= _matched_codes(result)

    async def test_keyword_does_not_return_codes_that_do_not_name_it(self, mock_code_embeddings):
        await _make_psc_codes()

        result = await CodeLookupTool().lookup_codes("torpedos", "psc", query_fanout=None)

        assert _matched_codes(result).isdisjoint({"1005", "1040", "2820", "7010"})

    async def test_a_code_sharing_one_word_of_the_query_is_not_lifted(self, mock_code_embeddings):
        await _make_psc_codes()

        result = await CodeLookupTool().lookup_codes("chemical weapons", "psc", query_fanout=None)
        nodes = _tree_nodes(result)

        # Sharing "chemical" scores about 0.53 as a word match, under the minimum, so the code keeps the modest score
        # that its trigram similarity gives it and is not lifted close to the code that names both words.
        assert nodes["1040"]["score"] >= 0.69
        assert nodes["68"]["score"] < 0.4

    @pytest.mark.parametrize("query", ["banana smoothie recipes", "xyzzy plugh"])
    async def test_unrelated_query_still_matches_nothing(self, mock_code_embeddings, query):
        await _make_psc_codes()

        with pytest.raises(PscCodeNotRecognizedError):
            await CodeLookupTool().lookup_codes(query, "psc", query_fanout=None)

    async def test_a_word_in_many_descriptions_is_limited_by_top_k(self, mock_code_embeddings):
        for index in range(30):
            await _make_with_embedding(PSC, code=f"9{index:03d}", description=f"SERVICES, TYPE {index}", length=4)

        result = await CodeLookupTool().lookup_codes("services", "psc", top_k=5, query_fanout=None)

        assert len(_matched_codes(result)) == 5


class TestKeywordInLongAssistanceListingTitles:
    @pytest.mark.parametrize("query", ["vaccine", "vacine"])
    async def test_keyword_and_misspelling_find_the_listing(self, mock_code_embeddings, query):
        mock_code_embeddings.agenerate_embedding.side_effect = lambda q: _query_vector(512)
        await _make_with_embedding(Cfda, program_number="93.344", program_title=CFDA_VACCINE_TITLE)
        await _make_with_embedding(
            Cfda, program_number="10.001", program_title="Agricultural Research Basic and Applied"
        )

        result = await CodeLookupTool().lookup_codes(query, "cfda", query_fanout=None)

        assert "93.344" in _matched_codes(result)
        assert "10.001" not in _matched_codes(result)

    async def test_unrelated_query_still_matches_nothing(self, mock_code_embeddings):
        mock_code_embeddings.agenerate_embedding.side_effect = lambda q: _query_vector(512)
        await _make_with_embedding(Cfda, program_number="93.344", program_title=CFDA_VACCINE_TITLE)

        with pytest.raises(AssistanceListingNotRecognizedError):
            await CodeLookupTool().lookup_codes("banana smoothie recipes", "cfda", query_fanout=None)


CONTINUUM_OF_CARE_OBJECTIVES = (
    "To promote community-wide commitment to the goal of ending homelessness; to provide funding for efforts by "
    "nonprofit providers, States, and local governments to quickly rehouse homeless individuals and families while "
    "minimizing the trauma and dislocation caused by homelessness."
)


async def _make_listings_with_objectives() -> None:
    await _make_with_embedding(
        Cfda,
        program_number="14.267",
        program_title="Continuum of Care Program",
        popular_name=None,
        objectives=CONTINUUM_OF_CARE_OBJECTIVES,
    )
    await _make_with_embedding(
        Cfda,
        program_number="10.001",
        program_title="Agricultural Research Basic and Applied",
        popular_name=None,
        objectives="To conduct research on crops, soils and the control of plant pests.",
    )
    await _make_with_embedding(
        Cfda,
        program_number="93.600",
        program_title="Head Start",
        popular_name="Head Start",
        objectives="To promote school readiness of children from low-income families.",
    )


class TestKeywordInAssistanceListingObjectives:
    @pytest.fixture(autouse=True)
    def vector_dimensions(self, mock_code_embeddings):
        mock_code_embeddings.agenerate_embedding.side_effect = lambda q: _query_vector(512)

    @pytest.mark.parametrize("query", ["homelessness", "homeless"])
    async def test_keyword_only_in_the_objectives_finds_the_listing(self, query):
        await _make_listings_with_objectives()

        result = await CodeLookupTool().lookup_codes(query, "cfda", query_fanout=None)

        assert _matched_codes(result) == {"14.267"}
        # A whole word match in the objectives is 0.8 of the text score, then 0.5 of that and the modest semantic part
        assert _tree_nodes(result)["14.267"]["score"] >= 0.6

    async def test_objectives_follow_the_title_in_the_description_but_not_in_the_filter_value(self):
        await _make_listings_with_objectives()

        result = await CodeLookupTool().lookup_codes("homelessness", "cfda", query_fanout=None)

        node = _tree_nodes(result)["14.267"]
        assert node["description"] == f"Continuum of Care Program. Objectives: {CONTINUUM_OF_CARE_OBJECTIVES}"
        assert node["filter_value"]["program_title"] == "Continuum of Care Program"

    async def test_long_objectives_are_cut_at_a_word(self):
        await _make_with_embedding(
            Cfda,
            program_number="14.267",
            program_title="Continuum of Care Program",
            popular_name=None,
            objectives="homelessness " * 100,
        )

        result = await CodeLookupTool().lookup_codes("homelessness", "cfda", query_fanout=None)

        description = _tree_nodes(result)["14.267"]["description"]
        assert description.endswith("homelessness...")
        assert len(description) <= len("Continuum of Care Program. Objectives: ") + MAX_OBJECTIVES_LENGTH + 3

    async def test_listing_is_not_found_by_its_objectives_without_the_word_only_field(self, monkeypatch):
        await _make_listings_with_objectives()
        config = dataclasses.replace(CODE_TYPE_CONFIGS["cfda"], word_only_text_fields=())
        monkeypatch.setitem(CODE_TYPE_CONFIGS, "cfda", config)

        with pytest.raises(AssistanceListingNotRecognizedError):
            await CodeLookupTool().lookup_codes("homelessness", "cfda", query_fanout=None)

    async def test_keyword_in_the_title_still_finds_the_listing(self):
        await _make_listings_with_objectives()

        result = await CodeLookupTool().lookup_codes("head start", "cfda", query_fanout=None)

        assert _matched_codes(result) == {"93.600"}

    async def test_listing_named_by_the_keyword_outranks_one_that_only_mentions_it_in_its_objectives(self):
        await _make_with_embedding(
            Cfda,
            program_number="93.600",
            program_title="Head Start",
            popular_name=None,
            objectives="To prepare children for school.",
        )
        await _make_with_embedding(
            Cfda,
            program_number="93.356",
            program_title="Disaster Recovery Grants",
            popular_name=None,
            objectives="To rebuild facilities that were damaged, such as Head Start centers.",
        )

        result = await CodeLookupTool().lookup_codes("head start", "cfda", query_fanout=None)
        nodes = _tree_nodes(result)

        assert _matched_codes(result) == {"93.600", "93.356"}
        assert nodes["93.600"]["score"] > nodes["93.356"]["score"]

    async def test_unrelated_query_still_matches_nothing(self):
        await _make_listings_with_objectives()

        with pytest.raises(AssistanceListingNotRecognizedError):
            await CodeLookupTool().lookup_codes("banana smoothie recipes", "cfda", query_fanout=None)

    async def test_a_listing_without_objectives_is_still_found_by_its_title(self):
        await _make_with_embedding(
            Cfda, program_number="93.344", program_title=CFDA_VACCINE_TITLE, popular_name=None, objectives=None
        )

        result = await CodeLookupTool().lookup_codes("vaccine", "cfda", query_fanout=None)

        assert _matched_codes(result) == {"93.344"}

    async def test_a_word_in_many_objectives_is_generic_even_when_titles_do_not_have_it(self):
        listings = baker.prepare(Cfda, _quantity=100, popular_name=None)
        for index, listing in enumerate(listings):
            listing.program_number = f"97.{index:03d}"
            listing.program_title = f"Program Title {index}"
            listing.objectives = "To support communities" if index < 30 else "To support soil practices"
        await Cfda.objects.abulk_create(listings)

        by_title = await find_generic_words(Cfda.objects.all(), ("program_title",), ["communities"])
        by_title_and_objectives = await find_generic_words(
            Cfda.objects.all(), ("program_title", "objectives"), ["communities"]
        )

        assert by_title == frozenset()
        assert by_title_and_objectives == {"communities"}


async def _make_assistance_listings() -> None:
    """A table big enough for a word's share of the rows to mean something: 30 of the 100 titles end in "Assistance"."""
    vector = _vector_with_similarity(Cfda.embedding_dimensions, MODEST_SIMILARITY)
    titles = [f"{topic} Assistance" for topic in ("Crime Victim", "Foreign Language", "Veterans Information")]
    titles += [f"Neighborhood Assistance {index}" for index in range(27)]
    titles += [f"Soil Conservation Practice {index}" for index in range(69)]
    titles.append("Research, Monitoring and Outcomes Definitions for Vaccine Safety")
    listings = baker.prepare(Cfda, _quantity=len(titles), popular_name=None)
    for index, (listing, title) in enumerate(zip(listings, titles, strict=True)):
        listing.program_number = f"99.{index:03d}"
        listing.program_title = title
        listing.embedding = vector
    await Cfda.objects.abulk_create(listings)


class TestGenericWordsDoNotLiftUnrelatedRows:
    """A query is expanded into variations (e.g. "visa assistance" for "immigration services"). A word that is in many
    of the rows, like "assistance", used to match all of them by word and lift them above the real match."""

    async def test_words_in_many_rows_are_found_and_rare_words_are_not(self):
        await _make_assistance_listings()

        generic = await find_generic_words(
            Cfda.objects.all(), ("program_title",), ["visa assistance", "vaccine safety"]
        )

        assert generic == {"assistance"}

    async def test_a_table_too_small_to_judge_has_no_generic_words(self):
        for index in range(10):
            await _make_with_embedding(
                Cfda, program_number=f"98.{index:03d}", program_title=f"Neighborhood Assistance {index}"
            )

        generic = await find_generic_words(Cfda.objects.all(), ("program_title",), ["assistance"])

        assert generic == frozenset()

    async def test_a_generic_word_in_a_variation_does_not_lift_the_rows_that_have_it(
        self, mock_code_embeddings, monkeypatch
    ):
        mock_code_embeddings.agenerate_embedding.side_effect = lambda q: _query_vector(512)
        await _make_assistance_listings()

        result = await CodeLookupTool().lookup_codes("visa assistance", "cfda", query_fanout=None)
        score_without_word_match = _tree_nodes(result)["99.000"]["score"]

        # With no word counted as generic, the same row is matched by word and lifted
        monkeypatch.setattr(text_similarity, "GENERIC_WORD_MIN_ROWS", 10**9)
        result = await CodeLookupTool().lookup_codes("visa assistance", "cfda", query_fanout=None)
        score_with_word_match = _tree_nodes(result)["99.000"]["score"]

        assert score_without_word_match < 0.45
        assert score_with_word_match >= 0.5

    async def test_a_query_of_only_generic_words_is_scored_by_trigram_similarity_alone(self, mock_code_embeddings):
        mock_code_embeddings.agenerate_embedding.side_effect = lambda q: _query_vector(512)
        await _make_assistance_listings()

        result = await CodeLookupTool().lookup_codes("assistance", "cfda", query_fanout=None)

        # A whole word match would score 1.0, which is 0.7 in the hybrid score with the modest semantic similarity. Left
        # to its trigram similarity a row scores lower than that, or is not returned at all.
        row = _tree_nodes(result).get("99.003")
        assert row is None or row["score"] < 0.6

    async def test_a_rare_keyword_is_still_found_in_a_large_table(self, mock_code_embeddings):
        mock_code_embeddings.agenerate_embedding.side_effect = lambda q: _query_vector(512)
        await _make_assistance_listings()

        result = await CodeLookupTool().lookup_codes("vaccine", "cfda", query_fanout=None)

        assert "99.099" in _matched_codes(result)
        assert _tree_nodes(result)["99.099"]["score"] >= 0.7


class TestKeywordInLongAgencyNames:
    async def test_agency_naming_the_keyword_outranks_one_that_only_shares_trigrams(self, mock_agency_embeddings):
        # "Prepared Services Office" shares more trigrams with "preparedness" (0.28) than the long name that actually
        # contains the word does (0.21), which ranked it first before words were compared.
        for code, name, abbreviation in [
            ("901", "Prepared Services Office", "PSO"),
            ("902", "Office of the Assistant Secretary for Preparedness and Response", "ASPR"),
        ]:
            toptier = await _make_with_embedding(ToptierAgency, toptier_code=code, name=name, abbreviation=abbreviation)
            await sync_to_async(baker.make)(Agency, toptier_agency=toptier, subtier_agency=None, toptier_flag=True)

        result = await AgencyLookupTool().lookup_agencies("preparedness")

        codes = [entry["toptier_agency"]["toptier_code"] for entry in result.results.values()]
        assert codes[0] == "902"


class TestTextMatchIsNotCutOffByTheVector:
    """A row whose embedding is far from the query's (here, past the 0.75 cosine distance cutoff) is still returned
    when the text matches it, and is not returned when it does not."""

    async def test_keyword_in_a_description_is_found_when_the_embedding_is_far(self, mock_code_embeddings):
        await _make_with_embedding(
            PSC, similarity=FAR_SIMILARITY, code="1355", description="TORPEDOS AND COMPONENTS, INERT", length=4
        )
        await _make_with_embedding(
            PSC,
            similarity=FAR_SIMILARITY,
            code="7010",
            description="INFORMATION TECHNOLOGY EQUIPMENT SYSTEM CONFIGURATION",
            length=4,
        )

        result = await CodeLookupTool().lookup_codes("torpedos", "psc", query_fanout=None)

        assert _matched_codes(result) == {"1355"}
        assert _tree_nodes(result)["1355"]["score"] >= 0.3

    async def test_far_embedding_with_no_text_match_is_not_returned(self, mock_code_embeddings):
        await _make_with_embedding(
            PSC, similarity=FAR_SIMILARITY, code="7010", description="INFORMATION TECHNOLOGY EQUIPMENT", length=4
        )

        with pytest.raises(PscCodeNotRecognizedError):
            await CodeLookupTool().lookup_codes("torpedos", "psc", query_fanout=None)

    async def test_agency_naming_the_keyword_is_found_when_the_embedding_is_far(self, mock_agency_embeddings):
        toptier = await _make_with_embedding(
            ToptierAgency,
            similarity=FAR_SIMILARITY,
            toptier_code="902",
            name="Office of the Assistant Secretary for Preparedness and Response",
            abbreviation="ASPR",
        )
        await sync_to_async(baker.make)(Agency, toptier_agency=toptier, subtier_agency=None, toptier_flag=True)

        result = await AgencyLookupTool().lookup_agencies("preparedness")

        assert [entry["toptier_agency"]["toptier_code"] for entry in result.results.values()] == ["902"]
