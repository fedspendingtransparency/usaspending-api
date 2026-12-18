import re
from functools import reduce
from operator import or_

from django.contrib.postgres.search import TrigramSimilarity, TrigramStrictWordSimilarity
from django.db.models import Case, Count, Expression, FloatField, Q, QuerySet, Value, When
from django.db.models.functions import Greatest
from django.db.models.lookups import GreaterThanOrEqual

# Trigram similarity compares the whole query to the whole field, so one keyword scores low against a description that
# is mostly other words ("guns" against "GUNS, OVER 125MM THROUGH 150MM" scores 0.18). Strict word similarity compares
# the query to the best matching run of whole words in the field, so the same keyword scores 1.0, and a misspelling of
# it (e.g. "torpedos" against "TORPEDO") still scores about 0.7. Text with nothing in common lands around 0.25, and a
# field that shares only one word of a two word query ("chemical weapons" against "CHEMICALS AND CHEMICAL PRODUCTS")
# lands around 0.53, which is not a match for the whole query. Scores under this minimum count as no match instead of
# lifting the hybrid score of a row that has no real match, while a misspelled keyword (about 0.65 to 0.7) still counts.
WORD_SIMILARITY_MIN_SCORE = 0.6

# A word found in many rows says little about what a row is about: "assistance" is in 9% of the assistance listing
# titles and "program" in 28%, while "torpedo", "vaccine" and "immigration" are each in well under 1%. A query that is
# expanded into variations (e.g. "visa assistance") matches every title containing such a word, which lifted unrelated
# rows above the real match. A word that is in at least this share of a table's rows, and in at least
# GENERIC_WORD_MIN_ROWS of them (so a table too small to judge by has no generic words), is left out of the word match.
GENERIC_WORD_MIN_SHARE = 0.06
GENERIC_WORD_MIN_ROWS = 25


def query_words(query: str) -> list[str]:
    """The lowercase words of a query, without punctuation or single characters."""
    return [word for word in re.findall(r"[a-z0-9]+", query.lower()) if len(word) > 1]


async def find_generic_words(queryset: QuerySet, field_names: tuple[str, ...], queries: list[str]) -> frozenset[str]:
    """The words of the queries that are too common in the rows to help tell them apart.

    The count is made by the database in a single query, as the share of the rows that have the word, as a whole word,
    in any of the fields.
    """
    words = sorted({word for query in queries for word in query_words(query)})
    if not words:
        return frozenset()
    counts = {
        f"word_{index}": Count(
            "pk", filter=reduce(or_, (Q(**{f"{field}__iregex": rf"\y{word}\y"}) for field in field_names))
        )
        for index, word in enumerate(words)
    }
    totals = await queryset.aaggregate(total=Count("pk"), **counts)
    return frozenset(
        word
        for index, word in enumerate(words)
        if totals[f"word_{index}"] >= GENERIC_WORD_MIN_ROWS
        and totals[f"word_{index}"] >= GENERIC_WORD_MIN_SHARE * totals["total"]
    )


def word_similarity(field_name: str, query: str) -> Expression:
    """How well the query matches the best run of whole words in the field, or 0 when it matches only weakly."""
    score = TrigramStrictWordSimilarity(query, field_name)
    return Case(
        When(GreaterThanOrEqual(score, Value(WORD_SIMILARITY_MIN_SCORE)), then=score),
        default=Value(0.0),
        output_field=FloatField(),
    )


def text_similarity(
    query: str,
    whole_text_fields: tuple[str, ...],
    descriptive_text_fields: tuple[str, ...],
    generic_words: frozenset[str] = frozenset(),
) -> Expression:
    """The best text match of a query among the fields of a row.

    whole_text_fields are short values (codes, abbreviations) that are compared to the whole query. The query may name
    something inside a descriptive_text_field (a description, title, or name), so those are also compared by word,
    leaving out the generic_words. A query of only generic words is compared by trigram similarity alone.
    """
    word_query = " ".join(word for word in query_words(query) if word not in generic_words)
    return Greatest(
        *(TrigramSimilarity(field_name, query) for field_name in (*whole_text_fields, *descriptive_text_fields)),
        *(word_similarity(field_name, word_query) for field_name in descriptive_text_fields if word_query),
    )
