import re
from functools import reduce
from operator import or_

from django.contrib.postgres.search import TrigramSimilarity, TrigramStrictWordSimilarity
from django.db.models import Case, Count, Expression, FloatField, Q, QuerySet, Value, When
from django.db.models.functions import Greatest
from django.db.models.lookups import GreaterThanOrEqual

WORD_SIMILARITY_MIN_SCORE = 0.6
# A passage that mentions the query is weaker evidence than a title or name that does, so the title still ranks first
WORD_ONLY_FIELD_WEIGHT = 0.8
TEXT_MATCH_MIN_SCORE = WORD_SIMILARITY_MIN_SCORE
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


def vector_similarity(vector_distance: Expression) -> Expression:
    """How close an embedding is to the query's, from 0 to 1. A far embedding takes nothing off the hybrid score, so a
    row the text matched is not dropped by the minimum score because of its embedding."""
    return Greatest(1.0 - vector_distance, Value(0.0), output_field=FloatField())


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
    word_only_text_fields: tuple[str, ...] = (),
) -> Expression:
    """The best text match of a query among the fields of a row.

    whole_text_fields are short values (codes, abbreviations) that are compared to the whole query. The query may name
    something inside a descriptive_text_field (a description, title, or name), so those are also compared by word,
    leaving out the generic_words. A query of only generic words is compared by trigram similarity alone.

    word_only_text_fields are long passages (like objectives) that are compared by word alone. A short query has a
    whole-text trigram similarity near zero against a passage, which is only noise. A match there counts for
    WORD_ONLY_FIELD_WEIGHT of the same match in a descriptive field.
    """
    word_query = " ".join(word for word in query_words(query) if word not in generic_words)
    return Greatest(
        *(TrigramSimilarity(field_name, query) for field_name in (*whole_text_fields, *descriptive_text_fields)),
        *(word_similarity(field_name, word_query) for field_name in descriptive_text_fields if word_query),
        *(
            word_similarity(field_name, word_query) * Value(WORD_ONLY_FIELD_WEIGHT, output_field=FloatField())
            for field_name in word_only_text_fields
            if word_query
        ),
    )
