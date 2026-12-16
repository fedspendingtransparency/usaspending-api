from unittest.mock import patch

import pytest
from django.db.utils import IntegrityError
from model_bakery import baker

from usaspending_api import settings
from usaspending_api.references.management.commands.load_glossary import load_glossary
from usaspending_api.references.models import Definition


@pytest.mark.django_db
def test_glossary_load():
    """
    Ensure definition guide data can can be loaded from source file
    """
    test_data_path = str(settings.APP_DIR / "data" / "testing_data" / "USAspendingGlossary.xlsx")
    Definition.objects.all().delete()

    assert Definition.objects.count() == 0
    load_glossary(path=test_data_path, append=False)
    rows = Definition.objects.count()

    # Verify that loaded definitions have a mix of nulls and non-nulls in nullable fields
    assert rows == 2
    assert 0 < Definition.objects.filter(resources__isnull=True).count() < rows

    # Re-loading with append=False should succeed and load the same rows
    load_glossary(path=test_data_path, append=False)
    assert Definition.objects.count() == rows

    # Trying to append the same rows should throw integrity errors
    with pytest.raises(IntegrityError):
        load_glossary(path=test_data_path, append=True)


@pytest.mark.django_db
def test_glossary_load_rolls_back_on_failure():
    """A failure part way through the load must leave the existing definitions untouched"""

    test_data_path = str(settings.APP_DIR / "data" / "testing_data" / "USAspendingGlossary.xlsx")
    baker.make(Definition, term="Existing term", slug="existing-term")

    original_save = Definition.save
    call_count = {"n": 0}

    def save_that_fails_on_second_row(self, *args, **kwargs):
        call_count["n"] += 1
        if call_count["n"] == 2:
            raise RuntimeError("simulated failure")
        return original_save(self, *args, **kwargs)

    with patch.object(Definition, "save", save_that_fails_on_second_row):
        with pytest.raises(RuntimeError, match="simulated failure"):
            load_glossary(path=test_data_path, append=False)

    assert list(Definition.objects.values_list("term", flat=True)) == ["Existing term"]
