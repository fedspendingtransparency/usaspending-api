import os
import tempfile

import pytest

from usaspending_api.common.retrieve_file_from_uri import RetrieveFileFromUri

# Example.com exists for this very purpose.  I don't know about its uptime or
# anything.  If downtime proves to be an issue, we can switch to something else.
URL = "http://example.com/"
SMALL_FILE_URL = "https://github.com/fedspendingtransparency/usaspending-api/blob/dev/README.md"


def test_retrieve_from_file():
    with RetrieveFileFromUri(__file__).get_file_object() as f:
        c = f.read()
        assert type(c) is bytes
        assert len(c) > 0

    with RetrieveFileFromUri(__file__).get_file_object(True) as f:
        c = f.read()
        assert type(c) is str
        assert len(c) > 0


def test_retrieve_from_http():
    with RetrieveFileFromUri(URL).get_file_object() as f:
        c = f.read()
        assert type(c) is bytes
        assert len(c) > 0

    with RetrieveFileFromUri(URL).get_file_object(True) as f:
        c = f.read()
        assert type(c) is str
        assert len(c) > 0


@pytest.mark.skip
def test_retrieve_from_s3():
    # Can't currently think of a good way to test this.  We'd need a public,
    # always available S3 file.
    with RetrieveFileFromUri("s3://whatever/file.txt").get_file_object(True):
        pass


def test_file_copy(temp_file_path):
    RetrieveFileFromUri(__file__).copy(temp_file_path)

    with RetrieveFileFromUri(__file__).get_file_object(True) as f:
        c1 = f.read()

    with open(__file__) as f:
        c2 = f.read()

    assert c1 == c2


def test_http_copy(temp_file_path):
    RetrieveFileFromUri(URL).copy(temp_file_path)

    with RetrieveFileFromUri(__file__).get_file_object(True) as f:
        c = f.read()
        assert type(c) is str
        assert len(c) > 0


def test_iobase_api(temp_file_path):
    """Testing IOBase API https://docs.python.org/3/library/io.html#io.IOBase
    using a well-written standard library function, like open() will pass these
    with flying colors. tempfile.SpooledTemporaryFile() is missing some expected
    API which can cause issues. If you see an attribute error like below then
    it might be good to leverage the custom class

    ```AttributeError: 'SpooledTemporaryFile' object has no attribute 'readable'```
    """

    sources = (__file__, SMALL_FILE_URL)

    def test_methods(f):
        assert f.tell() == 0
        assert f.readable() is True
        assert f.seekable() is True

    for source in sources:
        with RetrieveFileFromUri(source).get_file_object() as f:
            test_methods(f)


def test_copy_to_temporary_file_contents_and_permissions():
    path = RetrieveFileFromUri(__file__).copy_to_temporary_file()
    try:
        with open(path, "rb") as f1, open(__file__, "rb") as f2:
            assert f1.read() == f2.read()
        assert os.stat(path).st_mode & 0o777 == 0o600
    finally:
        os.remove(path)


def test_copy_to_temporary_file_never_reuses_name(monkeypatch):
    """The temp file must be written via the descriptor it was created with, not re-created by name."""
    calls = []
    real_mkstemp = tempfile.mkstemp

    def tracking_mkstemp(*args, **kwargs):
        fd, path = real_mkstemp(*args, **kwargs)
        calls.append(path)
        return fd, path

    monkeypatch.setattr(tempfile, "mkstemp", tracking_mkstemp)
    monkeypatch.setattr(RetrieveFileFromUri, "copy", lambda *a, **k: pytest.fail("copy() re-opens by name"))

    path = RetrieveFileFromUri(__file__).copy_to_temporary_file()
    try:
        assert calls == [path]
    finally:
        os.remove(path)


def test_copy_to_temporary_file_cleans_up_on_failure(monkeypatch):
    created = []
    real_mkstemp = tempfile.mkstemp

    def tracking_mkstemp(*args, **kwargs):
        fd, path = real_mkstemp(*args, **kwargs)
        created.append(path)
        return fd, path

    monkeypatch.setattr(tempfile, "mkstemp", tracking_mkstemp)

    with pytest.raises(FileNotFoundError):
        RetrieveFileFromUri("/does/not/exist.csv").copy_to_temporary_file()

    assert len(created) == 1
    assert not os.path.exists(created[0])
