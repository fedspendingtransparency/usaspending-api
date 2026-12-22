import pytest

from usaspending_api.llm.v2 import auth

AUTH_CHECK_URL = "/api/v2/llm/auth-check/"


@pytest.fixture(autouse=True)
def reset_secret_cache():
    auth._cached_secret = None
    auth._cached_secret_expires_at = 0.0
    yield
    auth._cached_secret = None
    auth._cached_secret_expires_at = 0.0


def test_auth_check_valid_key_returns_204(client, patch_llm_api_header):
    # The suite-wide fixture replaces the real authentication; see the verify_api_key tests below for the real logic.
    resp = client.get(AUTH_CHECK_URL, HTTP_X_LLM_API_KEY="anything")
    assert resp.status_code == 204
    assert resp.content == b""


def test_auth_check_invalid_key_returns_401(client, patch_llm_api_header, monkeypatch):
    monkeypatch.setattr(patch_llm_api_header, "return_value", None)
    resp = client.get(AUTH_CHECK_URL, HTTP_X_LLM_API_KEY="wrong")
    assert resp.status_code == 401


@pytest.mark.asyncio
async def test_verify_api_key_matches_stored_secret(monkeypatch):
    async def fake_secret():
        return "the-key\n"

    monkeypatch.setattr(auth, "_get_secret_uuid", fake_secret)
    assert await auth.verify_api_key("the-key") is True
    assert await auth.verify_api_key(" the-key ") is True


@pytest.mark.asyncio
@pytest.mark.parametrize("key", [None, "", "wrong", "the-ke", "the-key-extra"])
async def test_verify_api_key_rejects_missing_or_wrong_key(monkeypatch, key):
    async def fake_secret():
        return "the-key"

    monkeypatch.setattr(auth, "_get_secret_uuid", fake_secret)
    assert await auth.verify_api_key(key) is False


@pytest.mark.asyncio
async def test_verify_api_key_rejects_when_secret_unavailable(monkeypatch):
    async def no_secret():
        return None

    monkeypatch.setattr(auth, "_get_secret_uuid", no_secret)
    assert await auth.verify_api_key("anything") is False


@pytest.mark.asyncio
async def test_secret_is_cached_and_failures_are_not(monkeypatch):
    calls = []

    class FakeClient:
        def __init__(self, result):
            self.result = result

        async def get_secret_value(self, SecretId):
            calls.append(SecretId)
            if isinstance(self.result, Exception):
                raise self.result
            return self.result

    class FakeContext:
        def __init__(self, client):
            self.client = client

        async def __aenter__(self):
            return self.client

        async def __aexit__(self, *exc):
            return False

    results = iter([RuntimeError("boom"), {"SecretString": "s3cret"}])
    monkeypatch.setattr(auth, "async_aws_client", lambda name: FakeContext(FakeClient(next(results))))

    assert await auth._get_secret_uuid() is None  # failure, not cached
    assert await auth._get_secret_uuid() == "s3cret"  # fetched again, now cached
    assert await auth._get_secret_uuid() == "s3cret"  # served from the cache
    assert len(calls) == 2

    auth._cached_secret_expires_at = 0.0  # simulate TTL expiry
    results = iter([{"SecretString": "rotated"}])
    assert await auth._get_secret_uuid() == "rotated"
    assert len(calls) == 3
