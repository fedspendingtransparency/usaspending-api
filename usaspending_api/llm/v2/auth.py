import hmac
import logging
import time
from typing import Optional

from django.http import HttpRequest
from ninja.security import APIKeyHeader

from usaspending_api.common.helpers.aws_helpers import async_aws_client

logger = logging.getLogger(__name__)

LLM_API_SECRET_NAME = "llm_api_secret"
# Short enough that a rotated secret takes effect quickly, long enough to avoid a Secrets Manager call per request.
LLM_API_SECRET_CACHE_SECONDS = 60

_cached_secret: Optional[str] = None
_cached_secret_expires_at: float = 0.0


async def _fetch_secret() -> Optional[str]:
    """Retrieve the stored API key from Secrets Manager, or None if it is unavailable."""
    async with async_aws_client("secretsmanager") as client:
        try:
            response = await client.get_secret_value(SecretId=LLM_API_SECRET_NAME)
        except Exception as e:
            logger.error(f"Error retrieving LLM API secret '{LLM_API_SECRET_NAME}': {e}", exc_info=True)
            return None

    secret_string = response.get("SecretString")
    if not secret_string:
        logger.error(f"LLM API secret '{LLM_API_SECRET_NAME}' has no SecretString value")
        return None
    return secret_string


async def _get_secret_uuid() -> Optional[str]:
    """Return the stored API key, cached in-process for LLM_API_SECRET_CACHE_SECONDS. Failures are never cached."""
    global _cached_secret, _cached_secret_expires_at

    if _cached_secret is None or time.monotonic() >= _cached_secret_expires_at:
        secret = await _fetch_secret()
        if secret is not None:
            _cached_secret = secret
            _cached_secret_expires_at = time.monotonic() + LLM_API_SECRET_CACHE_SECONDS
        return secret

    return _cached_secret


async def verify_api_key(key: Optional[str]) -> bool:
    """Return True if ``key`` matches the stored LLM API key. The comparison is constant-time."""
    if not key:
        return False

    stored_uuid = await _get_secret_uuid()
    if stored_uuid is None:
        return False

    return hmac.compare_digest(key.strip().encode(), stored_uuid.strip().encode())


class LLMApiKeyAuth(APIKeyHeader):
    """Validates the X-LLM-API-Key header."""

    param_name = "X-LLM-API-Key"

    async def authenticate(self, request: HttpRequest, key: str) -> Optional[str]:
        return key if await verify_api_key(key) else None
