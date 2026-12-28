from django.http import HttpRequest
from ninja import Status

from usaspending_api.llm.v2.router import router


@router.get("/auth-check/", url_name="auth_check", response={204: None})
async def auth_check(request: HttpRequest) -> Status:
    """
    Confirms that the X-LLM-API-Key header holds a valid key. The router's authentication rejects a missing or invalid
    key with a 401 before this view runs, so reaching it means the key is valid. Nothing about the key is returned.
    """
    return Status(204, None)
