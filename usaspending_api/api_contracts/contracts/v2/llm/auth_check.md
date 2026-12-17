FORMAT: 1A
HOST: https://api.usaspending.gov
# LLM API Key Check [/api/v2/llm/auth-check/]

This endpoint confirms that a client holds a valid LLM API key, without running a search.

The key is sent in the `X-LLM-API-Key` header, as for the other LLM endpoints. The response never contains the key or any other information about it.

*Temporary: this endpoint may be removed without a deprecation period.*

## GET

Returns `204` with no body when the key is valid, and `401` when it is not.

+ Request (application/json)
    + Headers

            X-LLM-API-Key: <your-llm-api-key>

+ Response 204

+ Response 401 (application/json)

    + Attributes (object)
        + `detail` (required, string)
            Fixed message, `Unauthorized`. Returned when the `X-LLM-API-Key` header is missing, empty or does not match the stored key, and also when the stored key cannot be retrieved.

    + Body

            {
                "detail": "Unauthorized"
            }
