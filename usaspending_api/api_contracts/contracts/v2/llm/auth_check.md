FORMAT: 1A
HOST: https://api.usaspending.gov
# LLM API Key Check [/api/v2/llm/auth-check/]

This endpoint confirms that a client holds a valid LLM API key, without running a search.

The key is sent in the `X-LLM-API-Key` header, as for the other LLM endpoints. The response never contains the key or any other information about it.

*Temporary: this endpoint may be removed without a deprecation period.*

## GET

+ Request (application/json)
    + Headers

            X-LLM-API-Key: <your-llm-api-key>

+ Response 204

    The key is valid. The response has no body.

+ Response 401 (application/json)
  
    The `X-LLM-API-Key` header is missing, empty or does not match the stored key. The same response is returned if the stored key cannot be retrieved.

    + Attributes (object)
        + `detail` (required, string)
            Fixed message, `Unauthorized`.

    + Body

            {
                "detail": "Unauthorized"
            }
