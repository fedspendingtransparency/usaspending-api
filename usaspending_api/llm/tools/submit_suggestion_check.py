from usaspending_api.llm.models.py_models import AITool, AIToolDescription, AIToolResult, SuggestionCheckDecision


async def submit_suggestion_check(**tool_input) -> AIToolResult:
    """Validate the model's answer."""
    decision = SuggestionCheckDecision.model_validate(tool_input)
    return AIToolResult(results={"decision": decision})


submit_suggestion_check_tool = AITool(
    function=submit_suggestion_check,
    logging=lambda _: "Checking suggestions.",
    description=AIToolDescription(
        name="submit_suggestion_check",
        description="Submit which suggestions name a recipient that the user's query did not name.",
        input_schema=SuggestionCheckDecision.model_json_schema(),
    ),
)
