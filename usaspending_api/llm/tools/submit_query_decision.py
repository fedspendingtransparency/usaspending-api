from usaspending_api.llm.models.py_models import AITool, AIToolDescription, AIToolResult, QueryReviewDecision


async def submit_query_decision(**tool_input) -> AIToolResult:
    """Validate the model's decision."""
    decision = QueryReviewDecision.model_validate(tool_input)
    return AIToolResult(results=decision.model_dump(mode="json"))


submit_query_decision_tool = AITool(
    function=submit_query_decision,
    logging=lambda _: "Reviewing query.",
    description=AIToolDescription(
        name="submit_query_decision",
        description="Submit the decision about whether and how the query can be searched.",
        input_schema=QueryReviewDecision.model_json_schema(),
    ),
)
