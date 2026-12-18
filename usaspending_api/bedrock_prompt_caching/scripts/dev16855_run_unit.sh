#!/bin/bash
# Run the filter-search assistant tests (mocked Bedrock) inside the test container.
exec > >(tee usaspending_api/bedrock_prompt_caching/results/dev16855_unit.log) 2>&1
python -c "import boto3, aiobotocore; print('boto3', boto3.__version__, 'aiobotocore', aiobotocore.__version__)"
pytest -q --reuse-db --no-cov usaspending_api/llm/tests/integration/test_filter_search_assistant.py
