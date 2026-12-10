#!/usr/bin/env bash
exec > >(tee usaspending_api/bedrock_prompt_caching/results/list_bedrock_models.log) 2>&1

# Real AWS, not RUSTFS fake-S3
export AWS_ENDPOINT_URL=""
export AWS_REGION=us-gov-west-1
export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE="<AWS_PROFILE>"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

/usr/local/.venv/bin/python usaspending_api/bedrock_prompt_caching/scripts/list_bedrock_models.py
