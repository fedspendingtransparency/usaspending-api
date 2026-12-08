#!/usr/bin/env bash
# DEV-16855 Bedrock prompt-caching probe runner.
# Overrides the RUSTFS/fake-S3 vars injected by the compose anchor so Bedrock
# calls go to the real GovCloud endpoint, then runs the read-only probe.
# All output (stdout+stderr) is tee'd to a log file so nothing is lost even if
# the cmd->wsl bridge swallows the console output.

exec > >(tee dev16855_probe.log) 2>&1

echo "=== probe starting ==="
export AWS_ENDPOINT_URL=""
export AWS_REGION=us-gov-west-1
export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE="<AWS_PROFILE>"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

echo "AWS_PROFILE=$AWS_PROFILE  AWS_REGION=$AWS_REGION"
echo "python: $(which python || echo NOT_FOUND)"
echo "boto3 check:"
python -c "import boto3, botocore; print('boto3', boto3.__version__)" || echo "boto3 import FAILED"

echo "=== running probe ==="
python dev16855_cache_probe.py
echo "=== probe exit code: $? ==="
