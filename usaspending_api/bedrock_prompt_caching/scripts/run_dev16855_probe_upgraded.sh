#!/usr/bin/env bash
# DEV-16855 option-b: upgrade boto3/botocore IN THE EXISTING venv, then re-probe
# explicit cachePoint support against real GovCloud Bedrock.
# Throwaway: the container is --rm, so the upgrade does not persist or touch the
# committed pin in pyproject.toml. Nothing is installed on the host.
exec > >(tee dev16855_probe_upgraded.log) 2>&1

echo "=== option-b starting ==="
export AWS_ENDPOINT_URL=""
export AWS_REGION=us-gov-west-1
export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE="<AWS_PROFILE>"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

echo "=== boto3 BEFORE upgrade ==="
python -c "import boto3, botocore; print('boto3', boto3.__version__, '| botocore', botocore.__version__)"

echo "=== upgrading boto3/botocore in the existing venv (throwaway container) ==="
pip install -U "boto3>=1.38" "botocore>=1.38" 2>&1 | tail -n 5

echo "=== boto3 AFTER upgrade ==="
python -c "import boto3, botocore; print('boto3', boto3.__version__, '| botocore', botocore.__version__)"

echo "=== re-running probe with upgraded SDK ==="
python dev16855_cache_probe.py
echo "=== option-b exit code: $? ==="
