#!/usr/bin/env bash
# DEV-16855 option-b (corrected): upgrade boto3/botocore in the container venv
# via the CORPORATE PROXY (p1proxy), then re-run the cachePoint probe.
# Throwaway: container is --rm, so pyproject.toml/uv.lock and the host are
# untouched. Nothing is committed by this script.
# Paths are relative to the container CWD (/usaspending-api = repo root), so this
# script is invoked as `bash usaspending_api/bedrock_prompt_caching/scripts/run_dev16855_upgrade_proxy.sh`.
exec > >(tee usaspending_api/bedrock_prompt_caching/results/dev16855_upgrade_proxy.log) 2>&1

echo "=== proxy + AWS env ==="
export https_proxy="<CORPORATE_PROXY_URL>"
export http_proxy="<CORPORATE_PROXY_URL>"
export HTTPS_PROXY="<CORPORATE_PROXY_URL>"
export HTTP_PROXY="<CORPORATE_PROXY_URL>"

# AWS must bypass the proxy (GovCloud endpoints are not reachable via p1proxy).
export NO_PROXY=amazonaws.com,.amazonaws.com
export no_proxy=amazonaws.com,.amazonaws.com
export AWS_ENDPOINT_URL=""
export AWS_REGION=us-gov-west-1
export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE="<AWS_PROFILE>"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

PY=/usr/local/.venv/bin/python

echo "=== boto3 BEFORE ==="
$PY -c "import boto3, botocore; print('boto3', boto3.__version__, '| botocore', botocore.__version__)"

echo "=== upgrade via proxy (newer SDK that knows cachePoint) ==="
$PY -m pip install -U "boto3>=1.40" "botocore>=1.40" 2>&1 | tail -6

echo "=== boto3 AFTER ==="
$PY -c "import boto3, botocore; print('boto3', boto3.__version__, '| botocore', botocore.__version__)"

echo "=== re-run cachePoint probe with upgraded SDK ==="
$PY usaspending_api/bedrock_prompt_caching/scripts/dev16855_cache_probe.py
echo "=== done, exit $? ==="
