#!/usr/bin/env bash
# Probe all candidate text models for (1) Converse access and (2) cachePoint
# support. Needs the UPGRADED SDK (the pinned boto3 1.35.33 rejects cachePoint
# client-side and would false-negative every model), so upgrade via the
# corporate proxy first, exactly like run_dev16855_upgrade_proxy.sh.
# Throwaway: container is --rm; host/pyproject/uv.lock untouched.
# Invoke as: bash usaspending_api/bedrock_prompt_caching/scripts/run_probe_bedrock_upgrade_proxy.sh
exec > >(tee usaspending_api/bedrock_prompt_caching/results/probe_bedrock_models.log) 2>&1

echo "=== proxy + AWS env ==="
export https_proxy="<CORPORATE_PROXY_URL>"
export http_proxy="<CORPORATE_PROXY_URL>"
export HTTPS_PROXY="<CORPORATE_PROXY_URL>"
export HTTP_PROXY="<CORPORATE_PROXY_URL>"

# AWS must bypass the proxy (GovCloud endpoints not reachable via p1proxy).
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

echo "=== run multi-model probe ==="
$PY usaspending_api/bedrock_prompt_caching/scripts/probe_bedrock_models.py
echo "=== done, exit $? ==="
