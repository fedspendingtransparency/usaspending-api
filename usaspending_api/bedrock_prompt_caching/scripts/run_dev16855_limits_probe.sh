#!/bin/bash
# Limits probe (min size, max checkpoints, TTL). Needs fresh AWS creds. Output: usaspending_api/bedrock_prompt_caching/results/dev16855_limits_{min,ckpt,ttl}.log
cd "$(git rev-parse --show-toplevel)"
for part in min ckpt ttl; do
  docker compose run --rm --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test -c "
export AWS_ENDPOINT_URL=''; export AWS_REGION=us-gov-west-1; export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE='<AWS_PROFILE>'
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
cd /usaspending-api
aws sts get-caller-identity > /dev/null || { echo 'ABORT: no valid AWS creds'; exit 1; }
python usaspending_api/bedrock_prompt_caching/scripts/dev16855_limits_probe.py $part nova-pro claude-sonnet-4-5
" > usaspending_api/bedrock_prompt_caching/results/dev16855_limits_$part.log 2>&1
  echo "$part EXIT: $?" >> usaspending_api/bedrock_prompt_caching/results/dev16855_limits_status.txt
done
