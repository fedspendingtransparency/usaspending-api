#!/usr/bin/env bash
# Host-side launcher (run from the repo root in WSL after <your SSO login command>). Output: usaspending_api/bedrock_prompt_caching/results/dev16855_checkpoint_locations_novapro.log
cd "$(git rev-parse --show-toplevel)" || exit 1
docker compose run --rm --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test -c '
export AWS_ENDPOINT_URL=""
export AWS_REGION=us-gov-west-1
export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE="<AWS_PROFILE>"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
cd /usaspending-api
aws sts get-caller-identity || { echo "ABORT: no valid AWS creds; run <your SSO login command>"; exit 1; }
python usaspending_api/bedrock_prompt_caching/scripts/dev16855_checkpoint_locations_probe.py "$@"
' > usaspending_api/bedrock_prompt_caching/results/dev16855_checkpoint_locations_novapro.log 2>&1
echo "EXIT: $?" >> usaspending_api/bedrock_prompt_caching/results/dev16855_checkpoint_locations_novapro.log
