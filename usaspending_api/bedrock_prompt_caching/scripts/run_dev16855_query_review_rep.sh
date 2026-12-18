#!/bin/bash
# Query-review benchmark over the 177 eval queries: flag OFF then ON. Needs fresh AWS creds (<your SSO login command>).
cd "$(git rev-parse --show-toplevel)"
for mode in off; do
  docker compose run --rm --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test -c "
export AWS_ENDPOINT_URL=''; export AWS_REGION=us-gov-west-1; export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE='<AWS_PROFILE>'
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
cd /usaspending-api
aws sts get-caller-identity || { echo 'ABORT: no valid AWS creds'; exit 1; }
python usaspending_api/bedrock_prompt_caching/scripts/dev16855_query_review_bench.py $mode usaspending_api/bedrock_prompt_caching/results/dev16855_query_review_${mode}_rep2
" > usaspending_api/bedrock_prompt_caching/results/dev16855_query_review_${mode}_rep2.log 2>&1
  echo "$mode EXIT: $?" >> usaspending_api/bedrock_prompt_caching/results/dev16855_query_review_rep2_status.txt
  grep -q ABORT usaspending_api/bedrock_prompt_caching/results/dev16855_query_review_${mode}_rep2.log && { echo "aborted in $mode" >> usaspending_api/bedrock_prompt_caching/results/dev16855_query_review_rep2_status.txt; exit 1; }
done
