#!/bin/bash
# Repeat of the flag-OFF run to measure run-to-run pass/fail noise. Output tag: _rep2
cd "$(git rev-parse --show-toplevel)"
docker compose run --rm --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_cache.sh off _rep2 > usaspending_api/bedrock_prompt_caching/results/dev16855_rep2.out 2>&1
echo "REP2 EXIT: $?" > usaspending_api/bedrock_prompt_caching/results/dev16855_rep2_status.txt
