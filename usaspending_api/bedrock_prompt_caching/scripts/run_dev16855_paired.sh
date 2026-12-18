#!/bin/bash
cd "$(git rev-parse --show-toplevel)"
bash usaspending_api/bedrock_prompt_caching/scripts/run_dev16855_eval_cache_off.sh > usaspending_api/bedrock_prompt_caching/results/dev16855_paired_off.out 2>&1
echo "OFF EXIT: $?" > usaspending_api/bedrock_prompt_caching/results/dev16855_paired_status.txt
if grep -q "ABORT" usaspending_api/bedrock_prompt_caching/results/dev16855_eval_cache_off.log 2>/dev/null; then echo "aborted in off run" >> usaspending_api/bedrock_prompt_caching/results/dev16855_paired_status.txt; exit 1; fi
bash usaspending_api/bedrock_prompt_caching/scripts/run_dev16855_eval_cache_on.sh > usaspending_api/bedrock_prompt_caching/results/dev16855_paired_on.out 2>&1
echo "ON EXIT: $?" >> usaspending_api/bedrock_prompt_caching/results/dev16855_paired_status.txt
