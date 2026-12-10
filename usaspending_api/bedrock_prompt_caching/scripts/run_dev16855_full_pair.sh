#!/bin/bash
# Full 177-case eval: flag OFF then flag ON (tag _full). Same as-of and workers as the 40-case runs.
cd "$(git rev-parse --show-toplevel)"
for mode in off on; do
  docker compose run --rm -e FULL=1 --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_cache.sh $mode _full > usaspending_api/bedrock_prompt_caching/results/dev16855_full_${mode}.out 2>&1
  echo "$mode EXIT: $?" >> usaspending_api/bedrock_prompt_caching/results/dev16855_full_status.txt
  if grep -q "ABORT" usaspending_api/bedrock_prompt_caching/results/dev16855_eval_cache_${mode}_full.log 2>/dev/null; then echo "aborted in $mode" >> usaspending_api/bedrock_prompt_caching/results/dev16855_full_status.txt; exit 1; fi
done
