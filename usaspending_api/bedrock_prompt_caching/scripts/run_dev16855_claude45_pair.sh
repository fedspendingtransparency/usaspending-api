#!/bin/bash
# Claude 4.5 eval: flag OFF then ON (tag _claude45). Default is the 40-case sample; FULL=1 runs all 177.
cd "$(git rev-parse --show-toplevel)"
R=usaspending_api/bedrock_prompt_caching/results
for mode in off on; do
  docker compose run --rm -e MODEL=claude45 -e FULL="${FULL:-0}" --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_cache.sh $mode ${TAG:-_claude45} > $R/dev16855${TAG:-_claude45}_${mode}.out 2>&1
  echo "$mode EXIT: $?" >> $R/dev16855${TAG:-_claude45}_status.txt
  if grep -q "ABORT" $R/dev16855_eval_cache_${mode}${TAG:-_claude45}.log 2>/dev/null; then echo "aborted in $mode" >> $R/dev16855${TAG:-_claude45}_status.txt; exit 1; fi
done
