#!/bin/bash
# Flag-ON run with tool-spec cachePoint and the date kept in the system prompt after the checkpoint. Output tag: _v3 (messages checkpoint after a static preamble)
cd "$(git rev-parse --show-toplevel)"
docker compose run --rm --entrypoint bash -v $HOME/.aws:/root/.aws:ro usaspending-test usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_cache.sh on _v3 > usaspending_api/bedrock_prompt_caching/results/dev16855_v3.out 2>&1
echo "V2 EXIT: $?" > usaspending_api/bedrock_prompt_caching/results/dev16855_v3_status.txt
