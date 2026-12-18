#!/usr/bin/env bash
# Host-side launcher (run from WSL repo root after <your SSO login command>).
exec docker compose run --rm --entrypoint bash   -v $HOME/.aws:/root/.aws:ro   usaspending-test usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_cache.sh off
