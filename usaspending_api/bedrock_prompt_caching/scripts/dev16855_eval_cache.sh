#!/usr/bin/env bash
# DEV-16855: run the fixed-sample filter_search eval with Bedrock prompt caching off or on.
# Usage (inside the usaspending-test container): dev16855_eval_cache.sh off|on
# Sample: usaspending_api/bedrock_prompt_caching/results/dev16855_sample_cases.txt (made by dev16855_make_sample.py, seed 16855).
# Both runs pin --as-of so the date text is identical; workers fixed so concurrency matches.
set -u
MODE="${1:?usage: $0 off|on}"
case "$MODE" in
  off|on) ;;
  *) echo "mode must be off or on"; exit 2 ;;
esac

AS_OF="2026-12-03"
SAMPLE=usaspending_api/bedrock_prompt_caching/results/dev16855_sample_cases.txt
OUT=usaspending_api/bedrock_prompt_caching/results/dev16855_eval_cache_${MODE}${2:-}
exec > >(tee "${OUT}.log") 2>&1
cd /usaspending-api || exit 1
if [ "${FULL:-}" != "1" ]; then [ -s "$SAMPLE" ] || { echo "ABORT: $SAMPLE missing/empty"; exit 1; }; fi

# --- Override RUSTFS (fake-S3) hijack vars so Bedrock/STS hit real AWS ---
export AWS_ENDPOINT_URL=""
export AWS_REGION=us-gov-west-1
export AWS_DEFAULT_REGION=us-gov-west-1
export AWS_PROFILE="<AWS_PROFILE>"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

echo "=== creds sanity check ==="
aws sts get-caller-identity || { echo "ABORT: no valid AWS creds; run <your SSO login command> on host and retry."; exit 1; }

# MODEL=claude45 runs the Claude 4.5 assistant (pk 2); default is Nova Pro (pk 1). Nova is restored on exit.
if [ "${MODEL:-nova}" = "claude45" ]; then
  trap 'python usaspending_api/bedrock_prompt_caching/scripts/dev16855_swap_assistant.py nova' EXIT
  python usaspending_api/bedrock_prompt_caching/scripts/dev16855_swap_assistant.py claude45 || { echo "ABORT: swap failed"; exit 1; }
fi

# Caching is a per-Assistant DB setting now (was the BEDROCK_PROMPT_CACHE_ENABLED env var); TTL via CACHE_TTL (5m default).
python usaspending_api/bedrock_prompt_caching/scripts/dev16855_set_prompt_cache.py "$MODE" "${CACHE_TTL:-5m}" || { echo "ABORT: could not set prompt cache"; exit 1; }
echo "=== mode=$MODE ttl=${CACHE_TTL:-5m} as_of=$AS_OF full=${FULL:-0} ==="
CASE_ARGS=()
if [ "${FULL:-}" != "1" ]; then while read -r id; do [ -n "$id" ] && CASE_ARGS+=(--case "$id"); done < "$SAMPLE"; fi

python usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_driver.py "${OUT}_usage.jsonl" \
  --assistant filter_search \
  --include-unapproved \
  --as-of "$AS_OF" \
  "${CASE_ARGS[@]}" \
  --max-workers 6 \
  --fail-under 0.0 \
  --incremental-output "${OUT}_incremental.json" \
  --format json \
  --output "${OUT}.json"
echo "run_llm_eval exit: $?"
echo "=== done: ${OUT}.json ==="
