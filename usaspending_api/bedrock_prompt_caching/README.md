# DEV-16855: Bedrock prompt caching for Smart Assist

Research spike. Start with `WRITEUP.md` (findings, recommendation, cost, limits, proposed tickets).

| Path | Contents |
|---|---|
| `WRITEUP.md` | Current write-up: scope answers, recommendation, full-eval and query-review results, pricing, measured limits, follow-up tickets |
| `interim_findings_history.md` | Chronological interim notes (earlier variants, including the ones that regressed accuracy) |
| `results/` | Small evidence files: per-call usage (`*_usage.jsonl`, including `*_claude45*` for the Claude 4.5 runs), per-case pass/fail summaries (`eval_case_status_by_run.json` for Nova Pro, `eval_case_status_claude45.json` for Claude 4.5), query-review verdicts, probe logs, the sample case list and a price-list extract |
| `scripts/` | The probes, eval/benchmark drivers, launchers and summary script used to produce the results |

## Code changes that go with this work
- `usaspending_api/llm/assistants/filter_search.py` and `query_review.py`: gated by the `Assistant.prompt_cache_enabled` / `prompt_cache_ttl` fields (default off, 5m; set with `manage_llm_assistant --prompt-cache`) static
  preamble plus `cachePoint` ahead of the user query, and per-call usage logging including cache read/write token counts.
- Tests in `usaspending_api/llm/tests/integration/`.

## Not committed
Raw eval reports and logs (tens of MB; for Claude 4.5 the `dev16855_eval_cache_*_claude45*.{json,log}`, `*_incremental.json` and
`dev16855_claude45*.out` files) and the two AWS price-list files. `results/eval_case_status_by_run.json` and
`results/eval_case_status_claude45.json` keep the per-case statuses and `results/pricing_extract_govcloud_us_west.json` keeps the price
rows used. `scripts/dev16855_eval_summary.py` and `scripts/dev16855_claude45_case_status.py` need the raw eval reports, so they can only
be re-run after a new eval run.

## Reproducing
- Scripts expect the repo root as the working directory, the `usaspending-test` container, and fresh AWS credentials for us-gov-west-1.
- Account, profile, role and proxy names were replaced with placeholders (`<AWS_PROFILE>`, `<AWS_ROLE>`, `<AWS_ACCOUNT_ID>`,
  `<CORPORATE_PROXY_URL>`, `<your SSO login command>`); fill them in before running.
- The query-review benchmark needs the `query-review` assistant (pk 3) and prompt (pk 4) from the fixtures in the local DB; see
  `scripts/insert_query_review_rows.py` (inserts only the missing rows, never overwrites existing ones).
- The 40-case sample is `results/dev16855_sample_cases.txt` (`scripts/dev16855_make_sample.py`, seed 16855). `FULL=1` runs all 177 cases.
- Claude 4.5: `scripts/run_dev16855_claude45_pair.sh` (flag off then on; `FULL=1` for all 177 cases, `TAG=<suffix>` to name the outputs)
  sets `MODEL=claude45`, which runs `scripts/dev16855_swap_assistant.py` to make the Claude assistant active and restore Nova Pro on exit.
  The model row must use the `us-gov.anthropic.claude-sonnet-4-5-20250929-v1:0` inference-profile ID. Run it from a WSL shell (or via
  `wsl -d Ubuntu -- bash -lc ...`) so `$HOME/.aws` is the WSL one, and refresh SSO right before: the token lasts about as long as one
  full run, and an expired token turns the remaining cases into `ExpiredTokenException` errors.
- The Nova eval is deterministic on this setup (repeat runs matched exactly), so a single run is a valid before/after signal.
