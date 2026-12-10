# DEV-16855: Bedrock prompt caching for Smart Assist

Research spike. Start with `WRITEUP.md` (findings, recommendation, cost, limits, proposed tickets).

| Path | Contents |
|---|---|
| `WRITEUP.md` | Current write-up: scope answers, recommendation, full-eval and query-review results, pricing, measured limits, follow-up tickets |
| `interim_findings_history.md` | Chronological interim notes (earlier variants, including the ones that regressed accuracy) |
| `results/` | Small evidence files: per-call usage (`*_usage.jsonl`), per-case pass/fail summaries (`eval_case_status_by_run.json`), query-review verdicts, probe logs, the sample case list and a price-list extract |
| `scripts/` | The probes, eval/benchmark drivers, launchers and summary script used to produce the results |

## Code changes that go with this work
- `usaspending_api/llm/assistants/filter_search.py` and `query_review.py`: flag-gated (`BEDROCK_PROMPT_CACHE_ENABLED`, default off) static
  preamble plus `cachePoint` ahead of the user query, and per-call usage logging including cache read/write token counts.
- Tests in `usaspending_api/llm/tests/integration/`.

## Not committed
Raw eval reports and logs (tens of MB) and the two AWS price-list files. `results/eval_case_status_by_run.json` keeps the per-case
statuses and `results/pricing_extract_govcloud_us_west.json` keeps the price rows used.
`scripts/dev16855_eval_summary.py` needs the raw eval reports, so it can only be re-run after a new eval run.

## Reproducing
- Scripts expect the repo root as the working directory, the `usaspending-test` container, and fresh AWS credentials for us-gov-west-1.
- Account, profile, role and proxy names were replaced with placeholders (`<AWS_PROFILE>`, `<AWS_ROLE>`, `<AWS_ACCOUNT_ID>`,
  `<CORPORATE_PROXY_URL>`, `<your SSO login command>`); fill them in before running.
- The query-review benchmark needs the `query-review` assistant (pk 3) and prompt (pk 4) from the fixtures in the local DB; see
  `scripts/insert_query_review_rows.py` (inserts only the missing rows, never overwrites existing ones).
- The 40-case sample is `results/dev16855_sample_cases.txt` (`scripts/dev16855_make_sample.py`, seed 16855). `FULL=1` runs all 177 cases.
- The eval is deterministic on this setup (repeat runs matched exactly), so a single run is a valid before/after signal.
