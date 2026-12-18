> Historical: chronological interim notes written while the work was in progress. `WRITEUP.md` is the current write-up; where the two differ, `WRITEUP.md` wins.

# DEV-16855 interim findings: Bedrock prompt caching for filter_search (2026-12-08)

Branch `poc/dev-16855-bedrock-prompt-caching` (qat merged; boto3 1.40.61). Model: Nova Pro (`amazon.nova-pro-v1:0`), us-gov-west-1,
role `<AWS_ROLE>`. Caching is behind the per-assistant `prompt_cache_enabled` setting (default off).

## Method
- Fixed 40-case sample of the 177-case eval (seed 16855: 15 temporal + 25 other; location cases excluded, DEV-16678 alias gap).
  `usaspending_api/bedrock_prompt_caching/results/dev16855_sample_cases.txt`.
- `run_llm_eval --assistant filter_search --include-unapproved --as-of 2026-12-03 --max-workers 6`, flag off vs on.
- Per-call usage captured by a logging handler (`usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_driver.py`) because the eval report leaves token
  and latency fields as "N/A" and cache counts are only log extras. Summary: `usaspending_api/bedrock_prompt_caching/scripts/dev16855_eval_summary.py`.
- Raw data: `usaspending_api/bedrock_prompt_caching/results/dev16855_eval_cache_{off,on}*`, repeat of flag-off: `dev16855_eval_cache_off_rep2*`.

## Results (run 1)
| Metric | Flag off | Flag on |
|---|---|---|
| Cases passed (strict) | 21 / 40 | 15 / 40 |
| Mean eval score | 95.4% | 96.7% |
| Converse calls | 66 | 67 |
| Uncached input tokens | 832,147 | 811,978 |
| Cache read tokens | 0 | 33,660 |
| Cache write tokens | 0 | 510 |
| Total prompt tokens (in + read + write) | 832,147 | 846,148 |
| Output tokens | 7,471 | 7,917 |
| Avg latency / call | 2,267 ms | 2,443 ms |

## Findings
1. **Run-to-run noise is zero on this sample.** Two flag-off runs gave identical status for all 40 cases (21 pass, score 0.9541).
   Every flag-on vs flag-off difference is therefore caused by the flag.
2. **The cache engages on almost every call but covers only ~510 tokens.** 66 of 67 flag-on calls had a cache read, each exactly
   510 tokens, out of ~11,600-14,100 prompt tokens per call (cached share ~4%). 510 tokens is about the system prompt. The tool
   definitions (~11k tokens) are not in the cached prefix, so the single `cachePoint` after the system text does not cover them
   despite the earlier assumption (prompt order tools -> system -> messages).
3. **Moving the date into the first user message hurt accuracy.** 9 cases changed status: 7 PASS -> FAIL (34, 43, 98, 101, 104,
   127, 128), 1 FAIL -> PASS (57), 1 ERROR -> FAIL (113). Failure messages show the model reading the date as a filter:
   `timePeriodFY` populated with ['2027'] / ['2027','2026'] when the query names no period (34, 98, 104, 127, 128); `defCode`
   over-expanded (104); agency placed in the wrong field (43); keyword used instead of PSC/TAS filters (101, 113).
4. **Latency was ~8% higher with the flag on**, but runs overlap with 6 concurrent workers; not conclusive.
5. Earlier note that "Nova Pro rejects cachePoint" was a client-side SDK artifact (old boto3). With boto3 1.40.61 it works.
6. Implicit caching did not engage on Nova Pro or Claude Sonnet 4.5 in earlier probes; explicit `cachePoint` is required.

## Why the date is in the prompt
`_fiscal_year_date_context` gives the model the current date and fiscal year so it can resolve relative expressions ("this fiscal
year", "last year") into `timePeriodFY` / `time_period`. The filter_search prompt (prompts.yaml) tells it to "calculate fiscal
year" for relative terms, and the model has no clock. Logging and eval metadata record timestamps but those are not visible to
the model. (The separate query-review prompt deliberately is NOT told the date.) The date is added to the END of the static
system prompt, so it changes once per day.

## Update: second attempt (date kept in system prompt, after the checkpoint)
- **Tool-spec `cachePoint` is rejected by Nova Pro.** `ValidationException: #/toolConfig/tools/6: extraneous key [cachePoint] is
  not permitted` on the first call of all 40 cases (data kept in `usaspending_api/bedrock_prompt_caching/results/v2_toolcp_rejected/`). The ~11k tool tokens cannot
  be cached on Nova Pro, so the cached share stays ~510 tokens (~4%). Claude models accept tool checkpoints in Bedrock; not tested. (Update 2026-12-15: the checkpoint-location probe confirmed Claude Sonnet 4.5 accepts tool checkpoints; the Claude eval used the first-user-message checkpoint, not a tool one.)
- Reverted to: system blocks `[static prompt, cachePoint, date context]`, user message = query only, no tool checkpoint.
  Run `dev16855_eval_cache_on_v2*`:

| Metric | Flag off | Flag on (v2) |
|---|---|---|
| Cases passed (strict) | 21 / 40 | 19 / 40 |
| Mean eval score | 95.4% | 94.9% |
| Converse calls | 66 | 69 |
| Total prompt tokens | 832,147 | 876,580 (+5.3%) |
| Cache read / write tokens | 0 / 0 | 34,680 / 510 |
| Avg latency / call | 2,267 ms | 3,062 ms (+35%) |

- The time-period leaks are gone (no `timePeriodFY` failures), confirming moving the date into the user message caused them.
- 4 cases still differ from flag off: 2, 101, 102 PASS -> FAIL (102: unexpected keyword "spending"; 101: keyword instead of PSC;
  2: output matches but tool sequence differs), 197 FAIL -> PASS. Case 113 errored with `ModelErrorException`.
- Not isolated: whether the residual differences come from the checkpoint itself or from splitting the system prompt into
  separate blocks. Latency +35% may be partly noise (single run, shared account).
- **Net: on Nova Pro, prompt caching saves ~4% of prompt tokens at most and still changes behavior; not recommended there.**

## Update 2: checkpoint locations (probe) and the messages-checkpoint design
Probe `usaspending_api/bedrock_prompt_caching/scripts/dev16855_checkpoint_locations_probe.py` (live, us-gov-west-1, boto3 1.40.61; two identical calls per location,
unique nonce; AWS docs could not be fetched from this environment, so these are empirical, not documented, results):

| Model | `system` | `toolConfig.tools` | `messages` |
|---|---|---|---|
| Nova Pro / Lite / Micro | OK, caches system text only (~1.3k tokens) | REJECTED (`extraneous key [cachePoint]`) | OK, caches tools + system + messages up to the checkpoint (~4.8k) |
| Claude Sonnet 4.5 | OK, tools + system | OK, tools only | OK, tools + system + messages |

On Nova the way to cache the tool definitions is a checkpoint in the messages. Design: system prompt identical to flag off (date
included), first user message = `[ "Search request:" , cachePoint , query ]`, so the query (which varies) follows the checkpoint.

Run `dev16855_eval_cache_on_v3*` vs flag off (same 40 cases, as-of, 6 workers):

| Metric | Flag off | Flag on (v3) |
|---|---|---|
| Cases passed (strict) | 21 / 40 | 21 / 40 |
| Mean eval score | 95.4% | 97.4% |
| Converse calls | 66 | 70 |
| Uncached input tokens | 832,147 | 38,336 (-95.4%) |
| Cache read / write tokens | 0 / 0 | 837,660 / 12,140 |
| Cache hit rate (read / prompt) | 0% | 94.3% |
| Avg latency / call | 2,267 ms | 2,455 ms (+8%) |

- 69 of 70 calls read the same 12,140-token cached prefix; one cold write.
- 4 cases differ in status, 2 each way (101 and 38 PASS -> FAIL; 117 and 170 FAIL -> PASS). Case 101 has now failed under every
  flag-on variant (keyword instead of PSC), so it is sensitive to prompt changes. No time-period leaks.
- "Total prompt tokens" is not a saving metric: caching does not reduce tokens, it changes how they are billed. Cost impact needs
  the GovCloud cache read/write prices (not verified here).
- Production caveats: one 5-minute TTL (refreshed on each read) means savings depend on traffic keeping the prefix warm; the
  prefix includes the date, so it is rewritten once a day; the DEFC description in the tool spec comes from the DB and also
  invalidates the prefix when DEFC rows change.

## Conclusion so far (before the update above)
- Do not adopt the current PoC as-is: moving the date to the user message regresses accuracy (6 fewer strict passes), and the
  cached share is only ~4% of prompt tokens.
- The date only changes daily while the cache TTL is ~5 minutes, so it need not leave the system prompt at all; it only needs to
  sit AFTER the cache checkpoint.

## Next steps
1. Put a `cachePoint` after the tool specs in `toolConfig` (target: cache the ~11k tool tokens).
2. Keep the date in the system prompt, placed after the system-text `cachePoint`, so the cached prefix is static and accuracy
   should match flag off. Add wording to the date text only if time-period leaks recur.
3. Re-run the paired eval (same sample, workers, as-of); success = same pass count as flag off and a much higher cached share.
4. Then: GovCloud TTL/minimum-token/pricing facts, cost per query, recommendation and follow-up tickets
   (see `claude_dev16855_status.md`).

## Caveats
- One model (Nova Pro), one 40-case sample, one day. Claude Sonnet 4.5 was not evaluated.
  (Update 2026-12-15: Claude Sonnet 4.5 was later evaluated on the 40-case sample and all 177 cases, flag off vs on: -79% cost, no
  accuracy loss. See "Claude Sonnet 4.5 eval" in `WRITEUP.md`.)
- 19 of the 40 cases fail with the flag off (baseline); their causes were not investigated here (location cases are already
  excluded from the sample).
- Full test suite on this branch: 3125 passed; 5 failures remain (3 network-dependent, 2 DEFC tests that pass in isolation).
