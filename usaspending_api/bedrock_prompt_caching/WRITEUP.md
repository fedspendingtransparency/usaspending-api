# DEV-16855: Bedrock prompt caching for Smart Assist (write-up, recommendation, follow-up tickets), 2026-12-08

Evidence: `interim_findings_history.md` (chronological notes), `README.md` (layout, reproduction), and `usaspending_api/bedrock_prompt_caching/results/dev16855_eval_cache_*`. Model: Nova Pro, us-gov-west-1.

## Summary of answers to the ticket scope
- **Implicit vs explicit:** implicit caching did not engage on Nova Pro or Claude Sonnet 4.5 in us-gov-west-1 (two back-to-back identical
  prefixes of about 1,900-2,200 tokens returned no cache read or write usage; `results/dev16855_probe*.log`). Explicit `cachePoint` is required.
- **Model and region support (explicit):** works in us-gov-west-1 on Nova Pro, Nova Lite, Nova Micro and Claude Sonnet 4.5 (locations
  below). Llama 3 70B/8B accept Converse but return NO_ACCESS for `cachePoint`. Of the 27 catalog models only 6 are invocable with our role
  (`results/probe_bedrock_models.log`), so newer Anthropic, OpenAI, xAI and NVIDIA models could not be tested. GovCloud has no global
  cross-region routing; all tests ran in-region.
- **Limits and TTL:** measured below (minimum prefix, 4 checkpoints, ~5-minute sliding TTL).
- **Pricing:** GovCloud US-West price lists, below (Nova Pro cache read = 25% of input; Claude cache read = 10%, 5-minute write = 125%).
- **Static-first prompt structure and what breaks the prefix:** Converse orders the request tools, system, messages. The dynamic parts
  today are (1) the date/fiscal-year text appended to the system prompt (changes daily), (2) the defCode description, read from the DB
  into the filter_search tool spec (changes when DEFC rows change), and (3) the user query. There are no examples or session data in the
  prompt. The date does not need to move: it changes once a day while the cache lives ~5 minutes. Moving it into the user message
  caused time-period regressions (see `interim_findings_history.md`). The chosen design leaves the system prompt unchanged and puts a short
  static block plus a checkpoint ahead of the query in the first user message.
- **Call sites:** `FilterSearchAssistant` (covered, measured), `QueryReview` (covered, measured), `expand_query` tool (not changed: its
  system prompt plus tool spec are roughly 300 tokens, so caching would save on the order of $0.0002 per call with Nova Pro; not measured).
- **Recommendation (ticket wording): adopt for certain models only.** Adopt on Nova Pro for filter search and query review, behind
  `BEDROCK_PROMPT_CACHE_ENABLED` (default off), after the gates below. Claude Sonnet 4.5 supports caching (including tool checkpoints) but
  was not run on the eval and is not the active assistant.

## Recommendation
**Adopt Bedrock prompt caching for the Smart Assist filter_search assistant on Nova Pro, behind `BEDROCK_PROMPT_CACHE_ENABLED`, but do
not enable it anywhere until the three gates below are cleared.** Technically it works: with a checkpoint in the first user message,
94-96% of prompt tokens are served from cache (12,140 of ~12,700 tokens per call) and uncached input drops 95%.

Gates before enabling:
1. **Cost:** DONE from the AWS price list (cache read is 25% of input; no standard cache-write price listed): about -68% per query on
   the eval prompt. Still confirm cache-write billing in the AWS bill and the production hit rate.
2. **Accuracy:** the 177-case eval is done: 79 passes flag off vs 77 flag on (mean score 94.5% vs 95.2%); 14 cases flip (8 worse, 6
   better), mostly tool-sequence changes caused by the preamble/checkpoint. Decide whether -2 strict passes is acceptable for a ~70%
   cost cut, or try alternative static first-block wording (ticket 1) before enabling.
3. **Traffic:** the cache lives ~5 minutes and each read refreshes it. Enable only where requests arrive often enough to keep the
   prefix warm; otherwise each request pays the cache-write premium.

## Full 177-case eval (`--include-unapproved`, as-of 2026-12-03, 6 workers; `dev16855_eval_cache_{off,on}_full*`)
| | Flag off | Flag on |
|---|---|---|
| Strict passes | 79 / 177 | 77 / 177 |
| Mean eval score | 94.5% | 95.2% |
| Errors | 3 | 1 |
| Converse calls | 308 | 303 |
| Uncached input tokens | 3,907,336 | 152,541 |
| Cache read / write tokens | 0 / 0 | 3,666,280 / 12,140 |
| Cache hit rate | 0% | 95.7% |
| Cost (price list, standard tier) | $3.91 ($0.0221 / case) | $1.18 ($0.0067 / case) = -70% |
| Avg latency / call | 2,808 ms | 2,689 ms (-4%) |

- 14 cases changed pass/fail: 8 PASS -> FAIL (1, 38, 48, 54, 67, 101, 182, 185) and 6 FAIL -> PASS (31, 117, 124, 154, 162, 170);
  two more went ERROR -> FAIL (112, 113). Net -2 passes (-1.1 points), but the mean score is slightly higher.
- Most regressions are tool-sequence changes (tool_passed false): e.g. case 38 sets `setAside` ['SBA'] instead of
  `recipientType` small_business; case 48 sets `setAside` instead of `recipientType`; case 54 adds a keyword and a long recipient list;
  case 101 uses a keyword instead of a PSC filter. The "Search request:" preamble and checkpoint shift tool use for these cases.
- On the 40-case sample the same comparison showed 2 flips each way, and flag-on was deterministic across two runs. Not repeated at
  177 cases, so the 177-case flips are one run each.
- Latency was 4-8% lower or higher depending on the run (sample: +6%, full: -4%), i.e. no reliable latency effect.

## Evidence summary
| | Flag off | Flag on (checkpoint after "Search request:" in first user message) |
|---|---|---|
| Strict passes (40 cases) | 21 (identical in 2 runs) | 21 (identical in 2 runs) |
| Mean eval score | 95.4% | 97.4% (identical in 2 runs) |
| Uncached input tokens | 832,147 | 38,336 |
| Cache hit rate | 0% | 94.3% and 95.7% (2 runs) |
| Avg latency / call | 2,269 and 2,360 ms | 2,455 and 2,465 ms |

- **Noise:** the eval is deterministic here. Two flag-off runs gave the same status for all 40 cases; two flag-on runs did too.
  Therefore the 4 flips versus flag off are real: cases 101 and 38 PASS -> FAIL; 117 and 170 FAIL -> PASS. (101: keyword instead of
  PSC filter; 38: `setAside` ['SBA'] instead of `recipientType` small_business. Cases 117/170 now pass.) Net pass count unchanged.
- **Latency:** flag-on averaged ~2,460 ms vs ~2,315 ms flag-off (about +6%); flag-off varied 4% between its own two runs. Small,
  possibly real; cache reads did not make calls faster here.
- Rejected/failed variants: date moved into the user message (15/40 passes, time-period leaks); `cachePoint` in `toolConfig.tools`
  (Nova rejects it); date after a system-prompt checkpoint (cached only ~510 tokens, 4%).

## Checkpoint locations (empirical probe; docs not readable from this environment)
| Model | system | toolConfig.tools | messages |
|---|---|---|---|
| Nova Pro / Lite / Micro | OK (system text only) | rejected | OK (covers tools + system + messages before it) |
| Claude Sonnet 4.5 | OK (tools + system) | OK (tools only) | OK (tools + system + messages) |

## Cost (AWS price list, GovCloud US-West, Nova Pro, standard tier)
Source: AmazonBedrock bulk price list `index.json` (version 20261204184017, published 2026-12-04), from the AmazonBedrock price list (`index.json`, not committed).
| Item | Price per 1K tokens |
|---|---|
| Input | $0.00096 |
| Output | $0.00384 |
| Cache read | $0.00024 (25% of input) |
| Cache write | no standard-tier SKU in the file (the flex and priority cache-write SKUs list $0.00) |

Measured eval usage (40 cases per run, usage captured per Converse call):
| Run | Calls | Uncached in | Cache read | Cache write | Output | Cost per 40 cases | Per case |
|---|---|---|---|---|---|---|---|
| Flag off (2 runs, identical) | 69 | 875,090 | 0 | 0 | 7,800 | $0.870 | $0.0218 |
| Flag on, v3 (cold start: 1 write) | 70 | 38,336 | 837,660 | 12,140 | 7,916 | $0.280 | $0.0070 |
| Flag on, v3 repeat (warm) | 70 | 38,336 | 849,800 | 0 | 7,916 | $0.271 | $0.0068 |

- **About 68% lower cost per query (about $0.0218 -> about $0.0069)**, roughly $15 saved per 1,000 queries at this prompt size.
- Cache writes were costed at the normal input price (worst case, since no standard cache-write price is listed); at $0 the flag-on
  cost is $0.268 for the first run. Either way writes are not a material factor. Whether cache-write tokens are billed at the input
  rate or free should be confirmed in billing before relying on the miss-case cost.
- Output tokens (~113/call) are unchanged and are about 11% of the flag-on cost (they were about 3.4% of the flag-off cost).
- Assumes the standard on-demand tier; flex/priority/batch tiers have different prices. The eval repeats the same date and prompt, so
  production savings depend on hit rate (see traffic caveat).

## Measured limits (live probe, us-gov-west-1; `dev16855_limits_probe.py`, logs `usaspending_api/bedrock_prompt_caching/results/dev16855_limits_*.log`)
| Limit | Nova Pro | Claude Sonnet 4.5 |
|---|---|---|
| Minimum cacheable prefix | cached at ~130 tokens (smallest size tried; true minimum may be lower) | not cached at 586 tokens, cached at 1,169 (between; consistent with the usual 1,024) |
| Maximum checkpoints per request | 4 (5th rejected: "more than maximum allowable 4 CachePoints") | 4 (5th rejected: "maximum of 4 blocks with cache_control") |
| TTL | ~5 minutes, sliding: hit at 4 min, hit at 8 min (4 min after the last read), miss at 14 min (6 min after the last read); each read refreshes it | same behaviour |
| Checkpoint locations | system, messages (not `toolConfig.tools`) | system, tools, messages |

## Cost for Claude Sonnet 4.5 (price list `AmazonBedrockFoundationModels`, v20261208131252, GovCloud US-West, standard)
Input $3.60, output $18.00, cache read $0.36, cache write 5-min $4.50, cache write 1-hour $7.20 (per 1M tokens). Claude 3.7 Sonnet has
the same rates. Claude Sonnet 5 and 5.5 are also priced in GovCloud ($2.40 / $12.00, read $0.24 / $0.12) but are not invocable by our role.
Unlike Nova Pro (reads at 25% of input, no cache-write premium), Claude reads cost 10% of input and 5-minute writes cost 125%.
- Break-even: a written prefix needs only ~0.3 reads on average to beat no caching, so misses are cheap relative to the savings.
- ESTIMATE ONLY (Claude not run on the eval): with the Nova filter_search token profile (about 12.1k cached prefix per call, 113 output
  tokens), cost per call falls from about $0.048 to about $0.009 (-81%). Claude's tokenizer differs, so treat as indicative.
- Claude Sonnet 4.5 is about 3.75x the Nova Pro input price, so Nova Pro with caching ($0.0067 / case) remains far cheaper.

## Query review (`QueryReview`, Nova Pro), 177 eval queries, flag off vs on (`dev16855_query_review_*`)
Same technique: static preamble + checkpoint, then the query (the tool spec and system prompt precede the messages).
| | Flag off | Flag on |
|---|---|---|
| Uncached input tokens | 608,303 | 4,025 |
| Cache read / write tokens | 0 / 0 | 601,392 / 3,417 |
| Cache hit rate | 0% | 98.8% |
| Cost | $0.609 ($0.0034 / call) | $0.176 ($0.0010 / call) = -71% |
| Avg latency / call | 1,029 ms | 885 ms |
| Verdicts (answerable / rephrase / out of scope) | 135 / 39 / 3 | 136 / 38 / 3 |
- Query review is deterministic (two flag-off runs: 0 verdict and 0 rewrite differences), so the flag-on differences are real: 9
  verdicts and 23 rewrites differ (4 answerable -> rephrase, 5 rephrase -> answerable). There is no ground truth for review
  verdicts in the eval data, so these cannot be scored; a human review of the 9 cases is needed.
- Code: `QueryReview._user_content` (same flag) and per-call usage logging; assistant pk 3 and prompt pk 4 had to be inserted into the
  local dev DB from the fixtures to run this (they were not loaded).

## Production caveats
- The cached prefix = tools + system prompt (including today's date) + "Search request:". It is rewritten once a day (date) and
  whenever DEFC rows change (the defCode description is read from the DB into the tool spec).
- `Message.input_tokens` stores Bedrock's `inputTokens`, which excludes cached tokens: stored input tokens will drop 95% with the flag on.
- Limits above are measured, not read from AWS docs (the docs could not be fetched from this environment); 1-hour TTL options were not tested.
- Claude Sonnet 4.5 (inactive assistant) supports tool checkpoints and cheap cache misses; not run on the eval.

## Proposed follow-up tickets
1. **Preamble sensitivity:** investigate the 8 regressed cases (1, 38, 48, 54, 67, 101, 182, 185); try alternative wording for the
   static first block (or none) and re-run the 177-case eval; repeat the flag-on run to confirm the flips are deterministic.
2. **Cost-per-query reporting:** add cost per query (using input, output and cache read/write prices) to eval reports; confirm the
   cache-write billing rate on a real invoice.
3. **Persist cache usage:** store `cacheReadInputTokens` / `cacheWriteInputTokens` on `Message` (schema change) and include per-call
   input/output/cache tokens and latency in eval reports (today the report shows "N/A").
4. **Per-environment rollout:** enable `BEDROCK_PROMPT_CACHE_ENABLED` per environment starting in dev, with a hit-rate dashboard/alert.
5. **Cache-stability work:** keep the prefix stable (consider cache-friendly handling of the date and the DB-derived defCode text);
   evaluate TTL options and keep-alive against real traffic patterns.
6. **Claude 4.5 comparison:** evaluate tool-level checkpoints on Claude Sonnet 4.5 and re-run the model-support probe as entitlements change.
7. **Review query-review verdict changes:** 9 of 177 verdicts and 23 rewrites differ with the flag on (deterministic); have a person judge
   them, and consider alternative static-block wording.
8. **expand_query:** decide whether caching its ~300-token prefix is worth any change (expected saving is tiny).
9. **Eval determinism note:** document that the eval is deterministic at temperature 0 on this setup, so single runs are a valid
   before/after signal.
