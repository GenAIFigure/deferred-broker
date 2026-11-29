# Tier choice and savings

How the broker picks a tier (`src/deferred_broker/tiers.py`, `choose`) and how it prices turns and reports savings (`src/deferred_broker/pricing.py`, the savings ledger in `src/deferred_broker/store.py`).

## Tier choice

| Provider | Tier | Target per turn | Discount | Models |
|---|---|---|---|---|
| openai | `soonest` | none (best effort) | 0 | any |
| openai | `2h` | 2 h | 30 % | `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra`, `gpt-6-luna` |
| openai | `8h` | 8 h | 40 % | the same four |
| google | `standard` | none (best effort) | 0 | any |
| google | `deferred` | 24 h | 50 % | the 11 models on the Deferred page |
| fake | all five | mirrors the above | mirrors the above | `fake-*` |

Sources and the check date (2026-11-28) are in `src/deferred_broker/tiers.py` and `src/deferred_broker/prices.json`. An [operator price file](configuration.md#operator-price-file) can add models to the `2h`, `8h` and `deferred` lists and limit which models each provider accepts.

Planning assumption: a job with `turns_expected` turns needs at most `target_hours * turns_expected` hours, because each turn starts after the previous one finished and each vendor target applies per request. Candidate tiers whose planned hours fit before the deadline compete on estimated cost; ties go to the shorter target. With `provider: auto` the candidates come from every enabled provider in the model map. The decision and its reason are stored on the job.

OpenAI `soonest` and Google `standard` have no vendor completion target, so they are best effort: they stay candidates for any deadline, but choosing one is reported as such in `decision` ("best effort: openai/soonest has no vendor completion target, so the job has no finish bound"), the job's `worst_case_finish` is `null`, their turns are never flagged `overdue`, and the "no tier meets the deadline" message names a best-effort fastest option as best effort.

The estimate uses `characters / 4` for input tokens and `max_output_tokens` as the output upper bound. One turn is priced and the cost multiplied by `turns_expected`, so per-turn rules such as the long-context rates apply per turn. It is a planning number, not a forecast.


## Savings method

Cost per turn comes from the vendor `usage` of that turn and the price entry (built-in or operator) in force at the time the broker saw the turn finish. Every finished turn is added to a savings ledger exactly once, whatever the provider or the path that ended it, in the same SQLite transaction as the turn update (a turn the startup sweep fails is ledgered in the sweep's transaction): one row per UTC day, provider, tier and model, with exact Decimal sums. `/savings` reads only that ledger. Ledger rows are frozen: a later price table or operator price file does not change them, and a turn that was unpriced when it finished stays unpriced. The same transaction stores the charge on the turn itself, so job detail shows a finished turn's cost as the ledger froze it (`cost_basis` `ledger`); only a turn that is still running is priced from the current table (`cost_basis` `estimate`). Price entries carry `effective_from` (inclusive) and `effective_until` (exclusive), applied at 00:00 UTC. Savings are standard cost minus tier cost. All maths uses `Decimal`; rounding to six decimals happens only on output. The table version (`price_table_date` in `/savings`) is 2026-11-28 and it holds only prices seen on the vendor pages (the fake rows are not vendor prices): the Google entries were checked on 2026-11-28, the four OpenAI window model entries (`gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra`, `gpt-6-luna`) again on 2026-11-29, when their long-context and 12 h cache-write rates were added.

Each finished turn gets one `billing` class, shown with its `cost` on the turn in job detail and used by the ledger; the views and the ledger use the same classification. `usage_basis` says where the turn's usage came from: `final` (a terminal vendor response that the vendor bills), `interim` (a nonterminal response: the turn ended without a final one, for example after a local polling failure), `partial` (some billed work before a failure, amount unknown: a Google failed interaction with model output or function call steps whose response names the Deferred tier), `unbilled` (an outcome the vendor documents as not billed), `not_sent` (the create failed before any request reached the vendor, for example when refreshing the Google credentials failed), `undocumented` (a response with usage whose billing the vendor does not document: an OpenAI failed or cancelled response, a Google cancelled interaction, and a Google failed interaction, with or without steps, whose response does not name the Deferred tier), `uncounted` (no complete token counts: a terminal response without a usage object or without the input or output count, a Google failure without usage outside the rules above, a create whose outcome is unknown, an interrupted create, a create lost to a stop, polling given up without usage, or a token count that is not an integer from 0 to 10^12: a negative, too large, fractional, boolean or text count, or a details object that is not an object; and counts that contradict each other: cached plus cache-write tokens above input tokens, reasoning above output tokens, or an OpenAI TTL breakdown that disagrees with `cache_write_tokens`; the vendor id and the outcome are kept), or `null` while the turn is unfinished and nothing was recorded yet.

| `billing` | When | Counted in `/savings` |
|---|---|---|
| `confirmed` | `usage_basis` `final` and the response names the vendor tier the broker tier is priced at: OpenAI `default` for `soonest`, `2h` and `8h`, Google `deferred` for `deferred`. On a tier without a discount (OpenAI `soonest`, Google `standard`) a response that names no tier is confirmed too. Google documents no value for Standard, so on `standard` any named tier is unconfirmed | `totals` |
| `unconfirmed` | `usage_basis` `interim`, `partial`, `undocumented` or `uncounted`; or a response that names another vendor tier, on every tier, `soonest` and `standard` included; or a discounted tier whose response names no tier. Such a turn is not repriced at the tier the vendor names: the table has no rates for it. A priced unconfirmed turn has the note "estimate at the requested tier's prices; the vendor has not confirmed this amount"; turn `cost` shows the estimate with `savings_usd` and `savings_pct` `null`, because savings come only from confirmed turns, as in `/savings` `totals`; a turn without token counts has cost `null` with note "token count unknown" | `unconfirmed`: the turn count, and the known amounts as `partial_estimate_standard_usd` and `partial_estimate_requested_tier_usd` (estimates, not savings); a turn of unknown amount also in `unknown_amount_turns` |
| `unbilled` | A create the broker never sent (`usage_basis` `not_sent`, on `POST /jobs` or `/continue`; note "not sent to the vendor, so not billed"), or an outcome the vendor documents as not billed (`usage_basis` `unbilled`, with the note below): a create the vendor refused with a definite `4xx` (it started nothing), on `POST /jobs` or `/continue`, and a Google failed interaction without model output or function call steps whose response names the Deferred tier. `cost` is `0.000000` for standard, tier and savings, `savings_pct` `null`, note "not billed: the vendor documents this outcome as not billed" | `unconfirmed.unbilled_turns`, no money |

`billing` is `null` while a turn is unfinished. A failed Google interaction with model output or function call steps but without a usage object is one unconfirmed turn without money. A job counts in `jobs` once, on the day of its first confirmed turn.

| Token class | OpenAI | Google |
|---|---|---|
| Input (minus cached and cache writes) | input rate, discounted | input rate, discounted |
| Cached input | cached rate, not discounted | cached rate, discounted ("on top of the cached rate") |
| Cache writes (30 min, 12 h) | write rate, not discounted | not reported in usage |
| Output | output rate, discounted (reasoning tokens are part of output tokens) | output rate, discounted |
| Thinking | n/a | output rate, discounted |
| Tool use | n/a | input rate, not discounted |

Notes:

- When a model or a needed rate is missing, cost and savings are `null` with `price unknown`. No number is made up.
- `gpt-6.2-astra`, `gpt-6.2-sol`, `gpt-6.1-terra` and `gpt-6-luna` use their long-context rates when a turn's input tokens exceed 272,000: input, cached input, cache writes and output, for the whole request, as the OpenAI model pages say for "more than 272K input tokens" (checked 29 Nov 2026). The window discount is applied on top of the long-context rates. That is an Unverified reading: the OpenAI pricing page states window rates as 30 and 40 percent below Standard and does not exclude long-context requests, but it does not say so explicitly either.
- `gemini-3.1-pro-preview` uses its higher rates when a turn's input tokens exceed 200,000.
- `gemini-3.1-flash-lite` is priced at its text rate; its audio input rate is not modelled.
- Price changes on 1 Dec 2026 (`gemini-4-carbon`, `gemini-4-argon`) and 1 Jan 2027 (`gemini-3.8-flash`, `gemini-3.7-flash`, `gemini-3.6-flash`) are separate table entries.
- Google's "50% credits back on net spend" promotion is a credit, not a list price, and is ignored.
- Google grounding with Google Search or Maps is billed per grounding query on the [pricing page](https://cloud.google.com/model-garden/pricing) (checked 29 Nov 2026), outside token usage. The broker does not count those fees.
- Fake models have their own prices, labelled as fake in the table.

These are list-price savings computed from vendor usage, not invoice figures. Contract discounts, credits and taxes are not applied, unless you put contract prices in an operator price file. Of the vendor billing rules, only the documented unbilled outcomes are modelled (`unbilled` above); OpenAI failed or cancelled responses and Google cancelled interactions with usage, and Google failures outside the Deferred rule, are kept apart as unconfirmed (`undocumented`), because the vendor does not document whether they are billed.
