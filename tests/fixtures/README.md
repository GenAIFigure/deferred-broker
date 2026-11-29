# Vendor fixtures

Recorded fixtures are copied from the vendor documentation samples, as shown on the page, on the date in each table row (2026-11-28 unless stated). One edit applies to the sample text in the OpenAI get and cancel samples and the derived fixtures built from them (`get_completed.json`, `cancel_cancelled.json`, `derived_get_incomplete.json`, `derived_get_cached_usage.json`): the em dash (U+2014) after "Thoughts emerge in data streams" is replaced with a comma. No other character of the sample text was changed.

Derived fixtures have no JSON sample on the vendor pages. They are built from a copied sample plus the field list in the API reference, and every invented value reads `derived` or `derived example`. They test the adapter mapping only; they are not evidence of vendor behaviour.

## OpenAI

| File | Kind | Source | Date |
|---|---|---|---|
| `openai/create_request.json` | copied | https://developers.openai.com/api/docs/guides/background | 2026-11-28 |
| `openai/get_completed.json` | copied | https://developers.openai.com/api/docs/api-reference/responses/get | 2026-11-28 |
| `openai/cancel_cancelled.json` | copied | https://developers.openai.com/api/docs/api-reference/responses/cancel | 2026-11-28 |
| `openai/webhook_delivery_body.json` | copied | https://developers.openai.com/api/docs/guides/webhooks | 2026-11-28 |
| `openai/webhook_response_completed.json` | copied | https://developers.openai.com/api/docs/api-reference/webhook-events/response/completed | 2026-11-28 |
| `openai/webhook_response_cancelled.json` | copied | https://developers.openai.com/api/docs/api-reference/webhook-events/response/completed | 2026-11-28 |
| `openai/webhook_response_failed.json` | copied | https://developers.openai.com/api/docs/api-reference/webhook-events/response/completed | 2026-11-28 |
| `openai/webhook_response_incomplete.json` | copied | https://developers.openai.com/api/docs/api-reference/webhook-events/response/completed | 2026-11-28 |
| `openai/derived_create_queued.json` | derived: get sample with `status: queued`, empty `output`, `usage: null` | https://developers.openai.com/api/docs/api-reference/responses/create | 2026-11-28 |
| `openai/derived_get_function_call.json` | derived: `function_call` output item from the reference field list | https://developers.openai.com/api/docs/api-reference/responses/create | 2026-11-28 |
| `openai/derived_get_incomplete.json` | derived: `status: incomplete`, `incomplete_details.reason` | https://developers.openai.com/api/docs/api-reference/responses/create | 2026-11-28 |
| `openai/derived_get_failed.json` | derived: `status: failed`, `error` object with documented code `server_error` | https://developers.openai.com/api/docs/api-reference/responses/create | 2026-11-28 |
| `openai/derived_get_cached_usage.json` | derived: `usage` with every documented detail field filled | https://developers.openai.com/api/docs/api-reference/responses/create | 2026-11-28 |
| `openai/function_tool.json` | copied: the `tools` list of the Python sample, written as JSON (`True`/`False` as `true`/`false`) | https://developers.openai.com/api/docs/guides/function-calling | 2026-11-29 |
| `openai/derived_get_function_calls_guide.json` | derived from the documented sample: `get_completed.json` with `output` replaced by the three `function_call` items of "Sample response with multiple function calls" | https://developers.openai.com/api/docs/guides/function-calling | 2026-11-29 |

## Google

| File | Kind | Source | Date |
|---|---|---|---|
| `google/create_request.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/create_response.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/get_completed.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/followup_request.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/followup_response.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/cancel_response.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/cancel_response_reference.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api | 2026-11-28 |
| `google/usage_deep_research.json` | copied | https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api | 2026-11-28 |
| `google/sse_completed_interaction.json` | copied: data of the `interaction.completed` event | https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api | 2026-11-28 |
| `google/derived_get_requires_action.json` | derived: `function_call` step from the FunctionCallStep field list | https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api | 2026-11-28 |
| `google/derived_get_failed_errors.json` | derived: `errors` array as in the reference resource | https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api | 2026-11-28 |
| `google/derived_get_failed_error.json` | derived: singular `error` object as on the Deferred page | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/derived_error_aborted.json` | derived: HTTP error body with the documented code `aborted` | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier | 2026-11-28 |
| `google/function_tool.json` | copied: `stock_tool` of the Python function calling sample, written as JSON | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/capabilities/interactions/developer-guide | 2026-11-29 |
| `google/derived_get_requires_action_stock.json` | derived from the documented sample: a `requires_action` interaction with one `function_call` step (FunctionCallStep fields) for the `get_stock_price` call of the function calling sample; ids read `derived` | https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/capabilities/interactions/developer-guide | 2026-11-29 |
