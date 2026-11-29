# Examples

| Example | What it shows | Exercised by |
|---|---|---|
| [`submit_batch.py`](submit_batch.README.md) | A client of the job API: submit a mixed batch to the fake provider, answer a tool call through `/continue`, wait, print the jobs and the `/savings` report | `tests/examples/test_submit_batch_example.py` (a broker process on a free port) |
| [`prices.operator.example.json`](operator_prices.README.md) | An operator price file: a dated price change, a contract price, a model added to a tier, an allowlist of models | `tests/examples/test_operator_price_example.py`, `tests/unit/test_price_file.py`, `tests/api/test_operator_prices.py` |

The examples need no vendor key. CI runs every test above on each push.
