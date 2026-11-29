# submit_batch.py

A small client of the job API, using only the Python standard library. It submits seven fake jobs with mixed deadlines, tiers and outcomes, answers the tool call of the `fake-tool` job through `POST /jobs/{id}/continue` (with `after_turn`, as a real client would after running the tool), waits until every job is done, and prints a job table and the `/savings` report.

## Run

Start a broker with the fake provider (it is enabled by default), for example as the [quick start](../README.md#quick-start) shows, then:

```sh
export BROKER_API_TOKEN=...   # the broker's token
python3 examples/submit_batch.py                       # broker at http://127.0.0.1:8080
python3 examples/submit_batch.py --url http://127.0.0.1:8081 --timeout 120
```

`--url` defaults to `BROKER_URL` or `http://127.0.0.1:8080`; `--timeout` (default 300 s) bounds the wait and must be a positive number of seconds, otherwise the script stops with usage status 2 before it submits anything. When the wait ends with jobs still active, the script prints the table and the savings report as they stand, then exits with status 1 and the message "timed out after N s; M job(s) not finished: <job id> (<state>), ...". It also exits with an error message, without a traceback, on any HTTP error from the broker or when it cannot reach the broker. It never follows a redirect: every request carries the bearer token, and urllib would copy it onto the redirected request, also to another origin. A redirect stops the script with "redirect to <url> refused: the token is only sent to --url itself"; point `--url` at the broker itself. With the default `BROKER_FAKE_SPEED=60` the batch finishes in about 20 seconds.

## Output

One `submitted` line per job with the chosen tier and the broker's reason, then a table and the savings report. From a run against a fresh database (ids and the long fields shortened):

```text
submitted job_c2f6... fake-ok          tier=soonest   best effort: fake/soonest has no vendor completion target, ...
submitted job_986f... fake-ok          tier=8h        fake/8h plans 8h for 1 turn(s) within 10.0h and is the cheapest of 4 fitting option(s) ...
...
job                           model            tier      state            turns  savings_usd unconfirmed
job_c2f6...                   fake-ok          soonest   completed            1     0.000000           0
job_986f...                   fake-ok          8h        completed            1     0.001120           0
job_5873...                   fake-ok          deferred  completed            1     0.001410           0
job_15af...                   fake-ok          8h        completed            1     0.001120           0
job_f5ce...                   fake-tool        2h        completed            2     0.001200           0
job_850a...                   fake-fail        8h        failed               1            -           1
job_1578...                   fake-incomplete  2h        incomplete           1     0.000840           0
```

- `savings_usd` sums the job's confirmed turns only, as the `/savings` totals do. `-` means the job has no confirmed priced turn.
- `unconfirmed` counts the job's unconfirmed turns. Their cost is an estimate at the requested tier's prices, not savings; `/savings` lists them under `unconfirmed` with `partial_estimate_standard_usd` and `partial_estimate_requested_tier_usd`.
- The fake models are scripted: `fake-ok` completes, `fake-tool` asks for a tool call and completes after the answer, `fake-fail` fails, `fake-incomplete` ends `incomplete`. Their prices are fake prices from the built-in table, not vendor prices.

The API fields are described in [docs/api.md](../docs/api.md) and the savings rules in [docs/savings.md](../docs/savings.md).
