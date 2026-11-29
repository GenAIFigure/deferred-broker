# Roadmap

Planned work, taken from the open points in [docs/limits.md](docs/limits.md) and the decisions made for 1.3.0. No dates are committed. An item moves when it is picked up; a change of plan is recorded here and in the [CHANGELOG](CHANGELOG.md). To propose an item, open an issue (see [CONTRIBUTING](CONTRIBUTING.md#how-to-propose-a-change)).

## Now

- Publish 1.3.0 as the first public release: the tag, the GitHub release with the sdist and wheel, and the repository settings for private vulnerability reporting, branch protection and code scanning.
- Run the live vendor tests (`tests/live/`) against OpenAI and Google for this release, and record the vendor tier values seen in live responses (OpenAI `default`, Google `deferred`), which so far come from documentation and samples only.

## Next

- Machine-readable error codes next to the `detail` text, so a client can react to a specific `409` (for example an unknown create outcome on `/continue`) without matching a phrase. This changes the error format of the whole API and needs a design first.
- Check `vendor_options` values for known credential formats, as tool declarations already are.
- Decide how to handle a `webhook_url` that carries a secret in its path or query: refuse it with the tool URL rules, or keep accepting it and keep it out of job detail. Both change behaviour; the trade-off is that the opaque-run rule also refuses some legitimate receiver ids.
- Confirm against a live response what a Google Standard response names as its `service_tier`, so `standard` turns that name it can be confirmed (a one-line change in `pricing.py`).

## Later

- Pin the build backend and its build dependencies by file hash once uv supports build hashes outside preview.
- Revisit the raw-size budget for compressed vendor answers (the limit plus an eighth plus 128 KiB) if a vendor answer is ever refused by it while its decoded size fits.
