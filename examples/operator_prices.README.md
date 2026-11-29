# prices.operator.example.json

An operator price file for `BROKER_PRICE_FILE`. It shows the four things such a file can do:

- add a model with a dated price change: `gpt-6.3-example` has one price until 2027-01-01 and another from then on;
- override a built-in model with a contract price: `gemini-3.5-flash` at the prices of a contract reference instead of a URL;
- add a model to a tier with a fixed model list: `tier_models` adds `gpt-6.3-example` to `openai/2h`;
- limit the models a provider accepts at `POST /jobs`: `allowed_models` for `openai`.

The model id and the prices are illustrative, not vendor facts.

## Use

```sh
BROKER_PRICE_FILE=examples/prices.operator.example.json BROKER_API_TOKEN=... \
  uv run --locked uvicorn deferred_broker.app:create_app --factory --workers 1 --port 8080
```

In the container, mount the file read-only (for example at `/config/prices.json`) and set `BROKER_PRICE_FILE` to that path. The file is validated at startup together with the built-in `prices.json`; a startup log line `prices loaded` gives the operator version and the number of models overridden and added, without prices. Any problem stops the start and names the place and the rule, never a price value.

The keys, the override rule and every validation rule are in [docs/configuration.md](../docs/configuration.md#operator-price-file).
