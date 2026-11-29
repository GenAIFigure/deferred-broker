"""Live Google Deferred test. Skipped unless BROKER_LIVE_GOOGLE=1, GOOGLE_PROJECT_ID and
GOOGLE_ACCESS_TOKEN are set. Deferred turns target 24 h; set BROKER_LIVE_TIMEOUT_SECONDS
to bound the wait (default 90000 s). Prints usage and the computed savings.

Passes only when the turn completed with exactly the answer "ok" (see
normalised_answer) on the Deferred tier (service_tier "deferred"), with usage the
price table can price. The output cap leaves room for thinking tokens.
"""

import asyncio
import os
import string
import time

import pytest
from pydantic import SecretStr

from deferred_broker.pricing import PriceTable
from deferred_broker.providers.base import TurnRequest
from deferred_broker.providers.google import GoogleProvider, StaticToken
from deferred_broker.states import TURN_DONE, JobState

pytestmark = pytest.mark.skipif(
    os.environ.get("BROKER_LIVE_GOOGLE") != "1"
    or not os.environ.get("GOOGLE_PROJECT_ID")
    or not os.environ.get("GOOGLE_ACCESS_TOKEN"),
    reason="live test: set BROKER_LIVE_GOOGLE=1, GOOGLE_PROJECT_ID and GOOGLE_ACCESS_TOKEN",
)

MODEL = "gemini-3.1-flash-lite"


def normalised_answer(text: str) -> str:
    """The answer stripped, lower case and without trailing punctuation: "Ok." is "ok"."""
    return text.strip().lower().rstrip(string.punctuation)


async def test_deferred_round_trip():
    timeout = float(os.environ.get("BROKER_LIVE_TIMEOUT_SECONDS", "90000"))
    provider = GoogleProvider(
        os.environ["GOOGLE_PROJECT_ID"], StaticToken(SecretStr(os.environ["GOOGLE_ACCESS_TOKEN"]))
    )
    try:
        handle = await provider.submit(
            TurnRequest(
                model=MODEL,
                tier="deferred",
                input="Reply with the word ok.",
                max_output_tokens=256,
            )
        )
        print(f"submitted {handle.vendor_id} status={handle.status.vendor_status}")
        deadline = time.monotonic() + timeout
        delay = 60.0
        status = handle.status
        while status.state not in TURN_DONE:
            if time.monotonic() > deadline:
                pytest.fail(f"no final status within {timeout:.0f} s (last {status.vendor_status})")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 900)
            status = await provider.fetch(handle.vendor_id)
            print(f"status={status.vendor_status}")
        print(
            f"final={status.vendor_status} tier={status.vendor_tier} usage={status.usage} "
            f"error={status.error}"
        )
        assert status.state is JobState.COMPLETED, status.error
        assert status.output_text is not None
        assert normalised_answer(status.output_text) == "ok", status.output_text
        assert status.vendor_tier == "deferred"
        assert status.usage is not None and status.usage.output_tokens > 0
        cost = PriceTable.load_default().cost(
            "google", MODEL, "deferred", status.usage, time.time()
        )
        print(f"cost={cost.as_dict()}")
        assert cost.standard_usd is not None and cost.tier_usd is not None
    finally:
        await provider.aclose()
