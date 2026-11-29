"""Live OpenAI test. Skipped unless BROKER_LIVE_OPENAI=1 and OPENAI_API_KEY are set.

Uses the cheapest window model (gpt-6-luna), a tiny prompt, a small output cap
and the 2h window. Set BROKER_LIVE_TIMEOUT_SECONDS to bound the wait (default
7800 s, the 2h target plus margin). Prints usage and the computed savings.

Passes only when the turn completed with exactly the answer "ok" (see
normalised_answer), served at Standard processing (service_tier "default"), with
usage the price table can price. The cap leaves room for reasoning tokens, which
OpenAI counts in the output.
"""

import asyncio
import os
import string
import time

import pytest
from pydantic import SecretStr

from deferred_broker.pricing import PriceTable
from deferred_broker.providers.base import TurnRequest
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import TURN_DONE, JobState

pytestmark = pytest.mark.skipif(
    os.environ.get("BROKER_LIVE_OPENAI") != "1" or not os.environ.get("OPENAI_API_KEY"),
    reason="live test: set BROKER_LIVE_OPENAI=1 and OPENAI_API_KEY",
)

MODEL = "gpt-6-luna"


def normalised_answer(text: str) -> str:
    """The answer stripped, lower case and without trailing punctuation: "Ok." is "ok"."""
    return text.strip().lower().rstrip(string.punctuation)


async def test_two_hour_window_round_trip():
    timeout = float(os.environ.get("BROKER_LIVE_TIMEOUT_SECONDS", "7800"))
    provider = OpenAIProvider(SecretStr(os.environ["OPENAI_API_KEY"]))
    try:
        handle = await provider.submit(
            TurnRequest(
                model=MODEL, tier="2h", input="Reply with the word ok.", max_output_tokens=256
            )
        )
        print(f"submitted {handle.vendor_id} status={handle.status.vendor_status}")
        deadline = time.monotonic() + timeout
        delay = 30.0
        status = handle.status
        while status.state not in TURN_DONE:
            if time.monotonic() > deadline:
                pytest.fail(f"no final status within {timeout:.0f} s (last {status.vendor_status})")
            await asyncio.sleep(delay)
            delay = min(delay * 2, 600)
            status = await provider.fetch(handle.vendor_id)
            print(f"status={status.vendor_status}")
        print(
            f"final={status.vendor_status} tier={status.vendor_tier} usage={status.usage} "
            f"error={status.error} refusal={status.refusal}"
        )
        assert status.state is JobState.COMPLETED, status.error
        assert status.output_text is not None
        assert normalised_answer(status.output_text) == "ok", status.output_text
        assert status.vendor_tier == "default"
        assert status.usage is not None and status.usage.output_tokens > 0
        cost = PriceTable.load_default().cost("openai", MODEL, "2h", status.usage, time.time())
        print(f"cost={cost.as_dict()}")
        assert cost.standard_usd is not None and cost.tier_usd is not None
    finally:
        await provider.aclose()
