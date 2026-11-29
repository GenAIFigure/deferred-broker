"""The nesting check before parsing a 2xx answer costs far less memory than the parse.

It walks the body in blocks and never materialises one object per string, so its peak
stays small beside the body, while json.loads needs several times the body.
"""

from __future__ import annotations

import json
import random
import tracemalloc

import pytest

from deferred_broker.providers import http as vendor_http

MIB = 1024 * 1024


def peak_of(call) -> int:
    tracemalloc.start()
    try:
        call()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    return peak


def strings_body(size: int) -> bytes:
    return b"[" + b'"ab",' * (size // 5) + b'"ab"]'


def nested_strings_body(size: int) -> bytes:
    return b"[" + b'[""],' * (size // 5) + b'[""]]'


@pytest.mark.parametrize("make", [strings_body, nested_strings_body])
def test_the_depth_check_peaks_far_below_the_parse(make):
    body = make(4 * MIB)
    check = peak_of(lambda: vendor_http._within_depth(body, vendor_http.ANSWER_DEPTH))
    parse = peak_of(lambda: json.loads(body))
    # Splitting the whole body on quotes held about 1.5 times the parse.
    assert check < parse / 8, f"check {check / MIB:.1f} MiB, parse {parse / MIB:.1f} MiB"
    assert check < 2 * MIB, f"check {check / MIB:.1f} MiB"


def depth_of(value: object) -> int:
    if isinstance(value, dict):
        return 1 + max((depth_of(v) for v in value.values()), default=0)
    if isinstance(value, list):
        return 1 + max((depth_of(v) for v in value), default=0)
    return 0


def random_value(rng: random.Random, depth: int) -> object:
    roll = rng.random()
    if depth <= 0 or roll < 0.3:
        text = "".join(rng.choice('ab"\\[]{}\n\u00e9') for _ in range(rng.randint(0, 6)))
        return rng.choice([text, 1, None, True])
    if roll < 0.65:
        return [random_value(rng, depth - 1) for _ in range(rng.randint(0, 3))]
    return {f'k{i}\\"': random_value(rng, depth - 1) for i in range(rng.randint(0, 3))}


@pytest.mark.parametrize("block", [1, 2, 3, 7, 64 * 1024])
def test_the_depth_check_matches_the_real_depth_across_block_edges(monkeypatch, block):
    monkeypatch.setattr(vendor_http, "_DEPTH_BLOCK", block)
    rng = random.Random(block)
    for _ in range(300):
        value = random_value(rng, rng.randint(0, 9))
        body = json.dumps(value, ensure_ascii=rng.random() < 0.5).encode()
        depth = depth_of(value)
        assert vendor_http._within_depth(body, depth), body
        if depth:
            assert not vendor_http._within_depth(body, depth - 1), body
