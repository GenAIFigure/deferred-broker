"""Submit a small batch of fake jobs to a running broker, wait, and print the results.

Usage:
    BROKER_API_TOKEN=... python examples/submit_batch.py [--url http://127.0.0.1:8080]

Only the standard library is used. Jobs that stop in requires_action get one
tool result through /continue, as a client would after running the tool.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from typing import Any

BATCH: list[dict[str, Any]] = [
    {"model": "fake-ok", "deadline_hours": 1},
    {"model": "fake-ok", "deadline_hours": 10},
    {"model": "fake-ok", "deadline_hours": 48},
    {"model": "fake-ok", "deadline_hours": 48, "turns_expected": 3},
    {"model": "fake-tool", "tier": "2h"},
    {"model": "fake-fail", "tier": "8h"},
    {"model": "fake-incomplete", "tier": "2h"},
]
DONE = {"completed", "failed", "cancelled", "incomplete", "requires_continuation"}


def call(url: str, token: str, method: str, path: str, body: Any = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(  # noqa: S310 (the URL is the operator's broker)
        url.rstrip("/") + path,
        data=data,
        method=method,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        sys.exit(f"{method} {path} failed: {exc.code} {exc.read().decode()}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=os.environ.get("BROKER_URL", "http://127.0.0.1:8080"))
    parser.add_argument("--timeout", type=float, default=300.0, help="seconds to wait")
    args = parser.parse_args()
    token = os.environ.get("BROKER_API_TOKEN")
    if not token:
        sys.exit("set BROKER_API_TOKEN")

    ids = []
    for spec in BATCH:
        job = call(args.url, token, "POST", "/jobs", {"provider": "fake", "input": "hello", **spec})
        ids.append(job["id"])
        print(f"submitted {job['id']} {spec['model']:<16} tier={job['tier']:<9} {job['decision']}")

    continued: set[str] = set()
    jobs: dict[str, Any] = {}
    deadline = time.monotonic() + args.timeout
    while time.monotonic() < deadline:
        jobs = {job_id: call(args.url, token, "GET", f"/jobs/{job_id}") for job_id in ids}
        for job_id, job in jobs.items():
            if job["state"] == "requires_action" and job_id not in continued:
                results = [
                    {"call_id": c["call_id"], "output": '{"result": "done"}'}
                    for c in job["turns"][-1]["tool_calls"]
                ]
                # after_turn names the turn these results answer: if another client
                # continued the job first, the broker answers 409 instead of a second turn.
                body = {"after_turn": job["turns"][-1]["seq"], "tool_results": results}
                call(args.url, token, "POST", f"/jobs/{job_id}/continue", body)
                continued.add(job_id)
        if all(job["state"] in DONE for job in jobs.values()):
            break
        time.sleep(2)

    print()
    print(f"{'job':<29} {'model':<16} {'tier':<9} {'state':<16} {'turns':>5} {'savings_usd':>12}")
    for job_id in ids:
        job = jobs[job_id]
        # A turn whose amount is unknown has savings_usd null: show "-" rather than 0.
        savings = [
            t["cost"]["savings_usd"]
            for t in job["turns"]
            if t["cost"] and t["cost"]["savings_usd"] is not None
        ]
        total = f"{sum(float(s) for s in savings):.6f}" if savings else "-"
        print(
            f"{job_id:<29} {job['model']:<16} {job['tier']:<9} {job['state']:<16} "
            f"{len(job['turns']):>5} {total:>12}"
        )
    print()
    print(json.dumps(call(args.url, token, "GET", "/savings"), indent=2))


if __name__ == "__main__":
    main()
