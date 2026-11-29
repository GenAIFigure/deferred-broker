"""Submit a small batch of fake jobs to a running broker, wait, and print the results.

Usage:
    BROKER_API_TOKEN=... python examples/submit_batch.py [--url http://127.0.0.1:8080]

Only the standard library is used. Jobs that stop in requires_action get one
tool result through /continue, as a client would after running the tool.
"""

from __future__ import annotations

import argparse
import json
import math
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


class RefuseRedirects(urllib.request.HTTPRedirectHandler):
    """Never follow a redirect: every request carries the broker's bearer token.

    urllib copies request headers, Authorization included, onto the redirected request,
    also when the redirect leads to another origin. The broker never redirects its API
    paths, so a redirect means the URL is wrong (a proxy, another host): stop instead.
    """

    def redirect_request(
        self, req: Any, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> None:
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"redirect to {newurl} refused: the token is only sent to --url itself",
            headers,
            fp,
        )


OPENER = urllib.request.build_opener(RefuseRedirects)


def call(url: str, token: str, method: str, path: str, body: Any = None) -> Any:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(  # noqa: S310 (the URL is the operator's broker)
        url.rstrip("/") + path,
        data=data,
        method=method,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        with OPENER.open(request, timeout=30) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as exc:
        if 300 <= exc.code < 400:
            sys.exit(f"{method} {path} failed: {exc.code} {exc.reason}")
        sys.exit(f"{method} {path} failed: {exc.code} {exc.read().decode()}")
    except (urllib.error.URLError, OSError) as exc:
        # No broker at the URL, or the connection broke: say so without a traceback.
        sys.exit(f"{method} {path} failed: {getattr(exc, 'reason', exc)}")


def positive_seconds(text: str) -> float:
    """The --timeout value: a finite number of seconds above zero."""
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number of seconds: {text!r}") from None
    if not math.isfinite(value) or value <= 0:
        raise argparse.ArgumentTypeError(f"must be a positive number of seconds, not {text!r}")
    return value


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=os.environ.get("BROKER_URL", "http://127.0.0.1:8080"))
    parser.add_argument(
        "--timeout", type=positive_seconds, default=300.0, help="seconds to wait (above 0)"
    )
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
    while True:
        # Read every job at least once, so the table below always has all of them.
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
        left = deadline - time.monotonic()
        if left <= 0:
            break
        time.sleep(min(2.0, left))

    print()
    print(
        f"{'job':<29} {'model':<16} {'tier':<9} {'state':<16} {'turns':>5} "
        f"{'savings_usd':>12} {'unconfirmed':>11}"
    )
    for job_id in ids:
        job = jobs[job_id]
        # Savings count confirmed turns only, as /savings totals do. An unconfirmed
        # turn's cost is an estimate at the requested tier's prices, not savings, so it
        # is counted apart; a turn whose amount is unknown has savings_usd null. A job
        # without a confirmed priced turn shows "-" rather than 0.
        savings = [
            t["cost"]["savings_usd"]
            for t in job["turns"]
            if t["billing"] == "confirmed" and t["cost"] and t["cost"]["savings_usd"] is not None
        ]
        unconfirmed = sum(1 for t in job["turns"] if t["billing"] == "unconfirmed")
        total = f"{sum(float(s) for s in savings):.6f}" if savings else "-"
        print(
            f"{job_id:<29} {job['model']:<16} {job['tier']:<9} {job['state']:<16} "
            f"{len(job['turns']):>5} {total:>12} {unconfirmed:>11}"
        )
    print()
    print(json.dumps(call(args.url, token, "GET", "/savings"), indent=2))
    unfinished = [
        f"{job_id} ({jobs[job_id]['state']})" for job_id in ids if jobs[job_id]["state"] not in DONE
    ]
    if unfinished:
        # The table above is a snapshot, not the batch's result: fail so a caller notices.
        sys.exit(
            f"timed out after {args.timeout:g} s; {len(unfinished)} job(s) not finished: "
            + ", ".join(unfinished)
        )


if __name__ == "__main__":
    main()
