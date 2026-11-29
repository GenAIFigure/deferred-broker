"""examples/submit_batch.py runs as the quick start documents it: against a broker
process with the fake provider, it submits the batch, answers the tool call, waits
until every job is done and prints the job table and the savings report. When the
wait ends with jobs still active it says which and exits nonzero, and it refuses a
timeout that is not a positive number of seconds before it submits anything."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "examples" / "submit_batch.py"
TOKEN = "example-token-0123456789abcdef"
NEVER = 3000  # kept free for other local work


def free_port() -> int:
    while True:
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = int(probe.getsockname()[1])
        if port != NEVER:
            return port


def base_env() -> dict[str, str]:
    env = {"PATH": os.environ.get("PATH", ""), "BROKER_API_TOKEN": TOKEN}
    if "PYTHONPATH" in os.environ:
        env["PYTHONPATH"] = os.environ["PYTHONPATH"]
    return env


@pytest.fixture
def broker(tmp_path: Path) -> Iterator[str]:
    # Fake jobs take 360 simulated seconds; at 600 they finish in under a second.
    yield from start_broker(tmp_path, speed="600")


@pytest.fixture
def slow_broker(tmp_path: Path) -> Iterator[str]:
    # At speed 1 a fake job takes 360 seconds, far longer than the example waits here.
    yield from start_broker(tmp_path, speed="1")


def start_broker(tmp_path: Path, speed: str) -> Iterator[str]:
    port = free_port()
    env = base_env() | {
        "BROKER_DB_PATH": str(tmp_path / "broker.db"),
        "BROKER_FAKE_SPEED": speed,
        "BROKER_POLL_SCAN_SECONDS": "0.2",
    }
    command = [
        sys.executable,
        "-m",
        "uvicorn",
        "deferred_broker.app:create_app",
        "--factory",
        "--workers",
        "1",
        "--host",
        "127.0.0.1",
        "--port",
        str(port),
    ]
    log = tmp_path / "broker.log"
    with log.open("w") as out:
        server = subprocess.Popen(  # noqa: S603
            command, cwd=tmp_path, env=env, stdout=out, stderr=subprocess.STDOUT
        )
    url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 30
        while True:
            try:
                with urllib.request.urlopen(f"{url}/health", timeout=2) as answer:  # noqa: S310
                    if answer.status == 200:
                        break
            except (urllib.error.URLError, ConnectionError, TimeoutError):
                pass
            if server.poll() is not None or time.monotonic() > deadline:
                raise AssertionError(f"broker did not start: {log.read_text()}")
            time.sleep(0.2)
        yield url
    finally:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait(timeout=5)


def test_the_example_finishes_the_batch_and_prints_the_reports(broker: str, tmp_path: Path):
    done = subprocess.run(  # noqa: S603
        [sys.executable, str(EXAMPLE), "--url", broker, "--timeout", "90"],
        cwd=tmp_path,
        env=base_env(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert done.returncode == 0, done.stdout + done.stderr
    lines = done.stdout.splitlines()
    assert sum(line.startswith("submitted job_") for line in lines) == 7
    table = [line for line in lines if line.startswith("job_")]
    assert len(table) == 7
    states = sorted(line.split()[3] for line in table)
    assert states == ["completed"] * 5 + ["failed", "incomplete"]
    tool_job = next(line for line in table if line.split()[1] == "fake-tool")
    assert tool_job.split()[4] == "2"  # the tool call and the turn that answered it
    assert '"totals"' in done.stdout and '"unconfirmed"' in done.stdout


def run_example(url: str, timeout: str, cwd: Path) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, str(EXAMPLE), "--url", url, "--timeout", timeout],
        cwd=cwd,
        env=base_env(),
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_the_example_exits_nonzero_and_names_the_jobs_still_active(
    slow_broker: str, tmp_path: Path
):
    done = run_example(slow_broker, "1", tmp_path)
    assert done.returncode != 0, done.stdout + done.stderr
    submitted = [
        line.split()[1] for line in done.stdout.splitlines() if line.startswith("submitted")
    ]
    assert len(submitted) == 7
    assert "Traceback" not in done.stderr
    # Every job is still active after one second; the message names each of them.
    assert "not finished" in done.stderr
    for job_id in submitted:
        assert job_id in done.stderr


@pytest.mark.parametrize("timeout", ["0", "-5", "nan", "inf", "soon"])
def test_the_example_refuses_a_timeout_that_is_not_a_positive_number(timeout, tmp_path: Path):
    # Refused while the arguments are read, before any request: the URL is never used.
    done = run_example("http://127.0.0.1:9", timeout, tmp_path)
    assert done.returncode == 2, done.stdout + done.stderr
    assert "--timeout" in done.stderr
    assert "Traceback" not in done.stderr
    assert "submitted" not in done.stdout


class Recorder(BaseHTTPRequestHandler):
    """Answers every request with ``answer`` and records the Authorization header."""

    answer: tuple[int, dict[str, str], bytes] = (200, {}, b"{}")
    seen: list[str | None]

    def _reply(self) -> None:
        type(self).seen.append(self.headers.get("Authorization"))
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        status, headers, body = self.answer
        self.send_response(status)
        for name, value in headers.items():
            self.send_header(name, value)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = _reply

    def log_message(self, format, *args):
        return None


def serve(answer: tuple[int, dict[str, str], bytes]) -> tuple[ThreadingHTTPServer, type]:
    handler = type("Handler", (Recorder,), {"answer": answer, "seen": []})
    server = ThreadingHTTPServer(("127.0.0.1", free_port()), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, handler


def test_the_example_does_not_follow_a_redirect_to_another_origin(tmp_path: Path):
    other, other_handler = serve((200, {"Content-Type": "application/json"}, b"{}"))
    target = f"http://127.0.0.1:{other.server_address[1]}/jobs"
    broker, broker_handler = serve((302, {"Location": target}, b""))
    try:
        done = run_example(f"http://127.0.0.1:{broker.server_address[1]}", "5", tmp_path)
    finally:
        broker.shutdown()
        other.shutdown()
    assert done.returncode != 0, done.stdout + done.stderr
    assert "redirect" in done.stderr and target in done.stderr
    assert "Traceback" not in done.stderr
    # The broker saw the token; the other origin saw nothing at all.
    assert broker_handler.seen == [f"Bearer {TOKEN}"]
    assert other_handler.seen == []
