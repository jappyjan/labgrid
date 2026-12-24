"""Concurrent real CLI processes using the real coordinator and reservation queue."""

import contextlib
import errno
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest
import psutil


def cli(*args, check=True):
    return subprocess.run([sys.executable, "-m", "labgrid.remote.client", *args],
                          capture_output=True, text=True, timeout=15, check=check)


@pytest.fixture
def coordinator(tmp_path, monkeypatch):
    # Each run owns its port, even when another suite/coordinator runs locally.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    monkeypatch.setenv("LG_COORDINATOR", f"127.0.0.1:{port}")
    with (tmp_path / "coordinator.log").open("w+") as log:
        process = subprocess.Popen(
            [sys.executable, "-m", "labgrid.remote.coordinator", "-l", f"127.0.0.1:{port}"],
            cwd=tmp_path, stdout=log, stderr=log)
        try:
            deadline = time.monotonic() + 10
            while True:
                assert process.poll() is None
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=.1):
                        break
                except OSError:
                    assert time.monotonic() < deadline
                    time.sleep(.05)
            yield SimpleNamespace(suspend_tree=lambda: process.send_signal(signal.SIGSTOP),
                                  resume_tree=lambda: process.send_signal(signal.SIGCONT))
        finally:
            process.send_signal(signal.SIGCONT)
            process.terminate()
            process.wait(timeout=15)


@pytest.fixture
def places(coordinator):
    for name in ("reader-a", "reader-b"):
        cli("-p", name, "create")
        cli("-p", name, "set-tags", "board=reader")
    yield
    for name in ("reader-a", "reader-b"):
        cli("-p", name, "release", "--kick", check=False)
        cli("-p", name, "delete")


def fail(function, error, times=None):
    """Client-side source making os.<function> raise error (source text), optionally only the first times calls."""
    return (f"def {function}(*args, real=os.{function}, calls=[]):\n"
            f"    calls.append(args)\n"
            f"    if {times!r} is None or len(calls) <= {times!r}:\n"
            f"        raise {error}\n"
            f"    return real(*args)\n"
            f"os.{function} = {function}\n")


def start(tmp_path, name, *, place=None, code="import time; time.sleep(60)", timeout=10,
          inject=None):
    marker = tmp_path / f"{name}.json"
    script = ("import os,json; from pathlib import Path; "
              f"Path({str(marker)!r}).write_text(json.dumps(dict(os.environ, CHILD_PID=str(os.getpid())))); " + code)
    args = ["-p", place] if place else []
    client = ["-m", "labgrid.remote.client"]
    if inject is not None:
        # Linux does not report EPERM for a finished process group, so failures are injected.
        client = ["-c", "import os\n" + inject + "from labgrid.remote.client import main\nmain()"]
    process = subprocess.Popen(
        [sys.executable, *client, *args, "session",
         "--filter", "board=reader", "--purpose", name, "--artifacts", str(tmp_path),
         "--wait-timeout", str(timeout), "--", "python", "-c", script],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    return process, marker


def ready(process, marker):
    deadline = time.monotonic() + 12
    while not marker.exists():
        assert process.poll() is None, process.communicate()
        assert time.monotonic() < deadline
        time.sleep(.05)
    return json.loads(marker.read_text())


def stop(process):
    if process.poll() is None:
        process.terminate()
    return process.communicate(timeout=12)


def assert_free():
    for name in ("reader-a", "reader-b"):
        assert "acquired: None" in cli("-p", name, "show").stdout
    assert not cli("reservations").stdout.strip()


def test_parallel_sessions_queue_and_identity(places, tmp_path):
    first, marker = start(tmp_path, "first", place="reader-a")
    processes = [first]
    try:
        identity = ready(first, marker)
        # Same host/user outside the session cannot borrow or release its claim.
        assert cli("-p", "reader-a", "release", check=False).returncode == 1
        second, marker2 = start(tmp_path, "second", place="reader-a")
        processes.append(second)
        third, marker3 = start(tmp_path, "third")
        processes.append(third)
        other = ready(third, marker3)
        assert other["LG_PLACE"] == "reader-b"
        assert identity["LG_USERNAME"] != other["LG_USERNAME"]
        assert identity["LG_ARTIFACTS"] != other["LG_ARTIFACTS"]
        assert not marker2.exists()
        stop(first)
        queued = ready(second, marker2)
        assert queued["LG_PLACE"] == "reader-a"
        assert queued["LG_USERNAME"] != identity["LG_USERNAME"]
    finally:
        for process in processes:
            stop(process)
    assert_free()


@pytest.mark.parametrize("outcome", ["success", "failure", "sigint", "sigterm", "claim-lost"])
def test_session_lifecycle(places, tmp_path, outcome):
    code = "raise SystemExit(7)" if outcome == "failure" else "pass" if outcome == "success" else "import time; time.sleep(60)"
    process, marker = start(tmp_path, outcome, place="reader-a", code=code)
    try:
        env = ready(process, marker)
        if outcome in ("sigint", "sigterm"):
            process.send_signal(signal.SIGINT if outcome == "sigint" else signal.SIGTERM)
        elif outcome == "claim-lost":
            cli("-p", "reader-a", "release", "--kick")
        stdout, stderr = process.communicate(timeout=15)
        expected = {"success": 0, "failure": 7, "sigint": 130, "sigterm": 143}
        if outcome in expected:
            assert process.returncode == expected[outcome], (stdout, stderr)
        else:
            assert process.returncode != 0
        assert not psutil.pid_exists(int(env["CHILD_PID"]))
        metadata = json.loads((Path(env["LG_ARTIFACTS"]) / "session.json").read_text())
        assert metadata["purpose"] == outcome
        assert metadata["state"] == "finished"
    finally:
        stop(process)
    assert_free()


@pytest.mark.parametrize("outcome,killpg_errno", [
    ("success", errno.EPERM),
    ("failure", errno.EPERM),
    ("failure", errno.ESRCH),
    ("failure", errno.EINVAL),
    ("sigterm", errno.EPERM),
    ("sigterm", errno.EINVAL),
])
def test_session_releases_when_killpg_fails(places, tmp_path, outcome, killpg_errno):
    code = {"success": "pass", "failure": "raise SystemExit(7)", "sigterm": "import time; time.sleep(60)"}[outcome]
    inject = fail("killpg", f"OSError({int(killpg_errno)}, 'injected killpg failure')")
    process, marker = start(tmp_path, outcome, place="reader-a", code=code, inject=inject)
    try:
        env = ready(process, marker)
        if outcome == "sigterm":
            process.send_signal(signal.SIGTERM)
        stdout, stderr = process.communicate(timeout=15)
        assert process.returncode == {"success": 0, "failure": 7, "sigterm": 143}[outcome], (stdout, stderr)
        assert "Traceback" not in stderr
        # An unsignallable group must not leave the running command behind.
        assert not psutil.pid_exists(int(env["CHILD_PID"]))
        note = "Not permitted to signal the command's process group"
        assert stderr.count(note) == (outcome == "sigterm" and killpg_errno == errno.EPERM)
        assert ("Session cleanup warning" in stderr) == (killpg_errno == errno.EINVAL)
        metadata = json.loads((Path(env["LG_ARTIFACTS"]) / "session.json").read_text())
        assert metadata["state"] == "finished"
        if outcome != "sigterm":
            assert metadata["exit_code"] == process.returncode
        assert ("cleanup_warning" in metadata) == (killpg_errno == errno.EINVAL)
    finally:
        stop(process)
    assert_free()


def kill_session(process, env):
    """Stop a session client and its command that the client could not stop."""
    if process.poll() is None:
        process.kill()
    if env:
        with contextlib.suppress(ProcessLookupError):
            os.kill(int(env["CHILD_PID"]), signal.SIGKILL)
    return process.communicate(timeout=12)


def test_session_releases_when_command_cannot_be_signalled(places, tmp_path):
    # Only the session's SIGTERM and SIGKILL fail: asyncio's own transport cleanup may signal it later.
    inject = fail("killpg", "PermissionError(1, 'injected')") + fail("kill", "PermissionError(1, 'injected')", times=2)
    process, marker = start(tmp_path, "unkillable", place="reader-a", inject=inject)
    env = None
    try:
        env = ready(process, marker)
        process.send_signal(signal.SIGTERM)
        # The surviving command keeps the client's pipes open, so wait for the client first.
        assert process.wait(timeout=25) == 143
    finally:
        _, stderr = kill_session(process, env)
    assert "Traceback" not in stderr
    assert "Task was destroyed" not in stderr
    metadata = json.loads((Path(env["LG_ARTIFACTS"]) / "session.json").read_text())
    assert metadata["state"] == "finished"
    assert "cannot signal the command with SIGTERM" in metadata["cleanup_warning"]
    assert "did not exit after SIGKILL" in metadata["cleanup_warning"]
    assert_free()


def test_session_releases_when_stopping_fails_unexpectedly(places, tmp_path):
    inject = fail("killpg", "RuntimeError('injected')")
    process, marker = start(tmp_path, "unexpected", place="reader-a", code="raise SystemExit(7)", inject=inject)
    env = None
    try:
        env = ready(process, marker)
        assert process.wait(timeout=15) == 7
    finally:
        _, stderr = kill_session(process, env)
    assert "Traceback" not in stderr
    assert "Task was destroyed" not in stderr
    metadata = json.loads((Path(env["LG_ARTIFACTS"]) / "session.json").read_text())
    assert metadata["state"] == "finished"
    assert "stopping the command failed: RuntimeError" in metadata["cleanup_warning"]
    assert_free()


def test_killed_parent_requires_explicit_recovery(places, tmp_path):
    process, marker = start(tmp_path, "killed", place="reader-a")
    env = ready(process, marker)
    try:
        process.kill()
        process.wait(timeout=5)
        assert env["LG_USERNAME"] in cli("-p", "reader-a", "show").stdout
        contender, marker2 = start(tmp_path, "blocked", place="reader-a", timeout=.5)
        contender.communicate(timeout=15)
        assert contender.returncode == 1
        assert not marker2.exists()
    finally:
        # Deliberate operator recovery stops the orphaned operation first.
        os.killpg(int(env["CHILD_PID"]), signal.SIGKILL)
        cli("cancel-reservation", env["LG_TOKEN"])
        cli("-p", "reader-a", "release", "--kick")
        process.communicate(timeout=10)
    assert_free()


def test_wait_timeout_cleans_reservation_without_releasing_owner(places, tmp_path):
    first, marker = start(tmp_path, "owner", place="reader-a")
    try:
        env = ready(first, marker)
        second, marker2 = start(tmp_path, "timeout", place="reader-a", timeout=.5)
        stdout, stderr = second.communicate(timeout=15)
        assert second.returncode == 1, (stdout, stderr)
        assert "timed out" in stderr
        assert not marker2.exists()
        assert env["LG_USERNAME"] in cli("-p", "reader-a", "show").stdout
        # The timed out request is gone; the owner's reservation remains.
        assert cli("reservations").stdout.count("Reservation '") == 1
    finally:
        stop(first)
    assert_free()


def test_interrupt_during_cleanup_still_releases(places, coordinator, tmp_path):
    process, marker = start(tmp_path, "cleanup-interrupt", place="reader-a",
                            code="import time; time.sleep(.5)")
    ready(process, marker)
    try:
        # Child finishes while cleanup's coordinator RPC cannot complete.
        coordinator.suspend_tree()
        time.sleep(1)
        assert process.poll() is None
        process.terminate()
    finally:
        coordinator.resume_tree()
    stdout, stderr = process.communicate(timeout=15)
    assert process.returncode == 143, (stdout, stderr)
    assert_free()


@pytest.mark.parametrize("seconds", [
    12,  # one call times out
    20,  # the keepalive pings time out as well and close the update stream
])
def test_session_survives_slow_coordinator(places, coordinator, tmp_path, seconds):
    running, marker = start(tmp_path, "running", place="reader-a")
    processes = [running]
    try:
        ready(running, marker)
        waiting, waiting_marker = start(tmp_path, "waiting", place="reader-a", timeout=90)
        processes.append(waiting)
        deadline = time.monotonic() + 10
        while cli("reservations").stdout.count("Reservation '") < 2:
            assert time.monotonic() < deadline
        coordinator.suspend_tree()
        time.sleep(seconds)
        coordinator.resume_tree()
        time.sleep(12)  # gRPC waits a few seconds before it connects again
        assert running.poll() is None, running.communicate()
        assert waiting.poll() is None, waiting.communicate()
        assert not waiting_marker.exists()
        _, stderr = stop(running)
        assert "Coordinator is not answering" in stderr
        assert "Coordinator is answering again" in stderr
        ready(waiting, waiting_marker)
        assert "Coordinator is answering again" in stop(waiting)[1]
    finally:
        coordinator.resume_tree()
        for process in processes:
            stop(process)
    assert_free()


def test_session_notices_claim_lost_while_disconnected(places, coordinator, tmp_path):
    process, marker = start(tmp_path, "kicked", place="reader-a")
    try:
        env = ready(process, marker)
        # Only this client is cut off: the coordinator gives its place away meanwhile.
        process.send_signal(signal.SIGSTOP)
        cli("-p", "reader-a", "release", "--kick")
        time.sleep(27)  # until the coordinator's keepalive pings have closed the connection
        process.send_signal(signal.SIGCONT)
        _, stderr = process.communicate(timeout=30)
        assert process.returncode == 1, stderr
        assert "session lost its claim" in stderr
        assert not psutil.pid_exists(int(env["CHILD_PID"]))
    finally:
        process.send_signal(signal.SIGCONT)
        stop(process)
    assert_free()


def test_session_stops_when_coordinator_stays_unreachable(places, coordinator, tmp_path):
    inject = "import labgrid.remote.session\nlabgrid.remote.session.COORDINATOR_GRACE = 1\n"
    process, marker = start(tmp_path, "unreachable", place="reader-a", inject=inject)
    try:
        env = ready(process, marker)
        coordinator.suspend_tree()
        deadline = time.monotonic() + 15
        while psutil.pid_exists(int(env["CHILD_PID"])):
            assert time.monotonic() < deadline, "the command kept running without a coordinator"
            time.sleep(.1)
        coordinator.resume_tree()
        _, stderr = process.communicate(timeout=15)
        assert process.returncode == 1, stderr
        assert "coordinator did not answer for" in stderr
        metadata = json.loads((Path(env["LG_ARTIFACTS"]) / "session.json").read_text())
        assert metadata["state"] == "finished"
    finally:
        coordinator.resume_tree()
        stop(process)
    assert_free()
