"""A native reservation and claim scoped to one foreground command."""

import asyncio
import contextlib
import json
import os
from pathlib import Path
import signal
import sys
import time

import grpc

from .common import Reservation, ReservationState, TAG_KEY, TAG_VAL
from .generated import labgrid_coordinator_pb2


# Seconds the coordinator may stay slow or unreachable before a session gives up. The reservation
# survives that: it does not expire while the place is claimed, and only 60 s after the last poll while waiting.
COORDINATOR_GRACE = 30


class CoordinatorUnavailable(Exception):
    """The update stream is closed and cannot be reopened right now."""


class CoordinatorGrace:
    """Lets repeated coordinator calls fail for up to COORDINATOR_GRACE seconds in a row."""

    def __init__(self, note, user_error):
        self.note = note
        self.user_error = user_error
        self.last_answer = time.monotonic()
        self.failing = False

    @contextlib.contextmanager
    def tolerate(self):
        try:
            yield
        except (grpc.aio.AioRpcError, asyncio.TimeoutError, CoordinatorUnavailable) as error:
            reason = "connection lost" if isinstance(error, CoordinatorUnavailable) else "no answer in time"
            if isinstance(error, grpc.aio.AioRpcError):
                if error.code() not in (grpc.StatusCode.DEADLINE_EXCEEDED, grpc.StatusCode.UNAVAILABLE):
                    raise
                reason = error.code().name
            silence = time.monotonic() - self.last_answer
            if silence >= COORDINATOR_GRACE:
                raise self.user_error(f"coordinator did not answer for {silence:.0f} s ({reason})") from error
            if not self.failing:
                self.note(f"Coordinator is not answering ({reason}); retrying for up to {COORDINATOR_GRACE} s")
            self.failing = True
        else:
            if self.failing:
                self.note("Coordinator is answering again")
            self.failing = False
            self.last_answer = time.monotonic()


async def run_session(session, *, user_error, command_error):

    args = session.args
    filters = {}
    for pair in args.filter:
        key, separator, value = pair.partition("=")
        if not separator or not TAG_KEY.match(key) or not TAG_VAL.match(value):
            raise user_error(f"invalid reservation filter: {pair!r}")
        filters[key] = value
    if args.place:
        filters["name"] = session.get_place(args.place).name

    artifacts = Path(args.artifacts).resolve() / args.session_id
    artifacts.mkdir(parents=True, mode=0o700)
    owner = f"{session.gethostname()}/{session.getuser()}"
    metadata = {
        "id": args.session_id,
        "owner": owner,
        "purpose": args.purpose,
        "coordinator": session.address,
        "state": "waiting",
        "started": time.time(),
    }

    def record():
        temporary = artifacts / "session.json.tmp"
        temporary.write_text(json.dumps(metadata, indent=2) + "\n")
        temporary.replace(artifacts / "session.json")

    def note(message):
        # A lost terminal must not turn a note into a failed cleanup.
        with contextlib.suppress(OSError, ValueError):
            print(message, file=sys.stderr, flush=True)

    def warn(message):
        metadata["cleanup_warning"] = "; ".join(filter(None, [metadata.get("cleanup_warning"), message]))
        note(f"Session cleanup warning: {message}")

    async def update_places():
        """Wait until all pending place updates have arrived, on a new stream if the old one was closed."""
        connected = not session.stopping.is_set() and await session.sync_with_coordinator()
        if not connected and not await session.reconnect():
            raise CoordinatorUnavailable()

    record()
    print(f"Session {args.session_id}: {args.purpose}\nArtifacts: {artifacts}", file=sys.stderr, flush=True)
    token = place = process = None
    tasks = []
    attempted = False
    try:
        # Shield creation so cancellation cannot lose the token before cleanup.
        creation = asyncio.ensure_future(
            session.stub.CreateReservation(
                labgrid_coordinator_pb2.CreateReservationRequest(
                    filters={"main": labgrid_coordinator_pb2.Reservation.Filter(filter=filters)}
                ),
                timeout=10,
            )
        )
        try:
            response = await asyncio.shield(creation)
        finally:
            response = await creation
            token = response.reservation.token
            metadata["reservation"] = token
            record()

        deadline = time.monotonic() + args.wait_timeout
        grace = CoordinatorGrace(note, user_error)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise user_error("timed out waiting for a matching place")
            response = None
            with grace.tolerate():
                response = await session.stub.PollReservation(
                    labgrid_coordinator_pb2.PollReservationRequest(token=token), timeout=min(10, remaining)
                )
            if response is None:
                await asyncio.sleep(min(1, remaining))
                continue
            reservation = Reservation.from_pb2(response.reservation)
            if reservation.state is ReservationState.allocated:
                (place,) = reservation.allocations["main"]
                break
            if reservation.state is not ReservationState.waiting:
                raise user_error(f"reservation entered state {reservation.state.name}")
            await asyncio.sleep(min(1, remaining))

        while True:
            with grace.tolerate():
                await asyncio.wait_for(update_places(), timeout=10)
                break
            await asyncio.sleep(1)
        metadata["place"] = place
        record()
        attempted = True
        await asyncio.wait_for(session._acquire_place(place), timeout=max(0.001, deadline - time.monotonic()))
        metadata.update(place=place, state="running")
        record()
        child_env = os.environ.copy()
        # Children use the same installed client and Python dependencies, even
        # when this executable was launched through a uv tool installation.
        child_env["PATH"] = str(Path(sys.executable).parent) + os.pathsep + child_env.get("PATH", "")
        child_env.update(
            LG_SESSION_ID=args.session_id,
            LG_SESSION_PURPOSE=args.purpose,
            LG_PLACE=place,
            LG_TOKEN=token,
            LG_COORDINATOR=session.address,
            LG_ARTIFACTS=str(artifacts),
        )
        if args.config:
            child_env["LG_ENV"] = str(Path(args.config).resolve())
        spawning = asyncio.create_task(
            asyncio.create_subprocess_exec(*args.child, env=child_env, start_new_session=True)
        )
        try:
            process = await asyncio.shield(spawning)
        finally:
            # A signal during spawn must not lose a running child's process group.
            process = await spawning

        async def keepalive():
            grace = CoordinatorGrace(note, user_error)
            while True:
                await asyncio.sleep(1)
                with grace.tolerate():
                    await session.stub.PollReservation(
                        labgrid_coordinator_pb2.PollReservationRequest(token=token), timeout=10
                    )
                    await asyncio.wait_for(update_places(), timeout=10)
                    if session.get_place(place).acquired != owner:
                        raise user_error("session lost its claim; stopping child command")

        tasks = [asyncio.create_task(process.wait()), asyncio.create_task(keepalive())]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
        metadata["exit_code"] = process.returncode
        if process.returncode:
            code = process.returncode if process.returncode > 0 else 128 - process.returncode
            raise command_error("session command failed", code)
    finally:
        noted = []

        def signal_group(signum):
            name = signal.Signals(signum).name
            try:
                os.killpg(process.pid, signum)
                return
            except ProcessLookupError:
                return
            except PermissionError:
                # macOS reports EPERM, not ESRCH, for a group that has already finished.
                if process.returncode is not None:
                    return
                if not noted:
                    noted.append(signum)
                    note("Not permitted to signal the command's process group; stopping the command")
            except OSError as error:
                warn(f"cannot signal the command's process group with {name}: {error}")
                if process.returncode is not None:
                    return
            # The group cannot be signalled: at least stop the command itself. os.kill
            # leaves reaping the command to asyncio's child watcher.
            try:
                os.kill(process.pid, signum)
            except ProcessLookupError:
                pass
            except OSError as error:
                warn(f"cannot signal the command with {name}: {error}")

        async def stop_processes():
            # Stop descendants before releasing hardware, including background children.
            try:
                if process is not None:
                    for signum in (signal.SIGTERM, signal.SIGKILL):
                        signal_group(signum)
                        try:
                            await asyncio.wait_for(process.wait(), timeout=5)
                        except asyncio.TimeoutError:
                            if signum is signal.SIGKILL:
                                warn("the command did not exit after SIGKILL")
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        async def cleanup():
            try:
                await stop_processes()
            except Exception as error:  # releasing the hardware must not be skipped
                warn(f"stopping the command failed: {error!r}")
            finally:
                try:
                    # Drop the reservation while still holding the claim. Releasing last
                    # lets the native scheduler immediately allocate the next waiter.
                    if token:
                        await session.stub.CancelReservation(
                            labgrid_coordinator_pb2.CancelReservationRequest(token=token), timeout=10
                        )
                finally:
                    if attempted:
                        await session.stub.ReleasePlace(
                            labgrid_coordinator_pb2.ReleasePlaceRequest(placename=place, fromuser=owner), timeout=10
                        )

        cleaning = asyncio.create_task(cleanup())
        try:
            try:
                await asyncio.shield(cleaning)
            finally:
                # Also finish cleanup if the first signal arrives during cleanup.
                await cleaning
        except BaseException:
            if cleaning.done() and not cleaning.cancelled() and cleaning.exception() is None:
                metadata.update(state="finished", finished=time.time())
            else:
                metadata.update(state="recovery-required", finished=time.time())
            record()
            raise
        else:
            metadata.update(state="finished", finished=time.time())
            record()
