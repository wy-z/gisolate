"""Tests for gisolate._workers module."""

import contextlib
import os
import pathlib
import time
from typing import Any

from gisolate import _workers
from gisolate._internal import SmartPickle
from gisolate._workers import (ERR, OK, SHUTDOWN, _malformed, safe_close,
                               safe_dumps)

from .helpers import ExitsOnSecondPickle, FailsToSerializeHostilely


@contextlib.contextmanager
def _raw_worker(factory, *, max_concurrency=None, use_asyncio=False):
    """A worker serving ``factory`` in THIS process, and a DEALER speaking the
    raw protocol to it: yields ``(worker, client)``. The gevent worker runs in
    a greenlet; the asyncio one in a native thread, which nothing can kill, so
    a test that starts one shuts it down itself."""
    import tempfile
    import uuid

    import dill
    import gevent
    import gevent.monkey
    import zmq.green

    from gisolate._workers import WorkerConfig, asyncio_worker, gevent_worker

    addr = f"ipc://{tempfile.gettempdir()}/gi-raw-{uuid.uuid4().hex[:8]}.sock"
    path = addr.removeprefix("ipc://")
    cfg = WorkerConfig(
        ipc_addr=addr,
        factory_bytes=dill.dumps(factory),
        max_concurrency=max_concurrency,
    )
    worker: Any
    if use_asyncio:
        Thread = gevent.monkey.get_original("threading", "Thread")
        worker = Thread(target=asyncio_worker, args=(cfg,), daemon=True)
        worker.start()
    else:
        worker = gevent.spawn(gevent_worker, cfg, {})
    # Bound before the client socket exists, so a test recording sockets sees
    # the worker's ROUTER first.
    for _ in range(200):
        if os.path.exists(path):
            break
        gevent.sleep(0.05)
    ctx = zmq.green.Context()
    client = ctx.socket(zmq.DEALER)
    try:
        client.connect(addr)
        yield worker, client
    finally:
        client.close(linger=0)
        ctx.term()
        if not use_asyncio:
            worker.kill(block=True, timeout=5)
        with contextlib.suppress(OSError):
            os.unlink(path)


class TestSafeClose:
    def test_calls_close(self):
        closed = []

        class Client:
            def close(self):
                closed.append(True)

        safe_close(Client())
        assert closed == [True]

    def test_no_close_method(self):
        safe_close(object())  # should not raise

    def test_close_raises(self):
        class BadClient:
            def close(self):
                raise RuntimeError("boom")

        safe_close(BadClient())  # should not raise

    def test_looking_the_method_up_raises(self):
        """The lookup is the client's code too (__getattr__, property): a SystemExit
        from it must stay the client's cleanup decision, not leave serve()."""

        class HostileLookup:
            def __getattr__(self, name):
                raise SystemExit(f"exiting rather than answering {name!r}")

        safe_close(HostileLookup())  # should not raise


class TestSafeDumpsBaseException:
    def test_a_base_exception_from_serialization_becomes_a_reply(self):
        """Last step before a reply goes on the wire: a __reduce__ raising a
        BaseException must not kill the handler with nothing sent."""

        class Hostile:
            def __reduce__(self):
                raise KeyboardInterrupt("SIGINT while serializing the reply")

        payload, ok = safe_dumps(Hostile(), True)
        assert ok is False
        assert isinstance(payload, bytes) and payload

    def test_a_reply_that_cannot_be_serialized_either_still_becomes_one(self):
        """The error reply is serialized a SECOND time, outside the guard that made
        the first safe: a reducer answering differently, or a MemoryError, must not
        kill the handler with nothing sent."""
        ExitsOnSecondPickle.calls = 0

        payload, ok = safe_dumps(FailsToSerializeHostilely(), True)
        assert ok is False
        assert isinstance(SmartPickle.loads(payload), Exception)


class TestMalformedRequest:
    def test_an_unprintable_parse_failure_still_becomes_a_reply(self):
        """_malformed runs in the request loop and repr() is the client's code: it
        must not end the worker for every client."""

        class Unprintable(Exception):
            def __repr__(self):
                raise KeyboardInterrupt("raised while formatting the failure")

        wrapped = _malformed(Unprintable())
        assert isinstance(wrapped, Exception)
        assert "malformed request" in str(wrapped)


class TestTeardownOutlivesTheClient:
    def test_a_close_that_raises_still_releases_the_transport(self, monkeypatch):
        """The client's close() is the last user code the worker runs: a
        BaseException escaping it (an expiring hook) must not strand the ROUTER and
        its context on a host that restarts the worker."""
        import gevent
        import zmq.green

        from .helpers import unclosable_factory

        sockets = []
        real_socket = zmq.green.Context.socket

        def recording(self, *args, **kwargs):
            sock = real_socket(self, *args, **kwargs)
            sockets.append(sock)
            return sock

        monkeypatch.setattr(zmq.green.Context, "socket", recording)
        with _raw_worker(unclosable_factory) as (worker, client):
            assert sockets, "worker never opened its socket"
            # One real call first: the client is built lazily, and a worker
            # that never built one has nothing to close.
            req = SmartPickle.dumps(("ping", (), {}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "worker never replied"
            reply = client.recv_multipart()
            assert reply[1] == OK and SmartPickle.loads(reply[2]) == "pong"

            client.send_multipart([b"0", SHUTDOWN])
            worker.join(timeout=10)
            assert worker.dead
            assert isinstance(worker.exception, gevent.Timeout)  # close() escaped
            assert sockets[0].closed, "the worker's ROUTER was left open"


class TestStragglingHandlers:
    def test_a_handler_outliving_the_join_is_stopped(self, monkeypatch):
        """A handler still running when the worker loop returns must be killed: under
        serve() no process exit follows."""
        import gevent

        from .helpers import _worker_ticks, ticker_factory

        monkeypatch.setattr(_workers, "_HANDLER_DRAIN_GRACE", 0.5)
        with _raw_worker(ticker_factory) as (worker, client):
            # A deadline far past the worker's own join, so only the
            # kill after it can end this call.
            req = SmartPickle.dumps(("tick_forever", (), {}, time.monotonic() + 120))
            client.send_multipart([(1).to_bytes(8), req])
            for _ in range(100):
                if _worker_ticks:
                    break
                gevent.sleep(0.05)
            assert _worker_ticks, "the call never started"

            client.send_multipart([b"0", SHUTDOWN])
            worker.join(timeout=30)
            assert worker.dead

            settled = len(_worker_ticks)
            gevent.sleep(0.3)
            assert len(_worker_ticks) == settled, "the handler outlived the worker"

    def test_the_client_closes_only_after_the_stragglers_unwind(self, monkeypatch):
        """kill() SCHEDULES the GreenletExit: the client's close() must not run
        while a handler is still in its finally."""
        import gevent

        from .helpers import _unwind_order, unwind_order_factory

        monkeypatch.setattr(_workers, "_HANDLER_DRAIN_GRACE", 0.5)
        with _raw_worker(unwind_order_factory) as (worker, client):
            # Past the worker's own join, so only the kill ends it.
            req = SmartPickle.dumps(("wait_forever", (), {}, time.monotonic() + 120))
            client.send_multipart([(1).to_bytes(8), req])
            gevent.sleep(0.5)  # let the call start

            client.send_multipart([b"0", SHUTDOWN])
            worker.join(timeout=30)
            assert worker.dead

            assert _unwind_order == ["handler", "close"], _unwind_order

    def test_a_worker_killed_mid_join_still_releases_the_transport(
        self, monkeypatch
    ):
        """The teardown join is a switch point: a host killing the serve() greenlet
        must not leave the ROUTER and context open."""
        import gevent
        import zmq.green

        from .helpers import _worker_ticks, ticker_factory

        sockets = []
        real_socket = zmq.green.Context.socket

        def recording(self, *args, **kwargs):
            sock = real_socket(self, *args, **kwargs)
            sockets.append(sock)
            return sock

        monkeypatch.setattr(zmq.green.Context, "socket", recording)
        with _raw_worker(ticker_factory) as (worker, client):
            assert sockets, "worker never opened its socket"
            # A call that never returns, so SHUTDOWN leaves the loop waiting in
            # its join — where the kill below lands.
            before = len(_worker_ticks)
            req = SmartPickle.dumps(("tick_forever", (), {}, time.monotonic() + 120))
            client.send_multipart([(1).to_bytes(8), req])
            for _ in range(100):
                if len(_worker_ticks) > before:
                    break
                gevent.sleep(0.05)
            assert len(_worker_ticks) > before, "the call never started"

            client.send_multipart([b"0", SHUTDOWN])
            # Past the 500ms poll that carries the SHUTDOWN, so the kill lands
            # in the join rather than in the loop it already left.
            gevent.sleep(1.0)
            worker.kill(block=False)

            for _ in range(200):
                if sockets[0].closed:
                    break
                gevent.sleep(0.05)
            assert sockets[0].closed, "the worker's ROUTER was left open"


class TestBuildCancelledAtTeardown:
    def test_close_never_precedes_the_connect_it_would_release(self, tmp_path, monkeypatch):
        """Past the teardown join asyncio.run cancels the build, but off_loop's
        synchronous connect keeps running: that cancellation must not be treated as
        a failed connect, or the fd it then opens is left unclosed."""
        import functools

        import gevent

        from .helpers import late_connect_factory

        monkeypatch.setattr(_workers, "_HANDLER_DRAIN_GRACE", 0.5)
        monkeypatch.setattr(_workers, "_BUILD_DRAIN_GRACE", 0.5)
        marker = tmp_path / "events.txt"
        factory = functools.partial(late_connect_factory, str(marker), 3.0)
        with _raw_worker(factory, use_asyncio=True) as (worker, client):
            req = SmartPickle.dumps(("ping", (), {}, time.monotonic() + 0.3))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "worker never replied"
            client.recv_multipart()

            client.send_multipart([b"0", SHUTDOWN])
            deadline = time.monotonic() + 25
            while worker.is_alive() and time.monotonic() < deadline:
                gevent.sleep(0.1)
            assert not worker.is_alive(), "the worker never returned"

            # The executor thread is joined before asyncio.run returns, so the
            # connect has landed by now; asserting it PRESENT is what keeps an
            # empty marker from passing.
            events = marker.read_text().split() if marker.exists() else []
            assert events == ["connected"], f"closed before connecting: {events}"


class TestClientExitOnClose:
    def test_it_does_not_end_the_serve_host(self):
        """A client calling sys.exit(2) in its own cleanup is its own decision and
        must not end the serve() host. Run in a child, since failure escapes to
        whoever runs it."""
        import subprocess
        import sys
        import tempfile
        import textwrap
        import uuid

        addr = f"ipc://{tempfile.gettempdir()}/gi-exit-{uuid.uuid4().hex[:8]}.sock"
        script = textwrap.dedent(
            f"""
            from gevent import monkey

            monkey.patch_all()

            import dill
            import gevent
            import zmq
            import zmq.green

            from gisolate._internal import SmartPickle
            from gisolate._workers import SHUTDOWN, WorkerConfig, gevent_worker
            from tests.helpers import exits_on_close_factory

            import time

            addr = {addr!r}
            cfg = WorkerConfig(
                ipc_addr=addr, factory_bytes=dill.dumps(exits_on_close_factory)
            )
            worker = gevent.spawn(gevent_worker, cfg, {{}})
            ctx = zmq.green.Context()
            client = ctx.socket(zmq.DEALER)
            for _ in range(200):
                if __import__("os").path.exists(addr[6:]):
                    break
                gevent.sleep(0.05)
            client.connect(addr)
            req = SmartPickle.dumps(("ping", (), {{}}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            client.poll(10000)
            client.recv_multipart()
            client.send_multipart([b"0", SHUTDOWN])
            worker.join(timeout=20)
            print("HOST SURVIVED", flush=True)
            """
        )
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            cwd=str(pathlib.Path(__file__).resolve().parent.parent),
            timeout=60,
        )
        with contextlib.suppress(OSError):
            os.unlink(addr.removeprefix("ipc://"))
        assert "HOST SURVIVED" in proc.stdout, (proc.returncode, proc.stderr[-800:])


class TestAsyncioTeardown:
    def test_teardown_bounds_the_build_and_never_calls_a_closing_client(
        self, tmp_path
    ):
        """Two teardowns of the asyncio worker, run in a child with no monkey
        patching (the worker's real shape: in a patched host executor threads are
        greenlets nothing drives). Every witness is asserted PRESENT so an empty
        marker or an early failure cannot pass.

        drain: handlers parked on the build are cancelled BEFORE the build wait,
        else one resumes ahead of teardown and submits a call into an object
        _dispose is about to close.

        never: the build is shielded and never cancelled, so an ordinary async
        connect() that never completes must not make the teardown join unbounded."""
        import subprocess
        import sys
        import tempfile
        import textwrap
        import uuid

        marker = tmp_path / "events.txt"
        addrs = [
            f"ipc://{tempfile.gettempdir()}/gi-drain-{uuid.uuid4().hex[:8]}.sock"
            for _ in range(2)
        ]
        script = textwrap.dedent(
            f"""
            import functools
            import os
            import threading
            import time

            import dill
            import zmq

            from gisolate import _workers
            from gisolate._internal import SmartPickle
            from gisolate._workers import SHUTDOWN, WorkerConfig, asyncio_worker
            from tests.helpers import never_connects_factory, slow_build_marker

            ctx = zmq.Context()

            def run(label, addr, factory, deadline, wait):
                cfg = WorkerConfig(ipc_addr=addr, factory_bytes=dill.dumps(factory))
                worker = threading.Thread(
                    target=asyncio_worker, args=(cfg,), daemon=True
                )
                worker.start()
                client = ctx.socket(zmq.DEALER)
                for _ in range(200):
                    if os.path.exists(addr[6:]):
                        break
                    time.sleep(0.05)
                client.connect(addr)
                req = SmartPickle.dumps(("ping", (), {{}}, time.monotonic() + deadline))
                client.send_multipart([(1).to_bytes(8), req])
                if client.poll(wait * 1000):
                    reply = SmartPickle.loads(client.recv_multipart()[2])
                    print(label, "REPLY", type(reply).__name__, flush=True)
                client.send_multipart([b"0", SHUTDOWN])
                worker.join(timeout=30)
                print(label, "ALIVE" if worker.is_alive() else "DEAD", flush=True)
                client.close(linger=0)

            # A deadline long enough that the handler is still waiting on the
            # build when the shutdown drain gives up on it.
            _workers._HANDLER_DRAIN_GRACE = 1.0  # the build below outlasts it
            run("drain", {addrs[0]!r},
                functools.partial(slow_build_marker, {str(marker)!r}, 2.0), 120, 0.5)

            _workers._HANDLER_DRAIN_GRACE = _workers._BUILD_DRAIN_GRACE = 0.5
            run("never", {addrs[1]!r},
                functools.partial(never_connects_factory, {str(marker)!r}), 0.3, 10)
            ctx.term()
            """
        )
        proc = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            cwd=str(pathlib.Path(__file__).resolve().parent.parent),
            timeout=90,
        )
        for addr in addrs:
            with contextlib.suppress(OSError):
                os.unlink(addr.removeprefix("ipc://"))
        out = proc.stdout.splitlines()
        assert "drain DEAD" in out, (proc.returncode, proc.stdout, proc.stderr[-800:])
        assert "never REPLY TimeoutError" in out, (proc.stdout, proc.stderr[-800:])
        assert "never DEAD" in out, (proc.stdout, proc.stderr[-800:])
        events = marker.read_text().split() if marker.exists() else []
        assert "closed" in events, f"the dispose never saw the build's client: {events}"
        assert "called" not in events, f"a call ran against a closing client: {events}"
        assert "connecting" in events, f"the build failed before connect(): {events}"


class TestSlotAccounting:
    def test_a_refused_invocation_spawn_gives_the_slot_back(self, monkeypatch):
        """The slot is released by a link on the invoking greenlet: a spawn the hub
        refuses must still release it (max_concurrency=1)."""
        import gevent.pool

        from .helpers import adder_factory

        real_spawn = gevent.pool.Group.spawn
        refuse = [True]

        def maybe_refuse(self, fn, *args, **kwargs):
            if refuse[0] and getattr(fn, "__name__", "") == "_invoke":
                refuse[0] = False
                raise RuntimeError("the hub refused a greenlet")
            return real_spawn(self, fn, *args, **kwargs)

        with _raw_worker(adder_factory, max_concurrency=1) as (_, client):
            monkeypatch.setattr(gevent.pool.Group, "spawn", maybe_refuse)
            req = SmartPickle.dumps(("add", (1, 1), {}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "no reply to the refused call"
            assert client.recv_multipart()[1] == ERR
            monkeypatch.undo()

            # The slot has to be back, or this one never runs.
            req = SmartPickle.dumps(("add", (2, 3), {}, time.monotonic() + 10))
            client.send_multipart([(2).to_bytes(8), req])
            assert client.poll(10_000), "the slot was never given back"
            reply = client.recv_multipart()
            assert reply[1] == OK and SmartPickle.loads(reply[2]) == 5


class TestRawlinkRefused:
    def test_a_refused_link_kills_the_invocation_it_would_release(
        self, monkeypatch, tmp_path
    ):
        """The spawn took, so _invoke was scheduled: answering with an error must
        not leave the call running behind it or its slot reusable."""
        import functools

        import gevent
        import gevent.pool

        from .helpers import Marker

        marker = tmp_path / "ran.txt"
        real_spawn = gevent.pool.Group.spawn
        refuse = [True]

        class LinkRefused:
            def __init__(self, g):
                self._g = g

            def rawlink(self, _cb):
                raise MemoryError("the link was refused")

            def __getattr__(self, name):
                return getattr(self._g, name)

        def wrap(group, fn, *args, **kwargs):
            g = real_spawn(group, fn, *args, **kwargs)
            if refuse[0] and getattr(fn, "__name__", "") == "_invoke":
                refuse[0] = False
                return LinkRefused(g)
            return g

        factory = functools.partial(Marker, str(marker))
        with _raw_worker(factory, max_concurrency=1) as (_, client):
            monkeypatch.setattr(gevent.pool.Group, "spawn", wrap)
            req = SmartPickle.dumps(("mark", (), {}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "no reply to the refused call"
            assert client.recv_multipart()[1] == ERR
            monkeypatch.undo()

            # The reply said the call failed; nothing may run behind it.
            gevent.sleep(0.3)
            assert not marker.exists(), "the invocation ran despite the error reply"

            # And the slot is back.
            req = SmartPickle.dumps(("ping", (), {}, time.monotonic() + 10))
            client.send_multipart([(2).to_bytes(8), req])
            assert client.poll(10_000), "the slot was never given back"
            reply = client.recv_multipart()
            assert reply[1] == OK and SmartPickle.loads(reply[2]) == "pong"

    def test_a_refused_kill_still_gives_the_slot_back(self, monkeypatch, tmp_path):
        """The kill can itself refuse under the same pressure: the slot must still
        come back even though the call runs anyway."""
        import functools

        import gevent
        import gevent.pool

        from .helpers import Marker

        marker = tmp_path / "ran.txt"
        real_spawn = gevent.pool.Group.spawn
        refuse = [True]
        kills = []

        class EverythingRefused:
            def __init__(self, g):
                self._g = g

            def rawlink(self, _cb):
                raise MemoryError("the link was refused")

            def kill(self, *_a, **_k):
                kills.append(1)
                raise MemoryError("the kill was refused too")

            def __getattr__(self, name):
                return getattr(self._g, name)

        def wrap(group, fn, *args, **kwargs):
            g = real_spawn(group, fn, *args, **kwargs)
            if refuse[0] and getattr(fn, "__name__", "") == "_invoke":
                refuse[0] = False
                return EverythingRefused(g)
            return g

        factory = functools.partial(Marker, str(marker))
        with _raw_worker(factory, max_concurrency=1) as (_, client):
            monkeypatch.setattr(gevent.pool.Group, "spawn", wrap)
            req = SmartPickle.dumps(("mark", (), {}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "no reply to the refused call"
            assert client.recv_multipart()[1] == ERR
            monkeypatch.undo()

            # The slot has to be back even though the kill refused.
            req = SmartPickle.dumps(("ping", (), {}, time.monotonic() + 10))
            client.send_multipart([(2).to_bytes(8), req])
            assert client.poll(10_000), "the slot was never given back"
            reply = client.recv_multipart()
            assert reply[1] == OK and SmartPickle.loads(reply[2]) == "pong"

            # The kill really was attempted, and — having refused — the
            # invocation really did run: the slot came back through the
            # rollback, not because the call never happened.
            assert kills, "the rollback never tried the kill"
            gevent.sleep(0.2)
            assert marker.exists(), "the surviving invocation never ran"


class TestAdmissionRefused:
    def test_a_refused_handler_spawn_answers_instead_of_ending_the_worker(
        self, monkeypatch
    ):
        """handlers.spawn in the request loop is guarded: a spawn the hub refuses
        must not unwind the worker and close its shared transport."""
        import gevent.pool

        from .helpers import adder_factory

        real_spawn = gevent.pool.Group.spawn
        refuse = [True]

        def maybe_refuse(group, fn, *args, **kwargs):
            if refuse[0] and getattr(fn, "__name__", "") == "handle":
                refuse[0] = False
                raise MemoryError("the hub refused a greenlet")
            return real_spawn(group, fn, *args, **kwargs)

        with _raw_worker(adder_factory) as (_, client):
            monkeypatch.setattr(gevent.pool.Group, "spawn", maybe_refuse)
            req = SmartPickle.dumps(("add", (1, 1), {}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "the refused request went unanswered"
            assert client.recv_multipart()[1] == ERR
            monkeypatch.undo()

            # The worker survived to serve the next request.
            req = SmartPickle.dumps(("add", (2, 3), {}, time.monotonic() + 10))
            client.send_multipart([(2).to_bytes(8), req])
            assert client.poll(10_000), "the worker died with the refused spawn"
            reply = client.recv_multipart()
            assert reply[1] == OK and SmartPickle.loads(reply[2]) == 5

    def test_a_refused_task_answers_instead_of_ending_the_asyncio_worker(
        self, monkeypatch
    ):
        """The same for asyncio.create_task: a task factory refusing a handler must
        not unwind the worker."""
        import asyncio

        import gevent

        from .helpers import adder_factory

        real_create = asyncio.create_task
        refuse = [True]

        def maybe_refuse(coro, **kwargs):
            if refuse[0] and getattr(coro, "__name__", "") == "handle":
                refuse[0] = False
                raise MemoryError("the task factory refused")
            return real_create(coro, **kwargs)

        with _raw_worker(adder_factory, use_asyncio=True) as (worker, client):
            monkeypatch.setattr(asyncio, "create_task", maybe_refuse)
            req = SmartPickle.dumps(("add", (1, 1), {}, time.monotonic() + 10))
            client.send_multipart([(1).to_bytes(8), req])
            assert client.poll(10_000), "the refused request went unanswered"
            assert client.recv_multipart()[1] == ERR
            monkeypatch.undo()

            req = SmartPickle.dumps(("add", (2, 3), {}, time.monotonic() + 10))
            client.send_multipart([(2).to_bytes(8), req])
            assert client.poll(10_000), "the worker died with the refused task"
            reply = client.recv_multipart()
            assert reply[1] == OK and SmartPickle.loads(reply[2]) == 5

            client.send_multipart([b"0", SHUTDOWN])
            deadline = time.monotonic() + 20
            while worker.is_alive() and time.monotonic() < deadline:
                gevent.sleep(0.1)
            assert not worker.is_alive()
