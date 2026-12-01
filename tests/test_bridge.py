"""Tests for gisolate.bridge module."""

import asyncio
import contextlib
import os
import tempfile
import uuid

import gevent
import pytest
import zmq
import zmq.green

from gisolate._internal import IpcLease, ProcessError, ZmqTransport
from gisolate.bridge import ProcessBridge

from .helpers import (
    raises_a_hostile_traceback,
    returns_a_value_that_exits_on_arrival,
)


def _fake_transport(sock):
    """A transport around a stand-in socket, for the paths a real ZMQ socket
    cannot be driven into."""
    return ZmqTransport(sock, None, IpcLease.none())


def _make_addr():
    return f"ipc://{tempfile.gettempdir()}/gisolate-test-{uuid.uuid4().hex}.sock"


_ticks: list[int] = []


def _tick_forever():
    import gevent

    while True:
        _ticks.append(1)
        gevent.sleep(0.05)


def _raise_greenlet_exit():
    import gevent

    raise gevent.GreenletExit("server function killed")


class TestProcessBridgeServer:
    def test_address_is_plain_property(self):
        addr = _make_addr()
        bridge = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
        assert bridge.address == addr  # no side effects
        bridge.close()

    def test_close_idempotent_before_start(self):
        addr = _make_addr()
        bridge = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        bridge.close()  # never started, should not raise
        bridge.close()  # double close, should not raise

    def test_start_idempotent(self):
        addr = _make_addr()
        bridge = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        bridge.start()
        bridge.start()  # second start is no-op
        bridge.close()

    def test_server_mode_cannot_call(self):
        addr = _make_addr()
        bridge = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)

        async def try_call():
            await bridge.call(lambda: 42)

        with pytest.raises(RuntimeError, match="server mode"):
            asyncio.run(try_call())

        bridge.close()


class TestProcessBridgeRPC:
    def test_server_client_exception(self):
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        server.start()

        async def client_call():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:

                def fail():
                    raise ValueError("bridge error")

                await client.call(fail, timeout=5)
            finally:
                client.close()

        with pytest.raises(ValueError, match="bridge error"):
            asyncio.run(client_call())

        server.close()

    def test_a_reply_that_exits_while_arriving_stays_a_failed_call(self):
        """A reply whose unpickling raises SystemExit must not escape call() past
        `except Exception` (ProcessProxy's reader already splits this)."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        server.start()

        async def client_call():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                await client.call(returns_a_value_that_exits_on_arrival, timeout=5)
            finally:
                client.close()

        with pytest.raises(ProcessError, match="Bad response"):
            asyncio.run(client_call())

        server.close()

    def test_a_failure_whose_traceback_exits_is_still_a_failed_call(self):
        """A reply whose __remote_traceback__ read (for logging) exits must not
        escape call() either."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        server.start()

        async def client_call():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                await client.call(raises_a_hostile_traceback, timeout=5)
            finally:
                client.close()

        with pytest.raises(Exception):
            asyncio.run(client_call())

        server.close()

    def test_a_stale_server_loop_stops_once_a_new_one_is_published(self):
        """The server loop is bound to the transport it started on, not the shared
        _shutdown flag a concurrent start() resets: after close()+restart,
        generation A must not go on serving its socket beside B."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        stale = server._transport
        server._transport = _fake_transport(None)  # what a restart published

        loop = gevent.spawn(server._serve, stale)
        loop.join(timeout=3)
        assert loop.dead, "the stale loop kept serving the old generation"

        server._transport = stale
        server.close()

    def test_multiple_calls(self):
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        server.start()

        async def client_calls():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                results = []
                for i in range(5):
                    r = await client.call(lambda x: x**2, i, timeout=5)
                    results.append(r)
                return results
            finally:
                client.close()

        results = asyncio.run(client_calls())
        assert results == [0, 1, 4, 9, 16]
        server.close()

    def test_multiple_asyncio_run_calls(self):
        """Client survives across separate asyncio.run() calls (reader task revival)."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        server.start()

        client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
        for i in range(3):
            result = asyncio.run(client.call(lambda x: x * 2, i, timeout=5))
            assert result == i * 2
        client.close()
        server.close()


class TestAddressScheme:
    def test_a_non_ipc_address_is_refused_before_anything_is_bound(self):
        """The wire is unauthenticated pickle: a tcp:// server is refused at
        construction. A relative ipc path stays allowed."""
        with pytest.raises(ValueError, match="ipc"):
            ProcessBridge("tcp://127.0.0.1:5555", ProcessBridge.Mode.SERVER)
        with pytest.raises(ValueError, match="ipc"):
            ProcessBridge("inproc://rpc", "client")
        ProcessBridge("ipc://relative.sock", "client")


class TestServerAddressOwnership:
    def test_close_after_a_failed_socket_allocation(self, monkeypatch):
        """close() gates teardown on ``_started``; claiming it before the socket
        exists must not make close() raise or strand the live context."""

        def allocation_fails(*_args, **_kwargs):
            raise zmq.ZMQError(zmq.EINVAL)

        monkeypatch.setattr(zmq.green.Context, "socket", allocation_fails)
        bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.SERVER)
        with pytest.raises(zmq.ZMQError):
            bridge.start()
        assert not bridge._started
        bridge.close()  # must not raise

    def test_a_lone_server_removes_its_own_socket(self):
        """When nobody took the address over, the file is ours and must go."""
        addr = _make_addr()
        bridge = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        assert os.path.exists(addr.removeprefix("ipc://"))
        bridge.close()
        assert not os.path.exists(addr.removeprefix("ipc://"))

    def test_a_function_raising_base_exception_still_replies(self):
        """gevent.GreenletExit ends the handling greenlet like a return does; the
        caller still gets an error reply, not just its own timeout."""

        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()

        async def go():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                with pytest.raises(Exception) as excinfo:
                    await client.call(_raise_greenlet_exit, timeout=10)
                return str(excinfo.value)
            finally:
                client.close()

        try:
            message = asyncio.run(go())
        finally:
            server.close()
        assert "server function killed" in message
        assert "Timed out" not in message  # the server's reply, not our grace

    def test_close_stops_handlers_still_running(self):
        """close() cancels handlers still running: none may go on running side
        effects against the closed socket."""

        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        _ticks.clear()

        async def go():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                with contextlib.suppress(TimeoutError):
                    await client.call(_tick_forever, timeout=1)
            finally:
                client.close()

        try:
            asyncio.run(go())  # dispatches a call that never returns
            gevent.sleep(0.5)  # the hub is ours again; the handler starts
            assert _ticks, "the handler should be running"
        finally:
            server.close()
        settled = len(_ticks)
        gevent.sleep(0.5)
        assert len(_ticks) == settled  # ...and stopped when the bridge closed

    def test_a_client_start_without_a_running_loop_defers_the_reader(self):
        """start() outside any running loop is allowed: no reader is built there
        (call() builds it inside a running loop), and what start() allocated is
        released by a close() that never saw a loop."""
        bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)
        bridge.start()  # no running loop here
        assert bridge._started
        assert bridge._reader_task is None  # deferred to the first call()
        bridge.close()
        assert not bridge._started
        assert bridge._transport is None

    def test_a_refused_lock_leaves_nothing_claimed(self):
        """A refusal while allocating the send lock leaves no live connector behind
        _started=False: a retried start() works."""

        async def go():
            real_lock = asyncio.Lock
            refuse = [True]

            def refusing(*a, **k):
                if refuse[0]:
                    refuse[0] = False
                    raise MemoryError("no lock for you")
                return real_lock(*a, **k)

            asyncio.Lock = refusing
            try:
                bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)
                with pytest.raises(MemoryError):
                    bridge.start()
                assert bridge._transport is None, "a live transport was left behind"
                assert not bridge._started
            finally:
                asyncio.Lock = real_lock

        asyncio.run(go())

    def test_a_client_start_failure_leaves_nothing_claimed(self):
        """A refused reader task leaves no live socket behind a _started flag, and
        start() can be retried."""

        async def go():
            def refuse(coro, *_args, **_kwargs):
                coro.close()  # dispose it here; nothing will ever await it
                raise RuntimeError("task factory refused")

            loop = asyncio.get_running_loop()
            original = loop.create_task
            loop.create_task = refuse  # only ours; asyncio.run needs its own
            try:
                bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)
                with pytest.raises(RuntimeError):
                    bridge.start()
                assert not bridge._started
                assert bridge._transport is None
            finally:
                loop.create_task = original

        asyncio.run(go())

    def test_a_call_never_sends_on_a_generation_it_did_not_start_with(self):
        """A send waiting on the lock while close()+start() swaps the transport
        fails with the ConnectionError close() recorded: it is neither sent on the
        new socket (the server would run it) nor the old one."""

        class Recorder:
            def __init__(self):
                self.sends = 0

            async def send_multipart(self, _parts):
                self.sends += 1

        async def go():
            bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)
            old, new = Recorder(), Recorder()
            bridge._started = True
            bridge._transport = _fake_transport(old)
            bridge._send_lock = asyncio.Lock()
            bridge._loop = asyncio.get_running_loop()
            bridge._reader_task = asyncio.ensure_future(asyncio.sleep(30))
            await bridge._send_lock.acquire()  # a send is already in flight
            call = asyncio.ensure_future(bridge.call(len, "abc", timeout=0.3))
            await asyncio.sleep(0)  # ours queues behind it
            bridge._transport = _fake_transport(new)  # ...a restart swaps it
            bridge._send_lock.release()
            with pytest.raises(ConnectionError):
                await call
            bridge._reader_task.cancel()
            with contextlib.suppress(BaseException):
                await bridge._reader_task
            return old.sends, new.sends

        assert asyncio.run(go()) == (0, 0)

    def test_the_timeout_covers_the_send(self):
        """A DEALER whose peer never arrives blocks in send_multipart: the call
        budget covers the send too."""

        async def go():
            bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)
            bridge._started = True
            bridge._send_lock = asyncio.Lock()
            bridge._loop = asyncio.get_running_loop()
            bridge._reader_task = asyncio.ensure_future(asyncio.sleep(30))

            class Blocked:
                async def send_multipart(self, _parts):
                    await asyncio.sleep(30)  # backpressure: never completes

            bridge._transport = _fake_transport(Blocked())
            start = asyncio.get_running_loop().time()
            with pytest.raises(TimeoutError):
                await bridge.call(len, "abc", timeout=0.3)
            elapsed = asyncio.get_running_loop().time() - start
            bridge._reader_task.cancel()
            with contextlib.suppress(BaseException):
                await bridge._reader_task
            return elapsed

        assert asyncio.run(go()) < 5  # bounded, not the 30s send


class TestConcurrentClose:
    def test_two_closers_do_not_trip_over_each_other(self):
        """A second closer racing the first (close() joins and switches) is turned
        away at the guard."""
        server = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.SERVER).start()
        closers = [gevent.spawn(server.close) for _ in range(2)]
        gevent.joinall(closers, timeout=10)
        for closer in closers:
            assert closer.successful(), closer.exception

    def test_an_interrupted_close_still_releases_the_transport(self):
        """Claiming ``_started`` up front makes one closer the only one: a caller's
        enclosing timeout landing in the join leaves no live socket or context."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        assert server._transport is not None
        sock = server._transport.sock
        serving = server._server_greenlet
        assert serving is not None
        _ticks.clear()

        async def go():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                with contextlib.suppress(TimeoutError):
                    await client.call(_tick_forever, timeout=1)
            finally:
                client.close()

        try:
            # A handler that never returns, so close() really waits on _serve's
            # group join and the timeout lands in it (the 100ms poll was racy).
            asyncio.run(go())
            gevent.sleep(0.5)
            assert _ticks, "the handler should be running"
            with pytest.raises(gevent.Timeout):
                with gevent.Timeout(0.02):
                    server.close()
            assert sock.closed
            assert not server._started, "the interrupted closer never claimed the bridge"
        finally:
            serving.kill(block=True, timeout=2)  # ends the handler _serve is still joining

    def test_a_start_during_close_keeps_its_own_generation(self):
        """close() waits on the server greenlet, which switches: it must not re-read
        fields and tear down the generation a concurrent start() published."""
        server = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.SERVER).start()
        gevent.sleep(0.01)  # let _serve reach its poll
        closer = gevent.spawn(server.close)
        gevent.sleep(0)  # the closer claims the bridge, then waits on _serve
        server.start()
        assert server._transport is not None
        new_sock = server._transport.sock
        try:
            closer.join(timeout=10)
            assert closer.successful(), closer.exception
            assert server._started
            assert not new_sock.closed, "the closer took the new generation down"
        finally:
            server.close()


class TestClosedDuringCall:
    """pyzmq's Socket.close() cancels in-flight sends, landing a cancellation
    inside call()."""

    @staticmethod
    def _client(sock):
        bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)
        bridge._started = True
        bridge._send_lock = asyncio.Lock()
        bridge._loop = asyncio.get_running_loop()
        bridge._reader_task = asyncio.ensure_future(asyncio.sleep(30))
        bridge._transport = _fake_transport(sock)
        return bridge

    def test_a_close_during_a_blocked_send_reports_the_bridge(self):
        """Escaping as CancelledError reads as the caller's own cancellation, past
        `except Exception`."""

        class Cancelled:
            async def send_multipart(self, _parts):
                raise asyncio.CancelledError  # what close() does to a live send

        async def go():
            bridge = self._client(Cancelled())
            try:
                with pytest.raises(ConnectionError):
                    await bridge.call(len, "abc", timeout=5)
            finally:
                bridge._reader_task.cancel()

        asyncio.run(go())

    def test_the_callers_own_cancellation_still_cancels(self):
        """The other half: a task cancelled by its owner must not come back as
        a ConnectionError."""

        class Blocked:
            async def send_multipart(self, _parts):
                await asyncio.sleep(30)

        async def go():
            bridge = self._client(Blocked())
            call = asyncio.ensure_future(bridge.call(len, "abc", timeout=30))
            await asyncio.sleep(0.05)
            call.cancel()
            try:
                with pytest.raises(asyncio.CancelledError):
                    await call
            finally:
                bridge._reader_task.cancel()

        asyncio.run(go())

    def test_a_call_queued_behind_a_send_reports_the_close(self):
        """A call that captured the transport then waited for the send lock finds it
        gone after close(): it gets a closed-bridge error, not an AttributeError."""

        class Blocked:
            async def send_multipart(self, _parts):
                await asyncio.sleep(30)

        async def go():
            bridge = self._client(Blocked())
            await bridge._send_lock.acquire()  # an earlier send is in flight
            call = asyncio.ensure_future(bridge.call(len, "abc", timeout=5))
            await asyncio.sleep(0)  # ours queues behind it
            bridge.close()
            bridge._send_lock.release()
            with pytest.raises(ConnectionError):
                await call

        asyncio.run(go())


class TestModeNormalisation:
    def test_a_string_mode_is_not_read_as_server(self):
        """Mode dispatch compares by identity: the plain string "client" must not
        fall through to the server branch."""
        bridge = ProcessBridge(_make_addr(), mode="client")
        assert bridge._mode is ProcessBridge.Mode.CLIENT

    def test_an_unknown_mode_is_refused(self):
        with pytest.raises(ValueError):
            ProcessBridge(_make_addr(), mode="listener")


async def _call_and_report(bridge):
    result = await bridge.call(len, "abc", timeout=10)
    return result, bridge._transport


class TestLoopChange:
    def test_a_new_loop_gets_a_new_send_lock(self):
        """asyncio.Lock stays bound to a loop that is gone: a second concurrent call
        under the next asyncio.run() must complete or time out, not raise "bound to
        a different event loop"."""

        class Blocked:
            async def send_multipart(self, _parts):
                await asyncio.sleep(30)

            async def recv_multipart(self):  # for the reader the revival spawns
                await asyncio.sleep(30)

        bridge = ProcessBridge(_make_addr(), mode=ProcessBridge.Mode.CLIENT)

        async def under_first_loop():
            bridge._started = True
            bridge._send_lock = asyncio.Lock()
            bridge._loop = asyncio.get_running_loop()
            bridge._transport = _fake_transport(Blocked())
            bridge._reader_task = asyncio.ensure_future(asyncio.sleep(30))
            with contextlib.suppress(BaseException):
                await bridge.call(len, "abc", timeout=0.2)
            bridge._reader_task.cancel()
            with contextlib.suppress(BaseException):
                await bridge._reader_task
            return bridge._send_lock

        first_lock = asyncio.run(under_first_loop())

        async def under_second_loop():
            with contextlib.suppress(BaseException):
                await bridge.call(len, "abc", timeout=0.2)
            reader = bridge._reader_task
            if reader is not None:
                reader.cancel()
                with contextlib.suppress(BaseException):
                    await reader
            return bridge._send_lock

        assert asyncio.run(under_second_loop()) is not first_lock

    def test_a_call_after_the_old_loop_closed(self):
        """The reader belongs to a loop that no longer runs; cancelling it must not
        fail the call that rebuilds the client."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
        loop = asyncio.new_event_loop()
        try:
            assert loop.run_until_complete(client.call(len, "abc", timeout=10)) == 3
        finally:
            loop.close()
        try:
            assert asyncio.run(client.call(len, "abcd", timeout=10)) == 4
        finally:
            client.close()
            server.close()

    @pytest.mark.filterwarnings("ignore:Task was destroyed but it is pending")
    def test_a_call_after_the_old_loop_closed_with_one_pending(self):
        """Likewise a future of the closed loop cannot be completed: the call that
        rebuilds the client must not fail with it."""
        addr = _make_addr()
        client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)  # no server
        loop = asyncio.new_event_loop()

        async def leave_one_pending():
            asyncio.ensure_future(client.call(len, "abc", timeout=30))
            await asyncio.sleep(0.2)  # let it register and send into the void

        try:
            loop.run_until_complete(leave_one_pending())
        finally:
            loop.close()

        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        try:
            assert asyncio.run(client.call(len, "abcd", timeout=10)) == 4
        finally:
            client.close()
            server.close()

    def test_a_new_loop_gets_a_new_transport(self):
        """A reader left on the stopped loop would stay ahead of the new one in
        pyzmq's single receive queue; rebuilding the whole client clears it."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
        try:
            first = asyncio.run(_call_and_report(client))
            second = asyncio.run(_call_and_report(client))
            assert first[0] == second[0] == 3  # both calls really answered
            assert first[1] is not second[1]  # and on different transports
        finally:
            client.close()
            server.close()


class TestServerSpawnRefused:
    def test_a_refused_spawn_leaves_the_bridge_startable(self, monkeypatch):
        """A refused serving-greenlet spawn must not leave the bridge claiming to be
        up over an unserved socket: the retry works."""
        real_spawn = gevent.spawn

        def refuse(fn, *args, **kwargs):
            if getattr(fn, "__name__", "") == "_serve":
                raise RuntimeError("the hub refused a greenlet")
            return real_spawn(fn, *args, **kwargs)

        addr = _make_addr()
        monkeypatch.setattr(gevent, "spawn", refuse)
        bridge = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER)
        with pytest.raises(RuntimeError, match="refused"):
            bridge.start()
        assert not bridge._started and bridge._transport is None
        assert not os.path.exists(addr[6:])

        monkeypatch.undo()
        bridge.start()  # and the retry works
        bridge.close()


class TestHandlerSpawnRefused:
    def test_it_answers_the_call_and_keeps_serving(self, monkeypatch):
        """A spawn the hub refuses is one request's failure: the server stays up."""
        import gevent.pool

        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        real_spawn = gevent.pool.Group.spawn
        refuse = [True]

        def maybe_refuse(self, *args, **kwargs):
            if refuse[0]:
                refuse[0] = False
                raise RuntimeError("the hub refused a greenlet")
            return real_spawn(self, *args, **kwargs)

        monkeypatch.setattr(gevent.pool.Group, "spawn", maybe_refuse)

        async def go():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                with pytest.raises(Exception, match="refused"):
                    await client.call(len, "abc", timeout=5)
                # And the server is still there for the next one.
                return await client.call(len, "abcd", timeout=5)
            finally:
                client.close()

        assert asyncio.run(go()) == 4
        server.close()


_unwound: list[str] = []


def _hang_until_killed():
    import gevent

    try:
        while True:
            gevent.sleep(0.05)
    finally:
        gevent.sleep(0.5)
        _unwound.append("unwound")


class TestServeLoopFailure:
    def test_a_refused_spawn_replies_under_the_send_lock(self, monkeypatch):
        """A refusal reply from the serve loop must not interleave its frames with a
        handler's multipart send (a green send yields between frames)."""
        import gevent.lock
        import gevent.pool

        from gisolate._workers import ERR

        sems = []
        real_sem = gevent.lock.Semaphore

        class Recorded(real_sem):
            def __init__(self, *a, **k):
                super().__init__(*a, **k)
                sems.append(self)

        locked_at_err_send = []
        real_send = zmq.green.Socket.send_multipart

        def observing(sock, frames, *a, **k):
            if len(frames) == 4 and frames[2] == ERR:
                locked_at_err_send.append(any(s.locked() for s in sems))
            return real_send(sock, frames, *a, **k)

        real_spawn = gevent.pool.Group.spawn
        refuse = [True]

        def maybe_refuse(group, fn, *args, **kwargs):
            if refuse[0] and getattr(fn, "__name__", "") == "_handle":
                refuse[0] = False
                raise MemoryError("the hub refused a greenlet")
            return real_spawn(group, fn, *args, **kwargs)

        monkeypatch.setattr(gevent.lock, "Semaphore", Recorded)
        monkeypatch.setattr(zmq.green.Socket, "send_multipart", observing)
        monkeypatch.setattr(gevent.pool.Group, "spawn", maybe_refuse)

        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        ctx = zmq.green.Context()
        client = ctx.socket(zmq.DEALER)
        try:
            client.connect(addr)
            client.send_multipart([(1).to_bytes(8), b"junk"])
            assert client.poll(10_000), "the refused request went unanswered"
            assert client.recv_multipart()[1] == ERR
            # Exactly the serve loop's lock, so an unrelated locked semaphore
            # cannot vouch for an unlocked send.
            assert len(sems) == 1, sems
            assert locked_at_err_send == [True], (
                "the refusal reply went out without the send lock"
            )
        finally:
            client.close(linger=0)
            ctx.term()
            server.close()

    def test_a_refused_prelude_releases_the_claim(self, monkeypatch):
        """A refusal in _serve's own allocations (group, send lock, handler
        function) must release the _started claim so start() can retry."""
        import time

        import gevent.lock

        real_sem = gevent.lock.Semaphore
        refuse = [True]

        def refusing_sem(*a, **k):
            if refuse[0]:
                refuse[0] = False
                raise MemoryError("no semaphore for you")
            return real_sem(*a, **k)

        monkeypatch.setattr(gevent.lock, "Semaphore", refusing_sem)
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        try:
            deadline = time.monotonic() + 5
            while server._started and time.monotonic() < deadline:
                gevent.sleep(0.05)
            assert not server._started, "the dead prelude left the bridge claimed"
            monkeypatch.undo()

            server.start()

            async def go():
                client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
                try:
                    return await client.call(lambda: "reborn", timeout=10)
                finally:
                    client.close()

            assert asyncio.run(go()) == "reborn"
        finally:
            server.close()

    def test_a_dead_serve_loop_releases_its_claim(self):
        """A real mid-serve failure (poll raising) releases the claim so start()
        rebuilds."""
        import time

        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        try:
            assert server._transport is not None
            server._transport.sock.close()  # the loop's next poll raises
            deadline = time.monotonic() + 5
            while server._started and time.monotonic() < deadline:
                gevent.sleep(0.05)
            assert not server._started, "the dead loop left the bridge claimed"

            server.start()  # the claim was released, so this rebuilds

            async def go():
                client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
                try:
                    return await client.call(lambda: "reborn", timeout=10)
                finally:
                    client.close()

            assert asyncio.run(go()) == "reborn"
        finally:
            server.close()

    def test_close_returns_only_after_handlers_unwind(self):
        """close() returns only after handlers have unwound through their finally
        (group.kill(block=False) merely schedules the GreenletExit)."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        _unwound.clear()

        async def go():
            client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
            try:
                with contextlib.suppress(TimeoutError):
                    await client.call(_hang_until_killed, timeout=1)
            finally:
                client.close()

        try:
            asyncio.run(go())
            gevent.sleep(0.5)  # the hub is ours again; the handler parks
        finally:
            server.close()
        assert _unwound, "close() returned before the handler's finally ran"


class TestStartBeforeTheLoop:
    def test_start_outside_a_running_loop_defers_the_reader(self):
        """A caller sets a policy loop, start()s the client outside any running
        loop, then drives that loop with run_until_complete: deferring the reader
        to call() serves it."""
        addr = _make_addr()
        server = ProcessBridge(addr, mode=ProcessBridge.Mode.SERVER).start()
        client = ProcessBridge(addr, mode=ProcessBridge.Mode.CLIENT)
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            client.start()  # no loop running here
            result = loop.run_until_complete(
                client.call(lambda x, y: x + y, 2, 3, timeout=10)
            )
            assert result == 5
        finally:
            client.close()
            loop.close()
            asyncio.set_event_loop(None)
            server.close()
