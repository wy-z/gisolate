# pyright: reportAttributeAccessIssue=false, reportGeneralTypeIssues=false
"""Tests for gisolate.proxy module (ProcessProxy)."""

import contextlib
import multiprocessing
import os
import signal
import time
from unittest.mock import MagicMock

import gevent
import pytest

from gisolate import _internal, hub
from gisolate._internal import ProcessError
from gisolate.proxy import (
    ProcessProxy,
    _proc_exited,
    get_default_mp_context,
    set_default_mp_context,
)

from .helpers import (
    HostileTraceback,
    UnprintableError,
    Unserializable,
    adder_factory,
    blocking_connect_factory,
    cancel_leaker_factory,
    cancel_swallower_factory,
    exit_once_factory,
    nested_process_error_factory,
    slow_build_factory,
    slow_marking_build,
    slow_connect_factory,
    stateful_factory,
    swallower_factory,
    sync_wrapped_async_factory,
    tracker_factory,
    unprintable_factory,
    wait_bound,
)


class TestDefaultMpContext:
    def test_default_is_spawn(self):
        set_default_mp_context(None)
        ctx = get_default_mp_context()
        assert ctx.get_start_method() == "spawn"

    def test_set_and_get(self):
        custom = multiprocessing.get_context("fork")
        set_default_mp_context(custom)
        assert get_default_mp_context() is custom
        set_default_mp_context(None)


class TestProcessProxyCreate:
    def test_create_and_call(self):
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(2, 3) == 5

    def test_remote_exception(self):
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            with pytest.raises(ValueError, match="intentional error"):
                proxy.fail()

    def test_remote_timeout_error_not_masked_asyncio_worker(self):
        """A client-raised TimeoutError must keep its message — the asyncio
        worker's deadline handling must not rewrite it (asyncio.TimeoutError
        is builtin TimeoutError since 3.10)."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            with pytest.raises(TimeoutError, match="quota exceeded"):
                proxy.raise_timeout()

    def test_client_cancelled_error_still_replies(self):
        """A CancelledError leaked by client code (a BaseException) must come back as
        an error reply, not strand the caller; cancellation of the handler task
        itself still propagates."""
        with ProcessProxy.create(cancel_leaker_factory, timeout=10) as proxy:
            with pytest.raises(Exception, match="CancelledError") as excinfo:
                proxy.with_timeout(3).leak_cancelled()
            # The child's error reply, not the parent giving up.
            assert "timed out after" not in str(excinfo.value)
            assert proxy.add(1, 2) == 3  # worker still serving

    def test_unprintable_client_error_still_replies(self):
        """Formatting the error reply must not itself raise (an exception whose
        __str__ blows up)."""
        with ProcessProxy.create(unprintable_factory, timeout=10) as proxy:
            with pytest.raises(Exception) as excinfo:
                proxy.with_timeout(3).boom()
            assert excinfo.type.__name__ == "UnprintableError"  # not a timeout
            assert proxy.add(1, 2) == 3  # worker still serving

    def test_a_cancelled_build_becomes_the_client(self):
        """Same rule one step earlier: a synchronous factory runs where cancellation
        does not reach, so its client is the next call's, not an orphan rebuilt per
        retry."""
        with ProcessProxy.create(slow_build_factory, timeout=10) as proxy:
            wait_bound(proxy)  # else the 0.3s is spent on child startup
            with pytest.raises(TimeoutError):
                proxy.with_timeout(0.3).ping()
            assert proxy.ping() == "pong"
            assert proxy.build_count() == 1
            assert proxy.close_count() == 0

    def test_a_build_landing_during_shutdown_is_still_closed(self, tmp_path):
        """The drain fixes its task set when it starts: a shielded build finishing
        inside the wait schedules a dispose that must still run."""
        import functools

        marker = tmp_path / "closed.txt"
        proxy = ProcessProxy.create(
            functools.partial(slow_marking_build, str(marker)), timeout=10
        )
        wait_bound(proxy)  # else the 0.3s is spent on child startup
        with pytest.raises(TimeoutError):
            proxy.with_timeout(0.3).ping()
        proxy.shutdown(timeout=10)  # arrives while the build is still running

        assert marker.exists() and marker.read_text().count("closed") == 1

    def test_a_build_outlasting_the_drain_is_still_closed(self, tmp_path):
        """Past the six-second drain the teardown joins the build itself: off_loop's
        executor thread outlives asyncio.run's cancellation, and its client needs a
        closer."""
        import functools

        marker = tmp_path / "closed.txt"
        proxy = ProcessProxy.create(
            functools.partial(slow_marking_build, str(marker), 7.0), timeout=10
        )
        wait_bound(proxy)  # else the 0.3s is spent on child startup
        with pytest.raises(TimeoutError):
            proxy.with_timeout(0.3).ping()
        proxy.shutdown(timeout=20)  # drain expires with the build still running

        assert marker.exists() and marker.read_text().count("closed") == 1

    def test_a_factory_that_exits_does_not_take_the_worker_with_it(self):
        """SystemExit inside a task is re-raised into the event loop: a client's
        sys.exit during build must not end the worker."""
        with ProcessProxy.create(exit_once_factory, timeout=10) as proxy:
            with pytest.raises(Exception) as excinfo:
                proxy.add(1, 2)
            assert "SystemExit" in str(excinfo.value)
            assert proxy.add(1, 2) == 3  # same worker, still serving

    def test_private_attr_raises(self):
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            with pytest.raises(AttributeError):
                proxy._secret

    def test_a_cancelled_connect_keeps_the_client_it_built(self):
        """The worker owns initialisation: a caller losing interest does not
        invalidate the client, and connect() cannot be stopped anyway, so the build
        finishes and serves every later call."""
        with ProcessProxy.create(slow_connect_factory, timeout=10) as proxy:
            wait_bound(proxy)  # else the 0.3s is spent on child startup
            with pytest.raises(TimeoutError):
                proxy.with_timeout(0.3).is_ready()
            assert proxy.is_ready() is True  # the same build, finished
            assert proxy.connect_count() == 1  # and only one ever ran
            assert proxy.close_count() == 0  # nothing was thrown away


class TestProcessProxySubclass:
    def test_subclass_pattern(self):
        class AdderProxy(ProcessProxy):
            client_factory = staticmethod(adder_factory)

        with AdderProxy() as proxy:
            assert proxy.add(10, 20) == 30


class TestProcessProxyRestart:
    def test_restart_process(self):
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            pid1 = proxy.pid()
            proxy.restart_process()
            pid2 = proxy.pid()
            assert pid1 != pid2
            assert pid2 != os.getpid()

    def test_shutdown_then_execute_raises(self):
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        proxy.shutdown()
        with pytest.raises(RuntimeError, match="shutdown"):
            proxy.add(1, 2)

    def test_reaped_child_detected_and_restarted(self):
        """A gevent parent's libev loop steals child reaps, so ``is_alive()`` answers
        True forever; the proxy must see through it via the sentinel."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.echo("warm") == "warm"
            process = proxy._process
            pid = process.pid
            os.kill(pid, signal.SIGKILL)
            # Steal the reap exactly as libev's child watcher does. It may
            # legitimately have beaten us to it — same end state.
            with contextlib.suppress(ChildProcessError):
                os.waitpid(pid, 0)
            # mp bookkeeping is now permanently wrong…
            assert process.is_alive()
            # …but the sentinel is not.
            assert not proxy._is_alive()
            # The next call restarts the child and serves.
            assert proxy.echo("back") == "back"
            assert proxy.pid() != pid

    def test_dead_child_in_cooldown_fails_fast(self):
        """A child dying within the cooldown window must not respawn on
        every execute; the call fails fast instead of burning its timeout."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            proxy.restart_process()  # stamps _last_restart
            pid = proxy._process.pid
            os.kill(pid, signal.SIGKILL)
            with contextlib.suppress(ChildProcessError):
                os.waitpid(pid, 0)
            start = time.monotonic()
            # "not running" (restart skipped) or "disconnected" (reader won
            # the race and flushed) — both are the intended fast failure.
            with pytest.raises(ProcessError):
                proxy.add(1, 2)
            assert time.monotonic() - start < proxy.timeout  # no rpc-timeout burn

    def test_teardown_racing_registration_fails_fast(self):
        """_stop landing between the liveness check and request registration leaves
        the request pending with no socket: it must raise, not sit out the timeout."""
        with ProcessProxy.create(adder_factory, timeout=5) as proxy:
            assert proxy.add(1, 2) == 3
            alive, fired = proxy._is_alive, []

            def racing_is_alive():
                ok = alive()
                if ok and not fired:  # once, at the exact window
                    fired.append(1)
                    proxy._stop()
                return ok

            proxy._is_alive = racing_is_alive
            start = time.monotonic()
            with pytest.raises(ProcessError):
                proxy.add(1, 2)
            assert time.monotonic() - start < proxy.timeout


class TestProcessProxyGeventWorker:
    def test_with_patch_kwargs(self):
        with ProcessProxy.create(
            adder_factory,
            timeout=10,
            patch_kwargs={"thread": False, "os": False},
        ) as proxy:
            assert proxy.add(5, 6) == 11

    def test_remote_timeout_error_not_masked(self):
        """A TimeoutError raised BY the remote method must propagate with its
        original message, not be rewritten as a local wait-timeout."""
        with ProcessProxy.create(
            adder_factory,
            timeout=10,
            patch_kwargs={"thread": False, "os": False},
        ) as proxy:
            with pytest.raises(TimeoutError, match="quota exceeded"):
                proxy.raise_timeout()


class TestProcessProxyConcurrency:
    def test_concurrent_calls(self):
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            greenlets = [gevent.spawn(proxy.add, i, i) for i in range(10)]
            gevent.joinall(greenlets, timeout=15)
            results = sorted(g.value for g in greenlets if g.value is not None)
            assert results == [i * 2 for i in range(10)]


class TestMaxConcurrency:
    def test_asyncio_worker_limits_concurrency(self):
        with ProcessProxy.create(
            tracker_factory, timeout=10, max_concurrency=2
        ) as proxy:
            greenlets = [gevent.spawn(proxy.run, 0.3) for _ in range(6)]
            gevent.joinall(greenlets, timeout=15)
            peak = proxy.get_peak()
            assert peak <= 2

    def test_gevent_worker_limits_concurrency(self):
        with ProcessProxy.create(
            tracker_factory,
            timeout=10,
            max_concurrency=2,
            patch_kwargs={"thread": False, "os": False},
        ) as proxy:
            greenlets = [gevent.spawn(proxy.run, 0.3) for _ in range(6)]
            gevent.joinall(greenlets, timeout=15)
            peak = proxy.get_peak()
            assert peak <= 2

    def test_unlimited_concurrency_by_default(self):
        with ProcessProxy.create(tracker_factory, timeout=10) as proxy:
            greenlets = [gevent.spawn(proxy.run, 0.3) for _ in range(6)]
            gevent.joinall(greenlets, timeout=15)
            peak = proxy.get_peak()
            assert peak > 2

    def test_asyncio_saturated_pool_keeps_consuming_requests(self):
        """A client that swallows the cancellation its deadline raises keeps the
        only slot for good; the queued call must still be answered (see
        TestGeventWorkerDeadlineIsolation for the twin)."""
        with ProcessProxy.create(
            cancel_swallower_factory, timeout=5, max_concurrency=1
        ) as proxy:
            assert proxy.add(0, 0) == 0  # warmup: child booted and responsive
            hog = gevent.spawn(proxy.with_timeout(30).swallow_and_hang)
            gevent.sleep(0.5)  # hog occupies the only slot
            try:
                # The child's own deadline reply ("add timed out"), not the
                # parent giving up after its grace period ("... after 1s").
                with pytest.raises(TimeoutError) as excinfo:
                    proxy.with_timeout(1).add(1, 2)
                assert "after" not in str(excinfo.value)
            finally:
                hog.kill(block=False)
                proxy.shutdown(timeout=0.2)


def _swallower_proxy():
    return ProcessProxy.create(
        swallower_factory,
        timeout=5,
        max_concurrency=1,
        patch_kwargs={"thread": False, "os": False},
    )


class TestGeventWorkerDeadlineIsolation:
    """The gevent worker's per-call deadline must hold even against client
    code that swallows the injected TimeoutError, and saturated admission
    slots must never stop the worker from consuming requests."""

    def test_swallowed_timeout_still_replies_and_frees_slot(self):
        with _swallower_proxy() as proxy:
            with pytest.raises(TimeoutError) as excinfo:
                proxy.with_timeout(1).swallow_and_hang()
            # The child's own deadline reply ("... timed out"), not the
            # parent giving up after its grace period ("... after 1s").
            assert "after" not in str(excinfo.value)
            # The hung call's slot must be reclaimed: the next call runs.
            assert proxy.add(1, 2) == 3

    def test_saturated_pool_keeps_consuming_requests(self):
        with _swallower_proxy() as proxy:
            assert proxy.add(0, 0) == 0  # warmup: child booted and responsive
            hog = gevent.spawn(proxy.with_timeout(30).swallow_and_hang)
            gevent.sleep(0.5)  # hog occupies the only slot
            try:
                # This queued request must not block the receive loop: the
                # child must still read it and reply with its own deadline
                # ("add timed out"), not leave the parent to give up on an
                # unresponsive worker ("... after 1s").
                with pytest.raises(TimeoutError) as excinfo:
                    proxy.with_timeout(1).add(1, 2)
                assert "after" not in str(excinfo.value)
            finally:
                hog.kill(block=False)
                proxy.shutdown(timeout=0.2)

    def test_slot_stays_held_until_killed_call_unwinds(self):
        """A timed-out call's slot is not reusable while its GreenletExit unwind
        (e.g. a yielding finally) still runs, or max_concurrency is violated."""
        with _swallower_proxy() as proxy:
            assert proxy.add(0, 0) == 0  # warmup
            with pytest.raises(TimeoutError):
                proxy.with_timeout(1).hang_with_slow_cleanup()
            with pytest.raises(TimeoutError):
                proxy.with_timeout(1).hang_with_slow_cleanup()
            gevent.sleep(2.5)  # let cleanups finish
            assert proxy.get_peak() == 1

    def test_client_base_exception_still_replies(self):
        """A BaseException from client code (gevent.Timeout is one) comes back as an
        error reply."""
        with _swallower_proxy() as proxy:
            with pytest.raises(Exception, match="Timeout") as excinfo:
                proxy.with_timeout(3).escaping_base_exception()
            # The child's error reply, not the parent giving up.
            assert "timed out after" not in str(excinfo.value)

    def test_unprintable_client_error_still_replies(self):
        """A raising __str__ must not escape the invoke greenlet."""
        with ProcessProxy.create(
            unprintable_factory, timeout=5, patch_kwargs={"thread": False, "os": False}
        ) as proxy:
            with pytest.raises(Exception) as excinfo:
                proxy.with_timeout(3).boom()
            assert excinfo.type.__name__ == "UnprintableError"

    def test_client_raised_greenlet_exit_is_an_error(self):
        """gevent treats GreenletExit as a *successful* greenlet outcome; the
        worker must not forward it as an OK result."""
        with _swallower_proxy() as proxy:
            with pytest.raises(Exception, match="self_kill killed"):
                proxy.self_kill()


class TestPerCallTimeout:
    def test_with_timeout_overrides_default(self):
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            with pytest.raises(TimeoutError):
                proxy.with_timeout(0.5).slow(1.5)

    def test_with_timeout_allows_longer(self):
        with ProcessProxy.create(adder_factory, timeout=1) as proxy:
            assert proxy.with_timeout(10).slow(0.5) == "done"

    def test_timeout_kwarg_forwarded_to_remote(self):
        """Ensure 'timeout' kwarg is not consumed by execute()."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.echo_timeout(timeout=42) == 42

    def test_outer_gevent_timeout_not_relabeled(self):
        """A caller's enclosing gevent.Timeout surfaces as that Timeout, not as this
        call's TimeoutError."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            timer = gevent.Timeout.start_new(0.3)
            try:
                with pytest.raises(gevent.Timeout) as excinfo:
                    proxy.slow(1.5)
                assert excinfo.value is timer
            finally:
                timer.close()

    def test_outer_timeout_during_stop_not_swallowed(self):
        """A caller's enclosing gevent.Timeout firing while _stop waits on the
        reader propagates as their cancellation; the teardown still completes (the
        child is reaped)."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        proc = proxy._process
        try:
            assert proxy.add(1, 1) == 2
            # Wedge the reader-kill step so the caller's timer fires inside it.
            proxy._reader.kill = lambda *_a, **_k: gevent.sleep(5)
            timer = gevent.Timeout.start_new(0.3)
            try:
                with pytest.raises(gevent.Timeout) as excinfo:
                    proxy.shutdown()
                assert excinfo.value is timer
            finally:
                timer.close()
            # Fired mid-teardown, after state was detached: _stop's finally must
            # still reap the child.
            assert _proc_exited(proc)
        finally:
            if not _proc_exited(proc):
                proc.terminate()
                proc.join(timeout=1)

    def test_outer_timeout_during_cleanup_fails_pending(self):
        """A caller's enclosing gevent.Timeout firing inside the finally's teardown
        (_cleanup_process's joins are switch points) must not skip failing pending
        waiters: teardown runs on a detached greenlet that finishes regardless."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        proc = proxy._process
        waiter = gevent.event.AsyncResult()
        try:
            assert proxy.add(1, 1) == 2
            # Wedge a finally-stage step so the timer fires inside teardown,
            # before the pending-fail loop.
            proxy._pending[999] = waiter
            orig_cleanup = proxy._cleanup_process

            def slow_cleanup(p):
                gevent.sleep(0.5)
                orig_cleanup(p)

            proxy._cleanup_process = slow_cleanup
            timer = gevent.Timeout.start_new(0.2)
            try:
                with pytest.raises(gevent.Timeout) as excinfo:
                    proxy.shutdown()
                assert excinfo.value is timer
            finally:
                timer.close()
            # The detached greenlet keeps going: the waiter is failed and the
            # child reaped.
            for _ in range(60):
                if waiter.ready():
                    break
                gevent.sleep(0.05)
            assert isinstance(waiter.exception, ProcessError)
            assert _proc_exited(proc)
        finally:
            if not _proc_exited(proc):
                proc.terminate()
                proc.join(timeout=1)


class TestCrossThreadCalls:
    """Calls from a native (non-owner) OS thread must marshal the socket
    send to the main hub — the zmq.green socket is single-thread-owned."""

    def test_call_from_native_thread(self):
        Thread = gevent.monkey.get_original("threading", "Thread")
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            box = {}

            def worker():
                try:
                    box["result"] = proxy.add(7, 8)
                except Exception as e:  # noqa: BLE001
                    box["error"] = e

            t = Thread(target=worker)
            t.start()
            t.join(timeout=15)

        assert box.get("error") is None
        assert box["result"] == 15

    def test_concurrent_native_threads(self):
        Thread = gevent.monkey.get_original("threading", "Thread")
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            results: list[int] = []
            lock = gevent.monkey.get_original("threading", "Lock")()

            def worker(i):
                r = proxy.add(i, i)
                with lock:
                    results.append(r)

            threads = [Thread(target=worker, args=(i,)) for i in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=15)

        assert sorted(results) == [2 * i for i in range(8)]

    def test_send_fails_fast_when_hub_unresponsive(self, monkeypatch):
        """A wedged main hub must make a non-owner send time out and raise
        TimeoutError, without triggering a (futile) child restart."""
        Thread = gevent.monkey.get_original("threading", "Thread")
        with ProcessProxy.create(adder_factory, timeout=0.5) as proxy:
            # Simulate a wedged hub: scheduled callbacks are dropped.
            monkeypatch.setattr(hub, "_schedule", lambda *_: None)
            restarts: list[int] = []
            monkeypatch.setattr(proxy, "restart_process", lambda: restarts.append(1))

            box: dict = {}

            def worker():
                try:
                    proxy.add(1, 2)
                except Exception as e:  # noqa: BLE001
                    box["error"] = e

            t = Thread(target=worker)
            t.start()
            t.join(timeout=10)

        err = box.get("error")
        assert isinstance(err, TimeoutError)
        assert "main hub unresponsive" in str(err)
        assert restarts == []

    def test_a_restart_from_a_native_thread_keeps_the_owner(self):
        """Under patch_all the marshal guard does not fire for a raw OS thread, so
        _start runs inline there; it must not re-record that thread as the owner."""
        Thread = gevent.monkey.get_original("threading", "Thread")
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            owner = proxy._owner
            box: dict = {}

            def worker():
                try:
                    proxy.restart_process()
                    box["owner"] = proxy._owner
                except BaseException as e:  # noqa: BLE001
                    box["error"] = e

            t = Thread(target=worker, daemon=True)
            t.start()
            # Cooperatively, not Thread.join: the restart now marshals, and a
            # blocking join would stop the very hub it is waiting on.
            deadline = time.monotonic() + 30
            while t.is_alive() and time.monotonic() < deadline:
                gevent.sleep(0.05)
            assert not t.is_alive(), "the marshal never came back"
            assert "error" not in box, box["error"]
            assert box["owner"] is owner, "a restart took ownership of the socket"
            assert proxy.add(2, 3) == 5

    def test_lifecycle_from_a_native_thread_marshals(self, monkeypatch):
        """Under patch_all gevent reports a raw OS thread's hub as the default one,
        so _start, restart_process and shutdown must not run inline on it."""
        Thread = gevent.monkey.get_original("threading", "Thread")
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            marshalled: list[str] = []
            real = hub.run_on_main_hub

            def spy(func, timeout=None):
                marshalled.append(getattr(func, "__name__", type(func).__name__))
                return real(func, timeout)

            monkeypatch.setattr(hub, "run_on_main_hub", spy)
            box: dict = {}

            def worker():
                try:
                    proxy.restart_process()
                    proxy.shutdown()
                except BaseException as e:  # noqa: BLE001
                    box["error"] = e

            t = Thread(target=worker, daemon=True)
            t.start()
            deadline = time.monotonic() + 30
            while t.is_alive() and time.monotonic() < deadline:
                gevent.sleep(0.05)
            assert not t.is_alive(), "a marshal never came back"
            assert "error" not in box, box["error"]
            assert len(marshalled) == 2, marshalled

    def test_the_wait_spends_what_the_marshal_left(self):
        """The send marshal and the reply wait spend ONE budget, not two."""
        import tempfile
        import uuid

        Thread = gevent.monkey.get_original("threading", "Thread")
        # Attached, with no host: nothing ever replies, so the wait is the only
        # thing that can end the call.
        address = f"ipc://{tempfile.gettempdir()}/gi-none-{uuid.uuid4().hex[:8]}.sock"
        proxy = ProcessProxy.attach(address, timeout=4)
        try:
            original = proxy._raw_send

            def slow_marshal(req_id, frames):
                gevent.sleep(3.5)  # a hub that is busy with something else
                original(req_id, frames)

            proxy._raw_send = slow_marshal
            box: dict = {}

            def worker():
                start = time.monotonic()
                try:
                    proxy.with_timeout(4).add(1, 2)
                except BaseException as e:  # noqa: BLE001
                    box["error"] = e
                box["elapsed"] = time.monotonic() - start

            t = Thread(target=worker, daemon=True)
            t.start()
            deadline = time.monotonic() + 30
            while t.is_alive() and time.monotonic() < deadline:
                gevent.sleep(0.05)
            assert not t.is_alive(), "the call never came back"
            assert isinstance(box.get("error"), TimeoutError), box.get("error")
            assert box["elapsed"] < 8.0, f"took {box['elapsed']:.1f}s of a 4s budget"
        finally:
            proxy.shutdown()

    def test_remote_timeout_error_not_masked_cross_thread(self):
        """Non-owner path (hub.AsyncResult): a remote TimeoutError must not be
        rewritten as a local wait-timeout (same type here)."""
        Thread = gevent.monkey.get_original("threading", "Thread")
        with ProcessProxy.create(
            adder_factory,
            timeout=10,
            patch_kwargs={"thread": False, "os": False},
        ) as proxy:
            box: dict = {}

            def worker():
                try:
                    proxy.raise_timeout()
                except Exception as e:  # noqa: BLE001
                    box["error"] = e

            t = Thread(target=worker)
            t.start()
            t.join(timeout=15)

        err = box.get("error")
        assert isinstance(err, TimeoutError)
        assert "quota exceeded" in str(err)

    def test_raw_send_drops_stale_request(self):
        """A late marshaled send no-ops once the request is gone, so a stale frame
        never reaches a replacement socket."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        proxy.shutdown()  # tears down the live process: _transport=None, _pending cleared
        stub = MagicMock()
        proxy._transport = _internal.ZmqTransport(stub, None, _internal.IpcLease.none())

        # Stale: req_id not pending -> dropped.
        proxy._raw_send(123, [b"a", b"b"])
        stub.send_multipart.assert_not_called()

        # Live: req_id pending -> forwarded.
        proxy._pending[7] = hub.AsyncResult()
        proxy._raw_send(7, [b"c", b"d"])
        stub.send_multipart.assert_called_once()


class TestSendFailureIsolation:
    def test_an_unserializable_argument_spares_the_worker(self):
        """A payload that cannot be built never reached the socket and says nothing
        about the child's health: no restart, no lost client state."""
        with ProcessProxy.create(stateful_factory, timeout=10) as proxy:
            proxy.remember("alpha")
            pid_before = proxy.pid()

            with pytest.raises(Exception) as excinfo:
                proxy.remember(Unserializable())
            assert not isinstance(excinfo.value, ProcessError)

            assert proxy.pid() == pid_before  # same child
            assert proxy.recall() == "alpha"  # with its state intact


class TestStolenReapCleanup:
    def test_a_stolen_reap_does_not_retain_the_child(self):
        """After libev steals the reap, join() must still drop the Process from
        multiprocessing's _children (no leaked descriptors, no atexit terminate of a
        recycled pid)."""
        import multiprocessing.process as mpp

        def open_fds():
            return len(os.listdir("/dev/fd"))

        before_children, before_fds = len(mpp._children), open_fds()
        for _ in range(3):
            proxy = ProcessProxy.create(adder_factory, timeout=5)
            assert proxy.add(1, 1) == 2
            pid = proxy._process.pid
            os.kill(pid, signal.SIGKILL)
            with contextlib.suppress(ChildProcessError):
                os.waitpid(pid, 0)  # steal the reap, exactly as libev does
            proxy.shutdown()

        assert len(mpp._children) == before_children
        assert open_fds() <= before_fds


class TestReapBeforeForget:
    def test_an_exited_child_is_reaped_before_it_is_forgotten(self):
        """A dead child with nobody having called waitpid is a zombie: dropping the
        Process must reap it."""
        from gisolate import proxy as proxy_mod

        proxy = ProcessProxy.create(adder_factory, timeout=5)
        try:
            assert proxy.add(1, 1) == 2
            process = proxy._process
            pid = process.pid
            process.terminate()
            for _ in range(200):
                if proxy_mod._proc_exited(process):
                    break
                gevent.sleep(0.05)
            assert proxy_mod._proc_exited(process)

            proxy_mod._forget_reaped(process)  # with no join before it
            with pytest.raises(ChildProcessError):
                os.waitpid(pid, os.WNOHANG)  # already reaped, not a zombie
        finally:
            proxy.shutdown()


class TestLiveChildIsNotForgotten:
    def test_a_running_child_keeps_its_tracking(self, monkeypatch):
        """`returncode is None` also means "still running": a child that outlived
        the SIGKILL grace must keep its descriptors and tracking."""
        import multiprocessing.process as mpp

        from gisolate import proxy as proxy_mod

        with ProcessProxy.create(adder_factory, timeout=5) as proxy:
            assert proxy.add(1, 1) == 2
            process = proxy._process
            monkeypatch.setattr(proxy_mod, "_proc_exited", lambda _p: False)
            proxy_mod._forget_reaped(process)
            monkeypatch.undo()
            assert process in mpp._children


class TestRevivalMarshal:
    def test_a_revival_from_a_spawned_greenlet_terminates(self, monkeypatch):
        """current_thread is per GREENLET, so the marshal target must be the body
        (as _start does), not a method that re-tests and re-marshals forever."""
        with ProcessProxy.create(adder_factory, timeout=5) as proxy:
            assert proxy.add(1, 1) == 2
            pid = proxy._process.pid
            os.kill(pid, signal.SIGKILL)
            with contextlib.suppress(ChildProcessError):
                os.waitpid(pid, 0)

            marshals: list[int] = []
            real = hub.run_on_main_hub

            def counting(func, timeout=None):
                marshals.append(1)
                if len(marshals) > 20:
                    raise RuntimeError("remarshal loop")
                return real(func, timeout)

            monkeypatch.setattr(hub, "run_on_main_hub", counting)
            call = gevent.spawn(proxy.add, 2, 3)  # a greenlet, not the main one
            call.join(timeout=30)
            assert call.successful(), call.exception
            assert call.value == 5
            assert len(marshals) < 5, f"{len(marshals)} marshals for one revival"


class TestRevivalCoalescing:
    def test_a_late_reviver_leaves_the_new_generation_alone(self):
        """Two callers that saw the same dead transport both reach the restart: the
        second must not tear down the generation the first just built (an attached
        proxy has no cooldown)."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            stale = proxy._transport

            proxy.restart_process()  # the first caller rebuilds
            fresh = proxy._transport
            assert fresh is not stale

            # The second arrives late, holding the generation it found dead.
            proxy._revive(stale, time.monotonic() + 10)
            assert proxy._transport is fresh, "the late reviver took it down"
            assert proxy.add(2, 3) == 5


class TestRemoteErrorsAreAnswers:
    def test_a_remote_process_error_does_not_count_as_a_transport_failure(self):
        """A ProcessError the WORKER raised (a nested proxy's) is this call's answer,
        not evidence against our transport: it does not count toward restart."""
        with ProcessProxy.create(nested_process_error_factory, timeout=10) as proxy:
            pid_before = proxy.pid()
            for _ in range(proxy.auto_restart_threshold + 2):
                with pytest.raises(ProcessError, match="inner proxy is down"):
                    proxy.relay()
            assert proxy.pid() == pid_before, "a healthy worker was restarted"


class TestRestartStormIsolation:
    def test_a_restarts_own_failures_do_not_restart_it_again(self):
        """A restart fails every pending call at once: those failures must not count
        toward auto_restart_threshold for the new generation."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            restarts = []
            original = proxy._restart_on_owner

            def counting():
                restarts.append(1)
                original()

            proxy._restart_on_owner = counting

            # More pending calls than the threshold, all failed by one restart.
            assert proxy.auto_restart_threshold < 12
            calls = [gevent.spawn(proxy.slow, 30) for _ in range(12)]
            gevent.sleep(0.5)  # let them register
            proxy.restart_process()
            gevent.joinall(calls, timeout=20)

            assert len(restarts) == 1, f"{len(restarts)} restarts for one death"
            assert proxy.add(2, 3) == 5


class TestBackpressureIsolation:
    def test_a_full_send_queue_spares_the_worker(self):
        """A full DEALER queue (NOBLOCK raising) is backpressure, not a transport
        failure: no restart, no loss of client state."""
        import zmq

        with ProcessProxy.create(stateful_factory, timeout=10) as proxy:
            assert proxy.remember("alpha")
            pid_before = proxy.pid()
            assert proxy._transport is not None
            sock = proxy._transport.sock
            real_send = sock.send_multipart

            def queue_full(*_args, **_kwargs):
                raise zmq.Again()

            sock.send_multipart = queue_full
            with pytest.raises(ProcessError):
                proxy.recall()
            sock.send_multipart = real_send

            assert proxy.pid() == pid_before  # same child
            assert proxy.recall() == "alpha"  # with its state intact


class TestStartInProgress:
    def test_a_failed_start_can_be_retried(self, monkeypatch):
        """The in-progress flag is set only once the fallible work is under way, so a
        failure cannot leave every later start returning at the guard."""
        import zmq.green

        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            proxy._stop()

            def no_context():
                raise zmq.ZMQError(zmq.EINVAL)

            monkeypatch.setattr(zmq.green, "Context", no_context)
            with pytest.raises(zmq.ZMQError):
                proxy._start_on_owner()
            assert not proxy._starting  # not wedged
            monkeypatch.undo()
            assert proxy.add(2, 3) == 5  # and it recovers


def _record_socket_paths(monkeypatch):
    """The socket path of every child a start launches, in order (a failed start
    publishes nothing to read back)."""
    paths = []
    real_private = _internal.IpcLease.private

    def record(address):
        lease = real_private(address)
        paths.append(lease._path)
        return lease

    monkeypatch.setattr(_internal.IpcLease, "private", record)
    return paths


class TestFailedStartCleansUp:
    def test_a_failure_after_spawn_leaves_no_socket_file(self, monkeypatch):
        """A start that fails after spawning the child publishes nothing, so the
        failure path must unlink the socket file itself."""
        from gisolate import proxy as proxy_mod

        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            proxy._stop()
            paths = _record_socket_paths(monkeypatch)
            bound = []

            def fail_once_bound(*_args, **_kwargs):
                # Fail only once the child listens: a mid-boot terminate leaves no file.
                deadline = time.monotonic() + 10
                while not os.path.exists(paths[0]) and time.monotonic() < deadline:
                    gevent.sleep(0.05)
                bound.append(os.path.exists(paths[0]))
                raise RuntimeError("post-spawn failure")

            monkeypatch.setattr(proxy_mod.log, "info", fail_once_bound)
            with pytest.raises(RuntimeError):
                proxy._start_on_owner()
            monkeypatch.undo()

            assert bound == [True], "child never bound its socket"
            assert not os.path.exists(paths[0])
            assert proxy.add(2, 3) == 5  # and the proxy still recovers

    def test_an_interrupted_failed_start_still_reaps_the_child(self, monkeypatch):
        """That cleanup is interruptible (joins are switch points) and nothing was
        published for _stop to find: an enclosing timeout must not strand the child
        or its socket file."""
        from gisolate import proxy as proxy_mod

        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            proxy._stop()
            paths = _record_socket_paths(monkeypatch)
            bound, timers, children = [], [], []

            def fail_once_bound(*_args, **_kwargs):
                deadline = time.monotonic() + 10
                while not os.path.exists(paths[0]) and time.monotonic() < deadline:
                    gevent.sleep(0.05)
                bound.append(os.path.exists(paths[0]))
                # Started here, so it fires inside the cleanup below rather
                # than during the spawn we just waited out.
                timers.append(gevent.Timeout.start_new(0.2))
                raise RuntimeError("post-spawn failure")

            original_cleanup = proxy._cleanup_process

            def slow_cleanup(process):
                children.append(process)
                gevent.sleep(0.5)  # wedged, so the timer lands in here
                original_cleanup(process)

            monkeypatch.setattr(proxy_mod.log, "info", fail_once_bound)
            proxy._cleanup_process = slow_cleanup
            try:
                with pytest.raises(gevent.Timeout) as excinfo:
                    proxy._start_on_owner()
                assert excinfo.value is timers[0]
            finally:
                timers[0].close()
            monkeypatch.undo()

            assert bound == [True], "child never bound its socket"
            # The detached cleanup unlinks the file a hub turn after the child is
            # seen dead, so wait for both.
            for _ in range(60):
                if (
                    children
                    and _proc_exited(children[0])
                    and not os.path.exists(paths[0])
                ):
                    break
                gevent.sleep(0.05)
            assert children and _proc_exited(children[0]), "child left running"
            assert not os.path.exists(paths[0])


class TestFinalizer:
    def test_it_removes_the_socket_file_too(self):
        """__del__ must release the lease too, or paths that reach it leave the
        socket file behind. Called directly: a proxy with a running reader is
        reachable from the hub and never collected (see README, Known limits)."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        assert proxy.add(1, 1) == 2
        path = proxy._lease._path
        assert os.path.exists(path), "child never bound"

        proxy.__del__()
        assert not os.path.exists(path)
        proxy._process.join(timeout=5)

    def test_a_teardown_step_that_raises_still_releases_everything(self):
        """The detached teardown runs child, lease, waiters in a straight line: a
        failure in the middle must not skip the rest (join() would not report it)."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        assert proxy.add(1, 1) == 2
        path = proxy._lease._path
        proxy._cleanup_process = lambda _process: (_ for _ in ()).throw(
            RuntimeError("the child would not go quietly")
        )
        waiter = hub.AsyncResult()
        proxy._pending[999] = waiter

        proxy._stop(_internal.ProcessError("stopped"))

        assert not os.path.exists(path)
        with pytest.raises(ProcessError):
            waiter.get(timeout=5)


class TestStaleReader:
    def test_a_reader_outliving_its_stop_leaves_the_next_one_alone(self):
        """_stop's kill is bounded, so a stale reader can outlive it: it must not
        re-read the proxy and drain the socket a later _start published."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            stale = proxy._reader
            stale.kill = lambda *_args, **_kwargs: None  # the kill that misses
            # Wedge it so it wakes only after the restart published a replacement,
            # the one interleaving where the stale reader does harm.
            assert proxy._transport is not None
            proxy._transport.sock.poll = lambda *_a, **_k: gevent.sleep(2.0)
            gevent.sleep(0.1)  # let it finish the poll it is in and enter that one

            proxy.restart_process()
            new_pid = proxy.pid()

            stale.join(timeout=10)
            assert stale.dead, "the stale reader kept draining the new socket"
            assert proxy.pid() == new_pid
            assert proxy.add(2, 3) == 5


class TestReaderIsolation:
    """The reader greenlet is shared by every pending call, so what happens to
    it when a REPLY cannot be deserialized decides what happens to all of them."""

    def test_a_kill_landing_in_deserialization_is_not_answered(self, monkeypatch):
        """_stop kills the reader and waits on it; unpickling can switch, so the
        kill may land inside it: answering that as a bad response would leave a
        reader that outlives the stop."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            reader = proxy._reader

            def killed(_payload):
                raise gevent.GreenletExit("kill landed inside loads")

            monkeypatch.setattr(_internal.SmartPickle, "loads", staticmethod(killed))
            with pytest.raises(ProcessError):
                proxy.add(2, 2)
            reader.join(timeout=5)
            assert reader.dead, "the kill was answered as a bad response instead"

    def test_an_unprintable_deserialization_error_spares_the_reader(
        self, monkeypatch
    ):
        """The failure is raised by client code, so formatting it can raise too: it
        must not escape the reader."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            reader, pid_before = proxy._reader, proxy.pid()

            def unprintable(_payload):
                raise UnprintableError("payload")

            monkeypatch.setattr(
                _internal.SmartPickle, "loads", staticmethod(unprintable)
            )
            with pytest.raises(ProcessError):
                proxy.add(2, 2)
            monkeypatch.undo()

            reader.join(timeout=2)  # it must NOT end
            assert not reader.dead
            assert proxy.add(3, 4) == 7
            assert proxy.pid() == pid_before, "a healthy worker was replaced"

    def test_a_failure_whose_traceback_exits_spares_the_reader(self, monkeypatch):
        """A cleanly deserialized reply is not the end of client code: reading
        __remote_traceback__ for logging must not kill the reader."""
        with ProcessProxy.create(adder_factory, timeout=10) as proxy:
            assert proxy.add(1, 1) == 2
            reader = proxy._reader

            def hostile(_payload):
                return HostileTraceback("the failure the caller is owed")

            monkeypatch.setattr(_internal.SmartPickle, "loads", staticmethod(hostile))
            with pytest.raises(Exception):
                proxy.add(1)  # fails in the worker, so the reply is an error
            monkeypatch.undo()

            reader.join(timeout=2)  # it must NOT end
            assert not reader.dead
            assert proxy.add(3, 4) == 7


class TestCreateAcceptsAnyCallable:
    def test_a_partial_factory_works(self):
        """create() is typed for any Callable, and functools.partial — the
        obvious way to bind a factory's arguments — has no __qualname__."""
        import functools

        with ProcessProxy.create(functools.partial(adder_factory), timeout=10) as proxy:
            assert proxy.add(2, 3) == 5


class TestAsyncioWorkerUserCode:
    """The loop thread is shared by every call in flight, and under serve() by
    every attached process."""

    def test_a_blocking_connect_does_not_wedge_the_worker(self):
        """A synchronous connect() on the loop thread must not defeat the deadline
        meant to bound it."""
        with ProcessProxy.create(blocking_connect_factory, timeout=10) as proxy:
            wait_bound(proxy)
            start = time.monotonic()
            with pytest.raises(TimeoutError):
                proxy.with_timeout(0.5).ping()
            assert time.monotonic() - start < 2.0  # the deadline fired, not connect

    def test_a_sync_method_returning_a_coroutine_is_awaited(self):
        """iscoroutinefunction is false for a sync wrapper around an async def: its
        coroutine must still be awaited, not serialized."""
        with ProcessProxy.create(sync_wrapped_async_factory, timeout=10) as proxy:
            assert proxy.add(2, 3) == 5


class TestReaderSpawnRefused:
    def test_a_start_whose_reader_cannot_spawn_leaves_nothing_behind(
        self, monkeypatch
    ):
        """A spawn that refuses must roll back the published child, transport and
        socket file before __init__ raises (the asyncio starts do, the gevent ones
        must too)."""
        paths = _record_socket_paths(monkeypatch)
        real_spawn = gevent.spawn

        def refuse(fn, *args, **kwargs):
            if getattr(fn, "__name__", "") == "_read_loop":
                raise RuntimeError("the hub refused a greenlet")
            return real_spawn(fn, *args, **kwargs)

        children = set(multiprocessing.process._children)
        monkeypatch.setattr(gevent, "spawn", refuse)
        with pytest.raises(RuntimeError, match="refused"):
            ProcessProxy.create(adder_factory, timeout=10)
        monkeypatch.undo()

        # Read at once, not after a collection: the rollback is what makes the
        # child gone by the time the caller sees the exception.
        assert not set(multiprocessing.process._children) - children
        [path] = paths
        assert not os.path.exists(path)


class TestTeardownWithoutAGreenlet:
    def test_a_stop_whose_spawn_is_refused_still_releases_everything(
        self, monkeypatch
    ):
        """The teardown runs detached so an enclosing timeout cannot interrupt the
        reap; a spawn the hub refuses must still not strand the child, transport
        and lease."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        assert proxy.add(1, 1) == 2
        path = proxy._lease._path
        real_spawn = gevent.spawn

        def refuse(fn, *args, **kwargs):
            if getattr(fn, "__name__", "") == "_teardown":
                raise RuntimeError("the hub refused a greenlet")
            return real_spawn(fn, *args, **kwargs)

        monkeypatch.setattr(gevent, "spawn", refuse)
        proxy.shutdown()
        monkeypatch.undo()

        assert not os.path.exists(path)


class TestErrorReplyResetsTheStreak:
    def test_a_valid_error_reply_is_transport_evidence(self):
        """Any reply that deserializes proves the transport works, so error replies
        reset the failure streak: spread-out honest ValueErrors must not restart a
        healthy worker."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        try:
            assert proxy.add(1, 1) == 2
            pid = proxy.execute("pid")
            proxy._error_count = proxy.auto_restart_threshold - 1
            with pytest.raises(ValueError, match="intentional"):
                proxy.fail()
            assert proxy._error_count == 0
            assert proxy.execute("pid") == pid, "a healthy worker was restarted"
        finally:
            proxy.shutdown()


class TestCleanupProcessTotality:
    def test_a_raising_terminate_still_escalates_and_forgets(self, monkeypatch):
        """terminate() can raise (racing the child's exit, a custom mp_context): the
        SIGKILL escalation, reap and bookkeeping must still run."""
        import multiprocessing.process as mp_process

        proxy = ProcessProxy.create(adder_factory, timeout=10)
        try:
            assert proxy.add(1, 1) == 2
            process = proxy._process

            def raising_terminate(_self):
                raise OSError("terminate refused")

            monkeypatch.setattr(type(process), "terminate", raising_terminate)
            proxy._cleanup_process(process)  # must not raise
            monkeypatch.undo()

            assert _proc_exited(process), "the child was never ended"
            assert process not in mp_process._children, (
                "the reaped child stayed in multiprocessing's bookkeeping"
            )
        finally:
            proxy.shutdown()

    def test_a_custom_context_raising_runtime_error_still_escalates(
        self, monkeypatch
    ):
        """A custom mp_context can make terminate() raise anything, not just OSError:
        the escalation must still run."""
        import multiprocessing.process as mp_process

        proxy = ProcessProxy.create(adder_factory, timeout=10)
        try:
            assert proxy.add(1, 1) == 2
            process = proxy._process

            def raising_terminate(_self):
                raise RuntimeError("terminate refused by a custom context")

            monkeypatch.setattr(type(process), "terminate", raising_terminate)
            proxy._cleanup_process(process)  # must not raise
            monkeypatch.undo()

            assert _proc_exited(process), "the child was never ended"
            assert process not in mp_process._children
        finally:
            proxy.shutdown()


class TestDelReleasesThroughARaisingClose:
    def test_a_raising_transport_close_still_releases_the_lease(
        self, monkeypatch
    ):
        """A BaseException out of transport.close() in __del__ (term() switches) must
        not skip the child's socket file cleanup."""
        proxy = ProcessProxy.create(adder_factory, timeout=10)
        assert proxy.add(1, 1) == 2
        path = proxy._lease._path
        assert os.path.exists(path), "child never bound"
        process = proxy._process

        real_close = _internal.ZmqTransport.close
        armed = [True]

        def raising_close(transport_self):
            if armed[0]:
                armed[0] = False
                raise gevent.Timeout(None)
            return real_close(transport_self)

        monkeypatch.setattr(_internal.ZmqTransport, "close", raising_close)
        with contextlib.suppress(BaseException):
            proxy.__del__()
        monkeypatch.undo()

        assert not os.path.exists(path), (
            "the raising close skipped the lease release below it"
        )
        process.join(timeout=5)


class TestTeardownOrdering:
    def test_a_raising_transport_close_still_reaps_the_child(self, monkeypatch):
        """transport.close() raising out of term() must not skip the child cleanup:
        the child would stay tracked but never reaped."""
        import multiprocessing.process as mp_process

        proxy = ProcessProxy.create(adder_factory, timeout=10)
        process = None
        try:
            assert proxy.add(1, 1) == 2
            process = proxy._process

            real_close = _internal.ZmqTransport.close
            armed = [True]

            def raising_close(transport_self):
                if armed[0]:
                    armed[0] = False
                    raise gevent.Timeout(None)
                return real_close(transport_self)

            monkeypatch.setattr(_internal.ZmqTransport, "close", raising_close)
            proxy.shutdown()
            monkeypatch.undo()

            assert process not in mp_process._children, (
                "the child was never reaped past the raising transport close"
            )
        finally:
            if process is not None and not _proc_exited(process):
                process.terminate()
