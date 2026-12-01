"""Tests for gisolate.subprocess module."""

import multiprocessing.process
import os
import time

import gevent
import pytest

from gisolate._internal import ProcessError
from gisolate.proxy import _proc_exited
from gisolate.subprocess import run_in_subprocess

from .helpers import (
    add,
    big_bytes,
    get_pid,
    greet,
    ignore_sigterm_and_sleep,
    noop,
    raise_gevent_timeout,
    raise_value_error,
    raises_a_hostile_traceback,
    returns_a_value_that_exits_on_arrival,
    slow_func,
    slow_returning,
    suicide,
)


class TestRunInSubprocess:
    def test_basic_return(self):
        assert run_in_subprocess(add, args=(3, 4)) == 7

    def test_runs_in_different_process(self):
        child_pid = run_in_subprocess(get_pid)
        assert child_pid != os.getpid()

    def test_propagates_exception(self):
        with pytest.raises(ValueError, match="subprocess boom"):
            run_in_subprocess(raise_value_error)

    def test_timeout(self):
        with pytest.raises(TimeoutError):
            run_in_subprocess(slow_func, timeout=0.5)

    def test_kwargs(self):
        result = run_in_subprocess(greet, args=("world",), kwargs={"greeting": "hi"})
        assert result == "hi world"

    def test_returns_none(self):
        assert run_in_subprocess(noop) is None

    def test_crashed_child_reported_when_is_alive_lies(self, monkeypatch):
        """A gevent parent's libev loop can steal the reap (ECHILD): a crashed
        target must still be seen dead, not burn the whole timeout."""
        monkeypatch.setattr(
            multiprocessing.process.BaseProcess, "is_alive", lambda self: True
        )
        with pytest.raises(RuntimeError, match="exited with code"):
            run_in_subprocess(suicide, timeout=30, poll_interval=0.05)


class TestStartFailureCleanup:
    @pytest.mark.parametrize("target", [lambda: 1, slow_func])
    def test_a_failed_start_closes_both_pipe_ends(self, spawn_ctx, monkeypatch, target):
        """A failing proc.start() (an unpicklable target under spawn), or an interrupt
        right after it, must leave neither pipe end open nor the child running."""

        def start(proc):
            multiprocessing.process.BaseProcess.start(proc)
            raise KeyboardInterrupt

        monkeypatch.setattr(spawn_ctx.Process, "start", start)
        with pytest.raises(BaseException) as excinfo:
            run_in_subprocess(target, mp_context=spawn_ctx, timeout=5)
        if target is slow_func:  # the real start completed: ours is the interrupt
            assert excinfo.type is KeyboardInterrupt
        # Walk the traceback the way a caller holding the exception would.
        frames = []
        tb = excinfo.tb
        while tb is not None:
            frames.append(tb.tb_frame)
            tb = tb.tb_next
        conns = [
            v
            for f in frames
            for v in f.f_locals.values()
            if type(v).__name__ == "Connection"
        ]
        assert conns, "the repro must actually reach the pipe frames"
        assert all(c.closed for c in conns)
        procs = [f.f_locals["proc"] for f in frames if "proc" in f.f_locals]
        assert procs and all(_proc_exited(p) for p in procs)


class TestInterruptedCleanup:
    def test_a_second_timeout_does_not_strand_the_child(self):
        """cleanup() joins (a switch point): an enclosing timeout between terminate()
        and kill() must not leave a SIGTERM-ignoring child running."""

        class Recording:
            def __init__(self, ctx):
                self._ctx = ctx
                self.procs = []

            def Pipe(self, *args, **kwargs):
                return self._ctx.Pipe(*args, **kwargs)

            def Process(self, *args, **kwargs):
                proc = self._ctx.Process(*args, **kwargs)
                self.procs.append(proc)
                return proc

        ctx = Recording(multiprocessing.get_context("spawn"))
        timer = gevent.Timeout.start_new(3.0)  # fires inside cleanup's join
        try:
            with pytest.raises(gevent.Timeout) as excinfo:
                run_in_subprocess(
                    ignore_sigterm_and_sleep, timeout=2.0, mp_context=ctx
                )
            assert excinfo.value is timer
        finally:
            timer.close()

        proc = ctx.procs[0]
        for _ in range(100):
            if _proc_exited(proc):
                break
            gevent.sleep(0.1)
        try:
            assert _proc_exited(proc), "child left running"
        finally:
            if not _proc_exited(proc):
                proc.kill()
                proc.join(timeout=2)


class TestLargeResult:
    def test_receiving_one_does_not_stop_the_hub(self):
        """poll(0) promises a byte, not a frame: a large result must not stop every
        greenlet while recv_bytes blocks (nor the timeout with it)."""
        size = 128 << 20
        ticks = []

        def ticker():
            while True:
                ticks.append(time.monotonic())
                gevent.sleep(0.005)

        watcher = gevent.spawn(ticker)
        try:
            gevent.sleep(0.05)  # let it settle into its cadence
            result = run_in_subprocess(big_bytes, args=(size,), timeout=60)
        finally:
            watcher.kill()

        assert len(result) == size
        worst = max(b - a for a, b in zip(ticks, ticks[1:]))
        # The bound needs a quiet machine; the transfer above still runs elsewhere.
        if os.environ.get("CI") != "true":
            assert worst < 0.09, f"hub stalled {worst * 1000:.0f}ms during the receive"


class TestSaturatedThreadpool:
    def test_it_does_not_defeat_the_timeout(self):
        """The receive runs on the hub's threadpool, whose spawn can wait on a slot:
        a pool busy with others' blocking work must not hold this call's promise
        open."""
        import gevent.monkey

        sleep = gevent.monkey.get_original("time", "sleep")
        pool = gevent.get_hub().threadpool
        released = False

        def hold():
            # Polled, not an Event: a set() from this greenlet lost its
            # cross-thread wake and stalled the pool.
            while not released:
                sleep(0.05)

        def load():
            # From its own greenlet: spawn itself blocks once the pool is full,
            # and a backlog is what makes the next apply wait.
            for _ in range(pool.maxsize * 3):
                pool.spawn(hold)

        loader = gevent.spawn(load)
        try:
            gevent.sleep(0.5)  # let the pool fill and the queue build
            start = time.monotonic()
            with pytest.raises(TimeoutError):
                run_in_subprocess(add, args=(1, 2), timeout=1.0)
            assert time.monotonic() - start < 3.0
        finally:
            released = True
            loader.kill()


class TestBaseExceptionFromTarget:
    def test_it_is_forwarded_rather_than_killing_the_child(self):
        """A target's own expiring gevent.Timeout (a BaseException) is reported to
        the caller, not a bare process exit."""
        with pytest.raises(Exception) as excinfo:
            run_in_subprocess(raise_gevent_timeout, timeout=30)
        assert "exited with code" not in str(excinfo.value)
        assert "Timeout" in str(excinfo.value)

    def test_a_result_that_exits_while_arriving_is_the_call_s_failure(self):
        """The PARENT reconstructs the result, running the target's code: a
        __reduce__ callable raising SystemExit must not escape raw."""
        with pytest.raises(ProcessError, match="Bad result"):
            run_in_subprocess(returns_a_value_that_exits_on_arrival, timeout=30)

    def test_a_failure_whose_traceback_exits_is_still_the_call_s_failure(self):
        """Reading __remote_traceback__ to log it is also the target's code: a
        hostile __getattribute__ must not become the caller's own exit."""
        with pytest.raises(Exception):
            run_in_subprocess(raises_a_hostile_traceback, timeout=30)


class TestPollIntervalRespectsDeadline:
    def test_a_long_interval_does_not_outlast_the_timeout(self):
        """The sleep between polls is capped by the deadline: an interval larger
        than the timeout must not sleep past it."""
        start = time.monotonic()
        with pytest.raises(TimeoutError):
            run_in_subprocess(slow_func, args=(5,), timeout=1.0, poll_interval=30.0)
        assert time.monotonic() - start < 5.0


class TestFinalReceiveCheck:
    def test_a_result_arriving_in_the_last_sleep_is_not_a_timeout(self):
        """A result delivered during the final capped sleep is still returned, not
        reported as a timeout."""
        assert (
            run_in_subprocess(
                slow_returning, args=(0.2,), timeout=2.0, poll_interval=30.0
            )
            == "done"
        )


class TestCleanupTotality:
    def test_a_raising_pipe_close_still_ends_the_child(self, monkeypatch):
        """The parent pipe close raising must not skip the terminate and kill after
        it."""
        from gisolate import subprocess as gsub

        real_ctx = gsub.proxy.get_default_mp_context()
        made = []
        procs = []

        class Recording:
            def Pipe(self, duplex=True):
                pair = real_ctx.Pipe(duplex)
                made.extend(pair)
                return pair

            def Process(self, *a, **k):
                proc = real_ctx.Process(*a, **k)
                procs.append(proc)
                return proc

            def __getattr__(self, name):
                return getattr(real_ctx, name)

        armed = [True]

        def failing_close(conn_self):
            if armed[0] and made and conn_self is made[0]:
                armed[0] = False
                raise OSError("close refused")
            return real_close(conn_self)

        import multiprocessing.connection as mpc

        real_close = mpc.Connection.close
        monkeypatch.setattr(mpc.Connection, "close", failing_close)
        with pytest.raises(TimeoutError):
            run_in_subprocess(slow_func, (30,), timeout=1, mp_context=Recording())
        monkeypatch.undo()

        assert procs, "no child was ever started"
        deadline = time.monotonic() + 5
        while not _proc_exited(procs[0]) and time.monotonic() < deadline:
            gevent.sleep(0.1)
        assert _proc_exited(procs[0]), (
            "the raising pipe close skipped the terminate after it"
        )

    def test_a_custom_context_raising_terminate_still_ends_the_child(
        self, monkeypatch
    ):
        """A custom mp_context can make terminate() raise anything, not just OSError:
        the kill escalation must still run."""
        from multiprocessing.context import SpawnProcess

        from gisolate import subprocess as gsub

        real_ctx = gsub.proxy.get_default_mp_context()
        procs = []

        class Recording:
            def Process(self, *a, **k):
                proc = real_ctx.Process(*a, **k)
                procs.append(proc)
                return proc

            def __getattr__(self, name):
                return getattr(real_ctx, name)

        armed = [True]
        real_terminate = SpawnProcess.terminate

        def raising_terminate(proc_self):
            if armed[0] and procs and proc_self is procs[0]:
                armed[0] = False
                raise RuntimeError("terminate refused by a custom context")
            return real_terminate(proc_self)

        monkeypatch.setattr(SpawnProcess, "terminate", raising_terminate)
        with pytest.raises(TimeoutError):
            run_in_subprocess(slow_func, (30,), timeout=1, mp_context=Recording())
        monkeypatch.undo()

        assert procs, "no child was ever started"
        deadline = time.monotonic() + 6
        while not _proc_exited(procs[0]) and time.monotonic() < deadline:
            gevent.sleep(0.1)
        assert _proc_exited(procs[0]), (
            "the raising terminate skipped the kill after it"
        )
