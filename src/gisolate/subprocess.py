"""Run a function in an isolated subprocess with gevent-safe polling."""

import logging
import time
from typing import Any, Callable

import gevent

from . import _internal, proxy

log = logging.getLogger(__name__)

_EMPTY = object()


def _worker(conn: Any, fn: Callable, fn_args: tuple, fn_kwargs: dict) -> None:
    """Worker entry point for run_in_subprocess."""
    try:
        conn.send_bytes(_internal.SmartPickle.dumps(("ok", fn(*fn_args, **fn_kwargs))))
    # BaseException: a target's own expiring gevent.Timeout is one, and the
    # caller is owed it. The process is one-shot: no cancellation to swallow.
    except BaseException as e:
        import traceback

        err = _internal.wrap_exception(e, traceback.format_exc())
        conn.send_bytes(_internal.SmartPickle.dumps(("error", err)))
    finally:
        conn.close()


def run_in_subprocess(
    target: Callable,
    args: tuple = (),
    kwargs: dict | None = None,
    *,
    timeout: float = 3600,
    mp_context: Any = None,
    poll_interval: float = 0.1,
    daemon: bool = True,
) -> Any:
    """Run target function in subprocess with non-blocking polling (gevent-safe).

    Args:
        target: Function to run in subprocess (must be picklable).
        args: Positional arguments for target.
        kwargs: Keyword arguments for target.
        timeout: Maximum time to wait for result in seconds.
        mp_context: Multiprocessing context (default: configured or spawn).
        poll_interval: Seconds between status polls.

    Returns:
        Result from target function.

    Raises:
        TimeoutError: If process doesn't complete within timeout.
        RuntimeError: If process exits without producing a result.
        Exception: Any exception raised by target function.
    """
    mp = mp_context or proxy.get_default_mp_context()
    # Before the spawn: start() pickles the arguments inline, and that time is
    # charged to the budget (not bounded by it — start() is synchronous).
    deadline = time.monotonic() + timeout

    # Defined before the acquisitions (a def allocates), so a refusal can't
    # strand them; the closures read the names when they run.
    def cleanup():
        # Each step guarded separately, as in proxy's _cleanup_process.
        try:
            try:
                parent_conn.close()
            except Exception:
                pass
            try:
                child_conn.close()
            except Exception:
                pass
            if not proxy._proc_exited(proc):
                try:
                    proc.terminate()
                except Exception:
                    pass
            try:
                proc.join(timeout=2)
            except Exception:
                pass
            if not proxy._proc_exited(proc):
                try:
                    proc.kill()
                except Exception:
                    pass
                try:
                    proc.join(timeout=1)
                except Exception:
                    pass
        finally:
            proxy._forget_reaped(proc)

    def try_recv() -> Any:
        if not parent_conn.poll(0):
            return _EMPTY
        try:
            # On the threadpool: poll(0) promises a byte, not a frame, and
            # recv_bytes on the blocking fds would stall every greenlet until
            # the rest arrives (~1.5ms/MB). Under our deadline, since apply()
            # waits untimed for a pool slot. ``deadline`` is read at call time:
            # the final grace read rebinds it.
            with gevent.Timeout(
                max(deadline - time.monotonic(), 0.0),
                TimeoutError(f"Subprocess timed out after {timeout}s"),
            ):
                raw = gevent.get_hub().threadpool.apply(parent_conn.recv_bytes)
        except EOFError:
            return _EMPTY
        try:
            msg = _internal.SmartPickle.loads(raw)
        except KeyboardInterrupt:
            raise
        except BaseException as e:
            # Unpickling runs the target's code here; a SystemExit from it must
            # not escape raw. `from None`: rendering e would run its __str__.
            log.warning("Failed to deserialize subprocess result", exc_info=True)
            raise _internal.ProcessError(
                f"Bad result: {type(e).__name__}"
            ) from None
        match msg:
            case ("ok", result):
                return result
            case ("error", exc):
                if tb := _internal.remote_traceback(exc):
                    log.error(f"Subprocess traceback:\n{tb}")
                raise exc
            case _:
                raise RuntimeError(f"Malformed subprocess message: {msg!r}")

    # One-way: os.pipe() fds stay blocking under patch_all, where a duplex
    # Pipe's socketpair() comes back non-blocking and send_bytes() can raise.
    parent_conn, child_conn = mp.Pipe(duplex=False)
    try:
        proc = mp.Process(
            target=_worker,
            args=(child_conn, target, args, kwargs or {}),
            daemon=daemon,
        )
        with _internal.suppress_main_reimport():
            proc.start()
    except BaseException:
        # start() can fail (an unpicklable target under spawn), and the cleanup
        # below never runs: close both ends here.
        try:
            parent_conn.close()
        finally:
            child_conn.close()
        raise
    try:
        # Inside the try, so a failing close still reaches the cleanup.
        child_conn.close()
        while time.monotonic() < deadline:
            if (result := try_recv()) is not _EMPTY:
                return result
            # Sentinel, not is_alive(): a stolen reap would hide a crash until
            # the timeout.
            if proxy._proc_exited(proc):
                if (result := try_recv()) is not _EMPTY:
                    return result
                raise RuntimeError(f"Subprocess exited with code {proc.exitcode}")
            # Capped, so we never sleep past the deadline.
            gevent.sleep(min(poll_interval, max(deadline - time.monotonic(), 0.0)))
        # One last look: the result may have landed during the final sleep. A
        # second of grace bounds the read itself.
        deadline = time.monotonic() + 1.0
        if (result := try_recv()) is not _EMPTY:
            return result
        raise TimeoutError(f"Subprocess timed out after {timeout}s")
    finally:
        proxy._detached(cleanup)
