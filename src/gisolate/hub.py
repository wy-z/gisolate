"""Main hub: marshal tasks to the gevent default event loop."""

import atexit
import logging
import time
from typing import Any, Callable

import gevent
import gevent.exceptions

from . import _internal

log = logging.getLogger(__name__)


class WaitTimeout(TimeoutError):
    """get() timed out waiting for a result.

    Distinct from a stored exception that happens to be a TimeoutError.
    """


class AsyncResult:
    """Thread-safe result container compatible with gevent.event.AsyncResult.

    The FIELDS are the truth; the event is only the fast path. The original
    Event class still builds a patched Condition and Lock, so its cross-thread
    wake is reliable only from a main-hub greenlet; any other setter (a loop
    callback, a threadpool) may land its store yet lose the wake. The sliced
    wait in :meth:`get` reads such a completion.
    """

    __slots__ = ("_event", "_ok", "_value")

    def __init__(self):
        self._event = _internal.Event()
        self._ok = self._value = None

    def set(self, value):
        # Value before flag (tuple stores go left to right): waiters break on it.
        self._value, self._ok = value, True
        self._event.set()

    def set_exception(self, exc):
        self._value, self._ok = exc, False
        self._event.set()

    def get(self, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout
        while not self._event.wait(0.05):
            if self._ok is not None:
                break  # completed by a setter whose wake was lost
            if deadline is not None and time.monotonic() >= deadline:
                raise WaitTimeout(f"Timed out after {timeout}s")
        if self._ok:
            return self._value
        raise self._value  # type: ignore[misc]


_lock = _internal.RLock()
_closed = False  # shutdown() ran: nothing is marshaled after it, started or not
_main_hub: Any = None


def _schedule(func: Callable, fail: Callable[[BaseException], None]) -> None:
    """Spawn ``func`` as a greenlet on the main hub from any thread.

    The loop callback only spawns: ``func`` may block or switch, which a raw
    callback cannot. A refused spawn (allocation, hub teardown) goes to *fail*,
    or a waiter on an unbounded ``get()`` would wedge for good. *fail* runs in
    the callback, which may not block on the event lock a foreign waiter holds;
    its store lands first and :meth:`AsyncResult.get` reads it, so only the
    wake's failure is suppressed.
    """

    def wake_lost(e: BaseException) -> None:
        try:
            fail(e)
        except gevent.exceptions.BlockingSwitchOutError:
            pass  # the store landed; the waiter's sliced wait sees it

    def scheduled():
        try:
            gevent.spawn(func)
        except KeyboardInterrupt as e:
            wake_lost(e)
            raise
        except BaseException as e:  # noqa: BLE001
            wake_lost(e)

    _main_hub.loop.run_callback_threadsafe(scheduled)


def ensure_hub_started() -> None:
    """Capture the main hub for cross-thread marshaling. Thread-safe.

    The first call must come from the main thread, so the captured hub is the
    default (main) event loop.
    """
    global _main_hub
    if _main_hub is not None or _closed:
        return
    with _lock:
        if _main_hub is not None or _closed:
            return
        if not gevent.get_hub().loop.default:
            raise RuntimeError(
                "Hub must be started from the main thread. "
                "Create your first ProcessProxy on the main thread."
            )
        _main_hub = gevent.get_hub()


def shutdown() -> None:
    """Stop accepting marshaled tasks. Safe to call multiple times."""
    global _closed
    with _lock:
        _closed = True


def _cleanup_resource_tracker() -> None:
    """Keep the resource tracker from hanging interpreter exit.

    Under gevent, the tracker's finalizer closes its pipe through gevent's
    deferred ``os.close``, which never runs at finalization, so the tracker
    never sees EOF — and that finalizer's ``waitpid`` is unbounded before
    3.13.14 / 3.14.5. Dropping the fd skips it; the OS closes the fd at exit
    and the tracker ends on EOF. Remove once the floor is >= 3.13.14 and
    >= 3.14.5.
    """
    import multiprocessing.resource_tracker as rt

    rt._resource_tracker._fd = None  # type: ignore[attr-defined]


# atexit runs in LIFO order: shutdown hub first, then clean resource tracker
atexit.register(_cleanup_resource_tracker)
atexit.register(shutdown)


def run_on_main_hub(func: Callable, timeout: float | None = None) -> Any:
    """Run function on main hub and wait for result. Thread-safe.

    ``timeout`` bounds the wait so a wedged main hub (unable to run the
    scheduled callback) raises TimeoutError instead of blocking forever.
    """
    ensure_hub_started()
    with _lock:
        if _closed:
            raise RuntimeError("Hub is shutting down")
        ar = AsyncResult()

    def runner():
        try:
            ar.set(func())
        except KeyboardInterrupt as e:
            # Relayed AND raised: in the waiter's native thread it would end
            # only that thread; raised here, gevent forwards it to main.
            ar.set_exception(e)
            raise
        except BaseException as e:
            # BaseException too (GreenletExit, SystemExit), or the caller on
            # an unbounded wait blocks forever.
            ar.set_exception(e)

    _schedule(runner, ar.set_exception)
    return ar.get(timeout)


def spawn_on_main_hub(func: Callable, *args, **kwargs) -> None:
    """Schedule function on main hub without waiting. Thread-safe, fire-and-forget."""
    ensure_hub_started()
    with _lock:
        if _closed:
            return

    def runner():
        try:
            func(*args, **kwargs)
        except gevent.GreenletExit:
            raise
        except KeyboardInterrupt:
            raise
        except BaseException:
            # Nowhere to record it, and gevent would forward a SystemExit to
            # the main greenlet, ending the process.
            log.exception("spawn_on_main_hub task failed")

    # No waiter to tell: a refused spawn is logged here, not left to stderr.
    _schedule(runner, lambda e: log.error(f"task was never spawned: {e!r}"))
