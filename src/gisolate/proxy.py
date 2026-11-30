"""ProcessProxy: transparent method proxy to an isolated child process."""

import abc
import functools
import itertools
import logging
import multiprocessing
import multiprocessing.connection
import multiprocessing.process
import os
import signal
import tempfile
import time
import uuid
from typing import Any, Callable, TypeVar

import dill
import gevent
import gevent.event
import zmq

from . import _internal, _workers, hub

log = logging.getLogger(__name__)
T = TypeVar("T")


def _get_ipc_dir() -> str:
    """Get a private directory for IPC sockets (mode 0o700)."""
    d = os.path.join(tempfile.gettempdir(), f"gi-{os.getuid()}")
    os.makedirs(d, mode=0o700, exist_ok=True)
    return d


_ZMQ_TMPDIR = _get_ipc_dir()
_default_mp_context: Any = None


def set_default_mp_context(ctx: Any) -> None:
    """Set the default multiprocessing context for all proxies."""
    global _default_mp_context
    _default_mp_context = ctx


def get_default_mp_context() -> Any:
    """Get the default multiprocessing context (spawn if not configured)."""
    return _default_mp_context or multiprocessing.get_context("spawn")


def _proc_exited(process: Any) -> bool:
    """True iff the child has exited — even if something else reaped it.

    ``Process.is_alive()`` trusts ``waitpid``: under a gevent parent, libev's
    SIGCHLD handler reaps children first, ``waitpid`` fails with ECHILD and
    ``poll()`` answers "still running" forever. The sentinel fd turns readable
    exactly when the child exits, no reaping involved.
    """
    try:
        return bool(multiprocessing.connection.wait([process.sentinel], timeout=0))
    except (OSError, ValueError):
        return True  # sentinel closed/invalid: no live child behind it


def _detached(fn: Callable[[], Any]) -> None:
    """Run *fn* on its own greenlet, so a caller's enclosing ``gevent.Timeout``
    cannot interrupt it; inline if the spawn fails.

    Teardown reaches switch points (``join()``, ``term()``), and a timeout
    landing in one strands whatever the caller already detached from ``self``.
    An interruptible cleanup still beats none.
    """
    try:
        runner = gevent.spawn(fn)
    except KeyboardInterrupt:
        fn()
        raise
    except BaseException:  # noqa: BLE001
        fn()
        return
    runner.join()


def _forget_reaped(process: Any) -> None:
    """Release a child multiprocessing can no longer reap.

    After a stolen reap (see :func:`_proc_exited`) ``join()`` never drops the
    Process from ``multiprocessing.process._children``: each one leaks two
    descriptors, and multiprocessing's atexit hook later terminates a pid that
    may be someone else's by then. There is no public API for "somebody else
    reaped it", hence the private attributes. Every step is suppressed: this
    runs in teardown, whose real diagnostic is elsewhere.

    Gated on the sentinel, since ``returncode is None`` also means "still
    running", and a live child must keep its descriptors and tracking.
    """
    if not _proc_exited(process):
        # Outlived the kill (uninterruptible I/O, descheduled). Grace before
        # deciding: one exiting just after this check would never be released.
        try:
            multiprocessing.connection.wait([process.sentinel], timeout=1.0)
        except Exception:
            pass
        if not _proc_exited(process):
            return
    # Exited is not reaped: join() reaps a zombie nobody else did (and untracks
    # it), so whatever stays tracked below really was someone else's reap.
    try:
        process.join(timeout=0)
    except Exception:
        pass
    try:
        popen = process._popen
        if popen is not None and popen.returncode is None:
            # Closes the sentinel pipe; util.Finalize makes it idempotent.
            finalizer = getattr(popen, "finalizer", None)
            if finalizer is not None:
                finalizer()
    except Exception:
        pass
    try:
        multiprocessing.process._children.discard(process)  # type: ignore[attr-defined]
    except Exception:
        pass


def _attached_client_factory() -> Any:
    raise RuntimeError("an attached proxy does not build a client; the host does")


class ProcessProxy(abc.ABC):
    """Proxy executing operations in an isolated child process via ZMQ IPC.

    The child process is spawned without gevent monkey-patching (unless
    patch_kwargs is set), providing a clean environment for libraries
    that are incompatible with gevent.

    Subclass must implement: client_factory()
    Optional class attrs: mp_context, timeout, patch_kwargs

    Thread safety:
        - execute(): thread-safe (greenlets and native threads)
        - restart_process(): thread-safe (marshals to main hub if needed)
        - shutdown(): thread-safe (marshals to main hub if needed)
    """

    mp_context: Any = None
    patch_kwargs: dict | None = None
    timeout: float = 24
    max_concurrency: int | None = None
    daemon: bool = True
    auto_restart_threshold: int = 6
    restart_cooldown: float = 6.0
    alive_check_idle_cycles: int = 10
    # Set by attach(): a worker this proxy connects to but does not own.
    _attach_address: str | None = None

    @staticmethod
    @abc.abstractmethod
    def client_factory() -> Any: ...

    def __init__(self):
        if getattr(multiprocessing.current_process(), "_inheriting", False):
            raise RuntimeError(
                "Cannot create ProcessProxy during subprocess bootstrapping. "
                "Wrap your code with: if __name__ == '__main__':"
            )

        self._pending: dict[int, Any] = {}
        self._cache: dict[str, Any] = {}
        self._lock = _internal.RLock()
        self._counter = itertools.count()
        self._last_restart = 0.0
        self._error_count = 0
        self._shutdown = False
        self._starting = False
        self._process: Any = None
        self._reader: gevent.Greenlet | None = None
        self._transport: _internal.ZmqTransport | None = None
        # Apart from the transport, which connects: the child binds this
        # address, so its file may go only once the child is dead.
        self._lease = _internal.IpcLease.none()
        # Fixed at construction: `_process is None` also holds for an owner
        # mid-restart, and the two differ in what teardown may touch.
        self._owns_worker = type(self)._attach_address is None
        hub.ensure_hub_started()
        # The thread whose hub the socket lives on, fixed for the proxy's life.
        self._owner = _internal.current_thread()
        self._start_on_owner()

    # --- Lifecycle ---

    def _start_on_owner(self):
        """Start the child process if not running. Runs only on the owning thread."""
        import zmq.green as zmq_green

        with self._lock:
            # The transport, not the process, says we are up (an attached proxy
            # has none). `_starting` guards the unpublished window: _lock is a
            # native RLock, so another greenlet on this thread re-enters it and
            # would spawn a second child mid-start().
            if self._shutdown or self._transport is not None or self._starting:
                return

            cls = type(self)
            transport = process = None
            lease = _internal.IpcLease.none()

            # Shared by both failure paths below; the closure reads the names as
            # they stand when it runs.
            def _undo():
                # Nested: transport.close() can raise out of term()'s switch point.
                try:
                    try:
                        if transport is not None:
                            transport.close()
                    finally:
                        # A Process that never launched has no handle; join()
                        # asserts on it.
                        if getattr(process, "_popen", None) is not None:
                            self._cleanup_process(process)
                finally:
                    # Unconditional: a child may have bound the address before
                    # dying, and nobody else can name it to remove it.
                    lease.release()

            try:
                # Inside the try, so the finally always clears it.
                self._starting = True
                addr = (
                    f"ipc://{_ZMQ_TMPDIR}/gi-{uuid.uuid4().hex[:16]}.sock"
                    if cls._attach_address is None
                    else cls._attach_address
                )
                transport = _internal.ZmqTransport.open(
                    zmq_green.Context, zmq.DEALER, addr, bind=False
                )
                if self._owns_worker:
                    lease = _internal.IpcLease.private(addr)
                    config = _workers.WorkerConfig(
                        ipc_addr=addr,
                        factory_bytes=dill.dumps(cls.client_factory),
                        max_concurrency=cls.max_concurrency,
                    )
                    worker, args = (
                        (_workers.gevent_worker, (config, cls.patch_kwargs))
                        if cls.patch_kwargs is not None
                        else (_workers.asyncio_worker, (config,))
                    )
                    mp_ctx = cls.mp_context or get_default_mp_context()
                    process = mp_ctx.Process(
                        target=worker, daemon=cls.daemon, args=args
                    )
                    with _internal.suppress_main_reimport():
                        process.start()
                    log.info(f"ProcessProxy started: pid={process.pid}, ctx={mp_ctx}")
                else:
                    log.info(f"ProcessProxy attached: {addr}")
                if self._shutdown:
                    # shutdown() re-entered _lock during process.start() and
                    # found nothing published; don't hand it a live child now.
                    raise _internal.ProcessError("Proxy was shut down while starting")
            except BaseException:
                # Nothing is published and a raising __init__ returns no proxy,
                # so this is the only path that can release what was acquired.
                _detached(_undo)
                raise
            finally:
                self._starting = False
            # One boundary: a proxy is either fully up or untouched.
            self._transport, self._lease = transport, lease
            self._process = process
            try:
                self._reader = gevent.spawn(self._read_loop)
            except BaseException:
                # The spawn can refuse (allocation, hub teardown) after
                # publishing: unpublish, then release. The empty lease is built
                # before the stores so nothing raises between them and _undo.
                cleared = _internal.IpcLease.none()
                self._transport = self._process = self._reader = None
                self._lease = cleared
                _detached(_undo)
                raise
            self._error_count = 0

    def _stop(
        self,
        error: Exception | None = None,
        timeout: float = 2.0,
        graceful: bool = False,
    ):
        """Stop child process. Idempotent.

        ``graceful=True`` first gives the worker up to ``timeout`` to drain
        in-flight calls and exit on SHUTDOWN, before terminate/kill.
        """
        # Built before the swaps below, like every allocation here: a refusal
        # after them would leave child, socket and lease reachable from nothing.
        # The closure reads the names when it runs, after the swaps bind them.
        def _teardown():
            # Nested finallys: each stage runs even if an earlier one raises.
            try:
                try:
                    if transport is not None:
                        transport.close()
                finally:
                    if process is not None:
                        self._cleanup_process(process)
            finally:
                # After the child is dead; an attached proxy's lease is none().
                try:
                    lease.release()
                finally:
                    while pending:
                        pending.pop().set_exception(stop_error)

        with self._lock:
            if self._process is None and self._transport is None:
                return
            pending = list(self._pending.values())
            cleared = _internal.IpcLease.none()
            stop_error = error or _internal.ProcessError("Process stopped")
            self._pending.clear()
            reader, self._reader = self._reader, None
            process, self._process = self._process, None
            transport, self._transport = self._transport, None
            lease, self._lease = self._lease, cleared

        try:
            if reader and reader is not gevent.getcurrent():
                # kill() never raises its own timeout, so a gevent.Timeout here
                # is the caller's deadline and must propagate.
                reader.kill(block=True, timeout=timeout)

            # Owner only: an attached proxy shares the worker with other clients.
            if transport is not None and self._owns_worker:
                # Best-effort, before close(linger=0) drops unsent frames.
                # NOBLOCK: a backpressured DEALER would hang the hub, and a full
                # queue means the child is stuck anyway; terminate/kill follows.
                try:
                    transport.sock.send_multipart(
                        [b"0", _workers.SHUTDOWN], zmq.NOBLOCK
                    )
                except zmq.ZMQError:
                    pass
            if graceful and process is not None:
                deadline = time.monotonic() + timeout
                while time.monotonic() < deadline and not _proc_exited(process):
                    gevent.sleep(0.05)
        finally:
            # State is already detached: teardown must finish even under a
            # caller's Timeout, or nothing can reach it (or the waiters) again.
            _detached(_teardown)

    def _cleanup_process(self, process) -> None:
        # Each step guarded separately, against Exception (a custom mp_context
        # can raise anything): whichever fails, the escalation after it still
        # runs, and so does _forget_reaped.
        try:
            try:
                process.join(timeout=0.3)
            except Exception:
                pass
            # Sentinel, not is_alive(): after a stolen reap the pid may be
            # recycled, and a signal would hit an innocent process.
            if not _proc_exited(process):
                try:
                    process.terminate()
                except Exception:
                    pass
                try:
                    process.join(timeout=0.5)
                except Exception:
                    pass
                if not _proc_exited(process) and process.pid:
                    log.warning("Process did not terminate, sending SIGKILL")
                    try:
                        os.kill(process.pid, signal.SIGKILL)
                    except OSError:
                        pass
                    try:
                        process.join(timeout=0.5)
                    except Exception:
                        pass
        finally:
            _forget_reaped(process)

    def _is_alive(self) -> bool:
        if not self._owns_worker:
            # Local liveness only: can our transport still complete a call? The
            # host's own liveness is not ours to read; it surfaces as timeouts.
            reader = self._reader
            return (
                self._transport is not None
                and reader is not None
                and not reader.dead
            )
        # Single read: a concurrent _stop may null _process between checks.
        p = self._process
        return p is not None and not _proc_exited(p)

    def restart_process(self) -> None:
        """Kill and restart the child process. Thread-safe (marshals to main hub).

        An attached proxy owns no process: this rebuilds its socket and reader
        and leaves the host serving.
        """
        # Under patch_all() only the unpatched current_thread() tells a foreign
        # thread from the owner: get_hub() hands it the main hub (loop.default
        # True), and the original get_ident is the same on every thread. But
        # current_thread() is per GREENLET: a greenlet spawned on the owner
        # thread looks foreign (conservative, safe), and so would the marshalled
        # greenlet, marshalling itself forever. Hence the marshal target is the
        # body, which never re-tests.
        #
        # Bounded: a wedged hub can't be fixed by waiting on it, and
        # _ensure_running reaches this from inside a call with a deadline.
        if _internal.current_thread() is not self._owner:
            return hub.run_on_main_hub(self._restart_on_owner, timeout=self.timeout)
        self._restart_on_owner()

    def _restart_on_owner(self) -> None:
        """``restart_process``'s body — see there for why it is separate."""
        with self._lock:
            now = time.monotonic()
            # Even for a dead child, or one crashing at startup respawns on
            # every execute. Owners only: an attached restart just rebuilds a
            # socket, and throttling it would only strand the client.
            if self._owns_worker and now - self._last_restart < self.restart_cooldown:
                log.warning("Restart skipped (cooldown)")
                return
            self._last_restart = now
        self._stop(timeout=0.5)
        self._start_on_owner()

    def shutdown(self, timeout: float = 10.0):
        """Gracefully shutdown child process. Thread-safe."""
        # Bounded like restart_process: report an unreachable hub, don't hang.
        if _internal.current_thread() is not self._owner:
            return hub.run_on_main_hub(
                functools.partial(self._shutdown_on_owner, timeout), timeout=timeout
            )
        self._shutdown_on_owner(timeout)

    def _shutdown_on_owner(self, timeout: float) -> None:
        """``shutdown``'s body — see ``restart_process`` for why it is separate."""
        self._shutdown = True
        self._stop(timeout=timeout, graceful=True)

    def __del__(self):
        # Minimal: shutdown() marshals to the hub, which may be gone at GC.
        # Separately suppressed: _proc_exited is a switch point, and a Timeout
        # landing there must not skip the socket teardown.
        try:
            process = getattr(self, "_process", None)
            # Sentinel-gated, as in _cleanup_process.
            if process is not None and not _proc_exited(process):
                process.terminate()
        except BaseException:  # noqa: BLE001 — GC context; nothing propagates from __del__
            pass
        # Nested: close() can raise out of term(), and the lease must still go.
        try:
            if (transport := getattr(self, "_transport", None)) is not None:
                transport.close()
        finally:
            # A proxy that is merely dropped gets no other cleanup.
            if (lease := getattr(self, "_lease", None)) is not None:
                lease.release()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.shutdown()

    # --- Response Handling ---

    def _read_loop(self):
        # Bound to this generation (see ZmqTransport): _stop's kill is bounded,
        # so a reader unwinding through slow client code can outlive it.
        transport = self._transport
        if transport is None:
            return
        sock = transport.sock
        try:
            idle_cycles = 0
            while not self._shutdown and transport is self._transport:
                if sock.poll(50) and self._drain(transport):
                    idle_cycles = 0
                else:
                    idle_cycles += 1
                if idle_cycles >= self.alive_check_idle_cycles and not self._is_alive():
                    break
            if not self._shutdown and transport is self._transport:
                log.warning("Worker unreachable, stopping reader")
        except (gevent.GreenletExit, zmq.ZMQError):
            pass
        except Exception as e:
            log.warning(f"Reader greenlet error: {e}", exc_info=True)
        finally:
            if transport is self._transport:
                self._stop(_internal.ProcessError("Child process disconnected"))

    def _drain(self, transport) -> bool:
        """Receive and dispatch all available responses; return True if any received."""
        sock = transport.sock
        received = False
        while True:
            try:
                parts = sock.recv_multipart(zmq.NOBLOCK)
            except zmq.Again:
                return received
            received = True
            if len(parts) < 3:
                continue
            req_id_bytes, ok_flag, payload = parts[:3]
            req_id = int.from_bytes(req_id_bytes)
            decoded = False
            try:
                result = _internal.SmartPickle.loads(payload)
                ok = ok_flag == _workers.OK
                decoded = True
            except KeyboardInterrupt:
                raise
            except gevent.GreenletExit:
                # _stop's kill, landing in unpickling's import switch point:
                # swallowing it leaves a reader that never exits.
                raise
            # BaseException otherwise: unpickling runs client code, and a
            # SystemExit from it would kill the reader every call shares.
            except BaseException as e:
                # Never interpolate e: its __str__ is client code. logging
                # swallows its own formatting failures; an f-string would not.
                log.warning("Failed to deserialize response", exc_info=True)
                result = _internal.ProcessError(
                    f"Bad response: {type(e).__name__}"
                )
                ok = False
            if not ok and (tb := _internal.remote_traceback(result)):
                log.error(f"Remote traceback:\n{tb}")
            with self._lock:
                # Any reply that decodes, error or not, proves the transport and
                # resets the streak; an undecodable one does not. Generation-
                # guarded so a stale reader can't reset its successor's streak.
                if decoded and self._transport is transport:
                    self._error_count = 0
                ar = self._pending.pop(req_id, None)
            if ar:
                (ar.set if ok else ar.set_exception)(result)

    # --- Execute ---

    def execute(self, method: str, *args, **kwargs) -> Any:
        """Send method call to child process and wait for response. Thread-safe."""
        return self._execute(method, args, kwargs, self.timeout)

    def _execute(
        self, method: str, args: tuple, kwargs: dict, rpc_timeout: float
    ) -> Any:
        # One deadline for everything this call does: revival, marshal, worker
        # and wait.
        deadline = time.monotonic() + rpc_timeout
        self._ensure_running(deadline)

        req_id = next(self._counter)
        is_owner = _internal.current_thread() is self._owner
        ar = gevent.event.AsyncResult() if is_owner else hub.AsyncResult()
        with self._lock:
            self._pending[req_id] = ar
            # Failures count against, and restarts aim at, this generation only.
            generation = self._transport

        try:
            if err := self._send(
                req_id, method, args, kwargs, deadline, is_owner
            ):
                if isinstance(err, _internal.ProcessError):
                    raise err
                self._revive(generation, deadline)
                raise _internal.ProcessError("Failed to send request to child") from err

            # Remaining budget, plus grace for the worker's reply to arrive.
            wait_timeout = max(deadline - time.monotonic(), 0.0) + max(
                2.0, rpc_timeout * 0.1
            )
            if is_owner:
                # Exception form: a caller's own gevent.Timeout propagates as
                # itself, and a child-sent TimeoutError keeps its message.
                with gevent.Timeout(
                    wait_timeout,
                    TimeoutError(f"{method} timed out after {rpc_timeout}s"),
                ):
                    result = ar.get()
            else:
                try:
                    # Only our wait raises WaitTimeout; a child-sent
                    # TimeoutError passes through as itself.
                    result = ar.get(timeout=wait_timeout)
                except hub.WaitTimeout:
                    raise TimeoutError(
                        f"{method} timed out after {rpc_timeout}s"
                    ) from None
            # The streak resets in _drain, at delivery, error replies included.
            return result
        except _internal.ProcessError as e:
            # One the WORKER raised (a nested proxy's) is the call's answer, not
            # transport evidence; only the worker attaches a remote traceback.
            if _internal.remote_traceback(e) is not None:
                raise
            with self._lock:
                # A restart fails every pending call at once; those must not
                # count against its successor.
                if self._transport is not generation:
                    raise
                self._error_count += 1
                should_restart = self._error_count >= self.auto_restart_threshold
            if should_restart:
                log.warning(f"{self._error_count} consecutive errors, restarting")
                self._revive(generation, deadline)
            raise
        finally:
            with self._lock:
                self._pending.pop(req_id, None)

    def _send(
        self,
        req_id: int,
        method: str,
        args: tuple,
        kwargs: dict,
        deadline: float,
        is_owner: bool,
    ) -> Exception | None:
        # Absolute deadline: a request can sit queued arbitrarily long (attach()
        # may precede any bind). Same-host monotonic clock, as ipc:// guarantees.
        # Serialized outside the try: an unpicklable argument says nothing about
        # the child's health and must not feed the restart path.
        payload = _internal.SmartPickle.dumps((method, args, kwargs, deadline))
        frames = [req_id.to_bytes(8), payload]
        try:
            # libzmq sockets aren't thread-safe: a non-owner thread marshals the
            # send to the main hub, where the reader lives.
            if is_owner:
                self._raw_send(req_id, frames)
            else:
                try:
                    hub.run_on_main_hub(
                        functools.partial(self._raw_send, req_id, frames),
                        timeout=max(deadline - time.monotonic(), 0.0),
                    )
                except hub.WaitTimeout as e:
                    # The hub is unresponsive; a restart needs it too: fail fast.
                    raise TimeoutError(f"{method}: main hub unresponsive") from e
            return None
        except TimeoutError:
            raise  # propagate to caller; never feed the restart path
        except Exception as e:
            return e

    def _raw_send(self, req_id: int, frames: list[bytes]) -> None:
        with self._lock:
            # A late marshaled send must not reach a replacement socket.
            if req_id not in self._pending:
                return
            # _stop landed after the liveness check (a switch point): fail now
            # rather than at the rpc timeout.
            if self._transport is None:
                raise _internal.ProcessError("Process not running")
            try:
                self._transport.sock.send_multipart(frames, zmq.NOBLOCK)
            except zmq.Again as e:
                # This call's failure, not proof the worker is gone: counted
                # toward auto_restart_threshold instead of restarting at once.
                raise _internal.ProcessError(
                    "Send queue full; worker is not consuming"
                ) from e

    def _revive(self, stale: Any, deadline: float) -> None:
        """Restart, unless somebody already replaced what we found dead.

        Two callers that saw the same dead transport both get here; the second
        must not tear down what the first just built (an attached proxy has no
        cooldown to stop it). The marshal is bounded by the call's deadline.
        """
        if _internal.current_thread() is not self._owner:
            return hub.run_on_main_hub(
                functools.partial(self._revive_on_owner, stale),
                timeout=max(deadline - time.monotonic(), 0.0),
            )
        self._revive_on_owner(stale)

    def _revive_on_owner(self, stale: Any) -> None:
        """``_revive``'s body — see ``restart_process`` for why it is separate."""
        if self._transport is not stale:
            return
        # Not deadline-bound: rebuilding is shared work, and interrupting it for
        # one impatient caller leaves the proxy down for everybody.
        self._restart_on_owner()

    def _ensure_running(self, deadline: float) -> None:
        if self._shutdown:
            raise RuntimeError("Proxy is shutdown")
        # Read before the liveness check, so _revive can tell if it was replaced.
        stale = self._transport
        if not self._is_alive():
            self._revive(stale, deadline)
            # Still dead (cooldown, or start failed): fail fast, don't burn the
            # whole timeout.
            if not self._is_alive():
                raise _internal.ProcessError("Process not running")

    def with_timeout(self, timeout: float) -> "_TimeoutView":
        """Return a view that uses the given timeout for all calls.

        Usage: proxy.with_timeout(60).slow_method(args)
        """
        return _TimeoutView(self, timeout)

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(f"'{type(self).__name__}' has no attribute '{name}'")
        return self._cache.setdefault(name, functools.partial(self.execute, name))

    @classmethod
    def create(
        cls,
        factory: Callable[[], T],
        *,
        timeout: float = 24,
        max_concurrency: int | None = None,
        mp_context: Any = None,
        patch_kwargs: dict | None = None,
    ) -> T:  # type: ignore[misc]
        """Create a proxy without subclassing.

        Args:
            factory: Callable that returns the client object in the child process.
            timeout: Per-call timeout in seconds.
            mp_context: Multiprocessing context (default: spawn or configured default).
            patch_kwargs: If dict, child uses gevent. If None, child uses asyncio.
        """
        ns: dict[str, Any] = {
            "client_factory": staticmethod(factory),
            "timeout": timeout,
            "patch_kwargs": patch_kwargs,
            "max_concurrency": max_concurrency,
        }
        if mp_context is not None:
            ns["mp_context"] = mp_context
        # functools.partial has no __qualname__.
        name = getattr(factory, "__qualname__", None) or type(factory).__name__
        klass = type(f"ProcessProxy<{name}>", (cls,), ns)
        return klass()  # type: ignore[return-value]

    @classmethod
    def attach(cls, address: str, *, timeout: float = 24) -> "ProcessProxy":
        """Proxy a worker this process does not own — see :func:`gisolate.serve`.

        Nothing is spawned: the proxy connects to *address* and shares that
        worker with every other attached process. The host owns the lifecycle;
        ``shutdown()`` here closes only this client's sockets.

        Attaching is asynchronous and proves nothing about the far end: an
        unbound address connects fine, a restarted host is picked up by the
        DEALER's reconnect, and an absent one surfaces as an RPC timeout. The
        proxy is process-local, so a forking server must attach AFTER the fork,
        once per worker.

        Args:
            address: the ``ipc://`` address the host bound (same host only).
            timeout: Per-call timeout in seconds.
        """
        _internal.require_ipc(address, "ProcessProxy.attach()")
        klass = type(
            "ProcessProxy<attached>",
            (cls,),
            {
                # Never called; satisfies the abstract method.
                "client_factory": staticmethod(_attached_client_factory),
                "timeout": timeout,
                "_attach_address": address,
            },
        )
        return klass()


class _TimeoutView:
    """Lightweight view that forwards calls with a custom timeout."""

    __slots__ = ("_proxy", "_timeout")

    def __init__(self, proxy: ProcessProxy, timeout: float):
        self._proxy = proxy
        self._timeout = timeout

    def __getattr__(self, name: str):
        def proxy_method(*args, **kwargs):
            return self._proxy._execute(name, args, kwargs, self._timeout)

        return proxy_method
