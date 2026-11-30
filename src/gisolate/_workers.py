"""Child process worker entry points: gevent and asyncio modes."""

import contextlib
import dataclasses
import time
import traceback
from typing import Any

from . import _internal


@dataclasses.dataclass(frozen=True, slots=True)
class WorkerConfig:
    """Configuration passed from ProcessProxy to child worker."""

    ipc_addr: str
    factory_bytes: bytes
    max_concurrency: int | None = None


OK = b"\x01"
ERR = b"\x00"
SHUTDOWN = b""

# Teardown graces: for in-flight handlers, then for the one client build (which
# is never cancelled). Module attributes so a test can shorten them.
_HANDLER_DRAIN_GRACE = 6.0
_BUILD_DRAIN_GRACE = 6.0

# Serialized at import, so the reply to a failed serialization needs none.
_LAST_RESORT = _internal.SmartPickle.dumps(
    _internal.RemoteError("UnknownError: <unserializable>", "UnknownError")
)


def safe_dumps(data: Any, ok: bool) -> tuple[bytes, bool]:
    """Serialize data, falling back to wrapped error on failure.

    Catches BaseException: a ``__reduce__`` raising one would otherwise send no
    reply, stranding the caller, and a SystemExit escaping an asyncio task ends
    the worker. Accepted cost: a SIGINT landing inside this one call becomes an
    error reply instead of stopping a ``serve()`` host.
    """
    try:
        return _internal.SmartPickle.dumps(data), ok
    except BaseException as exc:
        err = _internal.wrap_exception(exc, traceback.format_exc())
        try:
            return _internal.SmartPickle.dumps(err), False
        except BaseException:  # noqa: BLE001
            # wrap_exception's probe pickled it once; a second pickle can still
            # fail (a reducer that answers differently, a MemoryError).
            return _LAST_RESORT, False


def safe_close(client: Any) -> None:
    """Safely call client.close() if it exists.

    SystemExit too: a client's sys.exit() in its own cleanup must not end a
    serve() host. The lookup is inside the guard because a ``__getattr__`` or
    property runs client code just as close() does.
    """
    try:
        if close := getattr(client, "close", None):
            close()
    except (Exception, SystemExit):
        pass


def _malformed(exc: BaseException) -> Exception:
    """Wrap a request-parse failure as a serializable error response."""
    try:
        detail = repr(exc)
    except BaseException:  # noqa: BLE001
        # __repr__ is client code too; escaping here ends the request loop.
        detail = "<unprintable>"
    return _internal.wrap_exception(
        ValueError(f"malformed request: {detail}"), traceback.format_exc()
    )


def gevent_worker(cfg: WorkerConfig, patch_kwargs: dict):
    """Gevent-based worker with greenlet concurrency."""
    import gevent.monkey

    gevent.monkey.patch_all(**patch_kwargs)

    # imported after patch_all so they pick up patched stdlib
    import dill
    import gevent
    import gevent.lock
    import gevent.pool
    import zmq
    import zmq.green as zmq_green

    gevent.get_hub()

    # Everything fallible (loads, locks, the nested defs) is built before the
    # transport, so a failure cannot strand a bound socket in a serve() host.
    # The defs read ``sock`` at call time, after the open.
    factory = dill.loads(cfg.factory_bytes)
    client = None
    client_lock = gevent.lock.RLock()
    # Teardown's admission fence, set between the join giving up and the kill.
    # kill() alone is not one: a handler whose client_lock wake was queued
    # before the kill batch resumes ahead of its GreenletExit (both are FIFO hub
    # callbacks) and would start its call after the grace.
    stopping = False
    send_lock = gevent.lock.Semaphore()
    # Unbounded group + explicit slot semaphore: admission happens inside
    # handle() with a deadline, so saturation can never block _drain.
    handlers = gevent.pool.Group()
    slots = gevent.lock.Semaphore(cfg.max_concurrency) if cfg.max_concurrency else None

    def send(identity: bytes, req_id: bytes, ok: bool, data: Any):
        resp, ok = safe_dumps(data, ok)
        with send_lock:
            with contextlib.suppress(zmq.ZMQError):
                sock.send_multipart([identity, req_id, OK if ok else ERR, resp])

    def _invoke(method: str, args: tuple, kwargs: dict, deadline: float):
        # Returns (ok, payload) rather than raising, or gevent prints an
        # unhandled-greenlet traceback for every client error. GreenletExit
        # still propagates as the greenlet's outcome.
        nonlocal client
        try:
            with client_lock:
                if stopping:
                    # The fence: the teardown's kill, taken one wake early.
                    raise gevent.GreenletExit("worker stopping")
                if client is None:
                    # An expired request must not trigger one-time client init.
                    if time.monotonic() >= deadline:
                        raise TimeoutError(f"{method} timed out")
                    client = factory()
            # Looked up before the re-check: the lookup is client code and can
            # yield, which between the check and the call reopens the window.
            fn = getattr(client, method)
            # Re-checked at the last yield-free point before the call: lock
            # contention or a slow factory() can carry us past the deadline,
            # or past the fence, after handle() checked.
            if stopping:
                raise gevent.GreenletExit("worker stopping")
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{method} timed out")
            return True, fn(*args, **kwargs)
        except gevent.GreenletExit:
            raise
        except KeyboardInterrupt:
            raise
        except BaseException as e:
            # BaseException: a client's escaping gevent.Timeout still gets a reply.
            return False, _internal.wrap_exception(e, traceback.format_exc())

    def handle(
        identity: bytes,
        req_id: bytes,
        method: str,
        args: tuple,
        kwargs: dict,
        deadline: float,
    ):
        try:
            # The deadline bounds the slot wait too, or a queued call could run
            # after its caller gave up.
            remaining = deadline - time.monotonic()
            if remaining <= 0 or (slots is not None and not slots.acquire(timeout=remaining)):
                raise TimeoutError(f"{method} timed out")
            # The call runs on its own greenlet so the deadline can kill() it:
            # GreenletExit escapes retry-on-Exception loops (a client catching
            # BaseException keeps its slot — unbeatable). A rawlink frees the
            # slot once the greenlet is truly dead, not at kill(block=False), or
            # max_concurrency breaks. In ``handlers`` so teardown joins
            # unwinding calls too.
            try:
                g = handlers.spawn(_invoke, method, args, kwargs, deadline)
            except BaseException:
                # No greenlet to link the release to: free the slot here, or it
                # leaks for the life of the worker.
                if slots is not None:
                    slots.release()
                raise
            if slots is not None:
                release = slots.release  # bind: pyright can't narrow `slots` inside the lambda
                try:
                    g.rawlink(lambda _g: release())
                except BaseException:
                    # _invoke is scheduled but not started: kill it so it never
                    # runs beside the next call while we report a failure. The
                    # release is in a finally because the kill can refuse too.
                    try:
                        g.kill(block=False)
                    finally:
                        slots.release()
                    raise
            g.join(max(deadline - time.monotonic(), 0.0))
            if not g.ready():
                g.kill(block=False)
                raise TimeoutError(f"{method} timed out")
            result = g.get(block=False)
            if isinstance(result, gevent.GreenletExit):
                # gevent counts GreenletExit as success; a client raising
                # it must not surface as an OK result.
                raise RuntimeError(f"{method} killed: {result}")
            ok, payload = result
            send(identity, req_id, ok, payload)
        except Exception as e:
            send(identity, req_id, False, _internal.wrap_exception(e, traceback.format_exc()))

    def _drain() -> bool:
        """Drain all available messages. Returns False on shutdown."""
        while True:
            try:
                parts = sock.recv_multipart(zmq.NOBLOCK)
            except zmq.Again:
                return True
            if len(parts) < 3:
                continue
            identity, req_id, payload = parts[:3]
            if payload == SHUTDOWN:
                return False
            try:
                method, args, kwargs, deadline = _internal.SmartPickle.loads(payload)
            except KeyboardInterrupt:
                raise
            except gevent.GreenletExit:
                # A kill aimed at this loop, not a bad request: answering it
                # would leave a blocking kill() waiting forever.
                raise
            # BaseException otherwise: unpickling runs client code, and a
            # SystemExit here would end the worker for every client.
            except BaseException as e:
                send(identity, req_id, False, _malformed(e))
                continue
            try:
                handlers.spawn(handle, identity, req_id, method, args, kwargs, deadline)
            except (KeyboardInterrupt, gevent.GreenletExit):
                raise
            except BaseException as e:
                # One request's failure, not the worker's: a refused spawn must
                # not end the loop of a serve() host.
                send(identity, req_id, False, _internal.wrap_exception(e, traceback.format_exc()))

    transport = _internal.ZmqTransport.open(
        zmq_green.Context, zmq_green.ROUTER, cfg.ipc_addr, bind=True
    )
    sock = transport.sock
    try:
        while True:
            if sock.poll(500) and not _drain():
                break
    finally:
        # Nested so the transport is released on every path: under serve() an
        # enclosing Timeout or kill can land in the join, and no exit follows.
        try:
            handlers.join(timeout=_HANDLER_DRAIN_GRACE)
        finally:
            stopping = True  # before the kill — see its definition
            # Kill the stragglers: under serve() the process survives, and a
            # handler left running keeps calling the old client. Blocking (kill
            # only schedules the GreenletExit) so the client is not closed under
            # an unwinding handler; 1s, which does not raise on expiry.
            try:
                handlers.kill(block=True, timeout=1)
            finally:
                try:
                    # safe_close lets a gevent.Timeout through; the transport
                    # closes regardless.
                    safe_close(client)
                finally:
                    transport.close()


def asyncio_worker(cfg: WorkerConfig):
    """Asyncio-based worker for async clients."""
    import asyncio
    import functools
    import inspect

    import dill
    import zmq
    import zmq.asyncio

    factory = dill.loads(cfg.factory_bytes)
    build: Any = None  # the one client build: in flight, or finished
    send_lock = asyncio.Lock()
    sem: asyncio.Semaphore | None = (
        asyncio.Semaphore(cfg.max_concurrency) if cfg.max_concurrency else None
    )
    tasks: set[asyncio.Task] = set()

    async def off_loop(call):
        """Run one user callable without blocking the loop every call shares.

        Coroutine functions are awaited; anything else runs on the default
        executor, and an awaitable result (a sync wrapper around ``async def``)
        is awaited too. Limit: a deadline cancels only the await. The executor
        thread runs on, so side effects can land after the timeout and the freed
        slot lets a second call overlap it; a client whose sync methods must not
        overlap needs its own lock. (A joinable executor of our own would tax
        every correct client for the incorrect ones.)
        """
        if inspect.iscoroutinefunction(call):
            return await call()
        result = await asyncio.get_running_loop().run_in_executor(None, call)
        return await result if inspect.isawaitable(result) else result

    async def _dispose(c):
        """Best-effort client close, async or not; SystemExit too, as in safe_close."""
        try:
            if (close := getattr(c, "close", None)) is not None:
                await off_loop(close)
        except (Exception, SystemExit):
            pass

    async def _build():
        """Construct and connect the one client this worker serves.

        Never cancelled while the worker runs: a caller's deadline abandons only
        its own wait (the shield in get_client), and a late client is still the
        one later calls want. Cost: a hung build times out every caller instead
        of being retried. A client is closed only after its failed connect has
        returned, since an executor connect cannot be stopped.
        """
        try:
            return await _build_once()
        except KeyboardInterrupt:
            raise
        except SystemExit as exc:
            # SystemExit in a task unwinds asyncio.run, ending the worker for
            # every client; a client's sys.exit() is a failed build, sent as a reply.
            raise _internal.wrap_exception(exc, traceback.format_exc()) from None

    async def _build_once():
        c = await off_loop(factory)
        try:
            if (connect := getattr(c, "connect", None)) is not None:
                await off_loop(connect)
        except asyncio.CancelledError:
            # Cancelled by teardown: no close, since an executor connect may
            # still be acquiring what it would release; that client is lost. A
            # CancelledError merely leaked by client code is a failed connect.
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            try:
                await _dispose(c)
            except KeyboardInterrupt:
                raise
            except BaseException:  # noqa: BLE001
                pass
            raise
        except BaseException:
            # The build failure is the answer; a failing close must not replace it.
            try:
                await _dispose(c)
            except KeyboardInterrupt:
                raise
            except BaseException:  # noqa: BLE001
                pass
            raise
        return c

    def _forget_failure(done: Any) -> None:
        """Let the next call retry a failed build. Identity-guarded, so an older
        completion never clears a newer build."""
        nonlocal build
        if build is done and (done.cancelled() or done.exception() is not None):
            build = None

    async def get_client():
        """The one client, built once and shared.

        No lock: nothing can suspend between the test and the assignment (an
        eager task factory only means the build may already be done).
        """
        nonlocal build
        if build is None:
            build = asyncio.ensure_future(_build())
            tasks.add(build)
            build.add_done_callback(tasks.discard)
            build.add_done_callback(_forget_failure)
        # Shielded: a deadline abandons this wait, not the shared build.
        return await asyncio.shield(build)

    async def send(sock, identity: bytes, req_id: bytes, ok: bool, data: Any):
        resp, ok = safe_dumps(data, ok)
        async with send_lock:
            with contextlib.suppress(zmq.ZMQError):
                await sock.send_multipart([identity, req_id, OK if ok else ERR, resp])

    async def _call(method: str, args: tuple, kwargs: dict):
        c = await get_client()
        fn = getattr(c, method)
        return await off_loop(functools.partial(fn, *args, **kwargs))

    async def handle(
        sock,
        identity: bytes,
        req_id: bytes,
        method: str,
        args: tuple,
        kwargs: dict,
        deadline: float,
    ):
        ok, result = False, None
        tm = None
        try:
            # The deadline bounds the slot wait too: a handler parked on an
            # unbounded acquire never sends the TimeoutError its caller is owed.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            async with asyncio.timeout(remaining) as tm:
                async with sem if sem else contextlib.nullcontext():
                    result = await _call(method, args, kwargs)
                    ok = True
        except TimeoutError as e:
            # tm.expired() tells our deadline from a client-raised TimeoutError,
            # so the client's message survives.
            if tm is not None and not tm.expired():
                result = _internal.wrap_exception(e, traceback.format_exc())
            else:
                result = TimeoutError(f"{method} timed out")
        except Exception as e:
            result = _internal.wrap_exception(e, traceback.format_exc())
        except KeyboardInterrupt:
            raise
        except asyncio.CancelledError as e:
            # Ours (loop shutdown) only if this task has a cancellation request;
            # a CancelledError leaked by client code is a failed call and still
            # gets a reply.
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            result = _internal.wrap_exception(e, traceback.format_exc())
        except BaseException as e:
            result = _internal.wrap_exception(e, traceback.format_exc())
        await send(sock, identity, req_id, ok, result)

    async def main():
        transport = _internal.ZmqTransport.open(
            zmq.asyncio.Context, zmq.ROUTER, cfg.ipc_addr, bind=True
        )
        sock = transport.sock
        try:
            # Inside the try, so a failing poller still releases the transport.
            poller = zmq.asyncio.Poller()
            poller.register(sock, zmq.POLLIN)
            while True:
                if not await poller.poll(1000):
                    continue
                parts = await sock.recv_multipart()
                if len(parts) < 3:
                    continue
                identity, req_id, payload = parts[:3]
                if payload == SHUTDOWN:
                    break
                try:
                    method, args, kwargs, deadline = _internal.SmartPickle.loads(payload)
                except KeyboardInterrupt:
                    raise
                except BaseException as e:  # see the gevent worker's _drain
                    await send(sock, identity, req_id, False, _malformed(e))
                    continue
                coro = handle(sock, identity, req_id, method, args, kwargs, deadline)
                try:
                    task = asyncio.create_task(coro)
                except (KeyboardInterrupt, asyncio.CancelledError):
                    coro.close()
                    raise
                except BaseException as e:
                    # A task factory can refuse: one request's failure. Closed so
                    # the never-started coroutine does not warn.
                    coro.close()
                    await send(
                        sock, identity, req_id, False,
                        _internal.wrap_exception(e, traceback.format_exc()),
                    )
                    continue
                tasks.add(task)
                task.add_done_callback(tasks.discard)

            # Looped: asyncio.wait fixes its set, and finishing tasks make more.
            # A grace, not a bound: asyncio.run then cancels the rest and waits
            # unbounded, so a handler swallowing its cancellation holds serve()
            # open (unfixable in-process; a spawned worker gets its parent's kill).
            drain_until = time.monotonic() + _HANDLER_DRAIN_GRACE
            while tasks and (remaining := drain_until - time.monotonic()) > 0:
                await asyncio.wait(set(tasks), timeout=remaining)
        finally:
            try:
                # The build is waited for, not left to asyncio.run's cancel: its
                # executor work runs on regardless, so cancelling loses the
                # client or closes one mid-connect. Bounded, since the build is
                # never cancelled and a hung one would hold serve() forever.
                pending = build
                if pending is not None:
                    # Handlers are cancelled BEFORE the build wait: one parked on
                    # the shield registered its wake first, so on completion it
                    # resumes ahead of us and submits its call to the executor,
                    # into a client about to be disposed. The build itself is
                    # discarded from ``tasks`` and runs on.
                    tasks.discard(pending)
                    while tasks:
                        # Done-callbacks fire only at the next await.
                        tasks.pop().cancel()
                    if not pending.done():
                        # wait(), not await: neither cancels nor raises, and the
                        # cancelled handlers unwind meanwhile.
                        await asyncio.wait({pending}, timeout=_BUILD_DRAIN_GRACE)
                    if (
                        pending.done()
                        and not pending.cancelled()
                        and pending.exception() is None
                    ):
                        # _dispose lets a leaked CancelledError through; the
                        # transport closes regardless.
                        await _dispose(pending.result())
            finally:
                transport.close()

    asyncio.run(main())
