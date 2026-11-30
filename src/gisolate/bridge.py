"""ProcessBridge: ZMQ-based RPC bridge for cross-process function calls."""

import asyncio
import contextlib
import enum
import itertools
import logging
from typing import Any, Callable

import gevent

from . import _internal, _workers

log = logging.getLogger(__name__)


class ProcessBridge:
    """ZMQ-based RPC bridge for cross-process function calls.

    Server mode: Listens for requests, executes functions locally (gevent).
    Client mode: Sends requests to server, awaits results (asyncio).

    One bridge belongs to one thread: ``start()`` and ``close()`` are
    unsynchronized, and no lock is offered because neither the ZMQ socket nor
    the greenlet or task driving it is thread-safe either. Concurrent ``call()``
    from many coroutines on the owning thread is supported; see
    :class:`gisolate.ProcessProxy` when calls must come from several threads.

    Args:
        address: ``ipc://`` address (e.g., "ipc:///tmp/rpc.sock"). Any other
            transport is refused: the wire is unauthenticated pickle, so a
            ``tcp://`` server would run code for whoever can reach the port.
        mode: ProcessBridge.Mode.SERVER or ProcessBridge.Mode.CLIENT, or its
            string value.
    """

    class Mode(enum.StrEnum):
        SERVER = "server"
        CLIENT = "client"

    def __init__(self, address: str, mode: "ProcessBridge.Mode | str"):
        # The scheme only, unlike serve(): a relative ipc path is the
        # caller's working-directory business, not a network exposure.
        if not address.startswith("ipc://"):
            raise ValueError(f"ProcessBridge supports ipc:// addresses only, got {address!r}")
        self._addr = address
        # Normalised: dispatch compares by identity, so a plain "client" would
        # fall through to the server branch and BIND over a real server.
        self._mode = ProcessBridge.Mode(mode)
        self._started = False
        self._req_id = itertools.count()
        self._pending: dict[bytes, Any] = {}
        self._reader_task: Any = None
        self._server_greenlet: gevent.Greenlet | None = None
        self._send_lock: Any = None
        self._loop: Any = None  # the loop the client's lock and reader belong to
        self._transport: _internal.ZmqTransport | None = None

    def __del__(self):
        try:
            if getattr(self, "_started", False):
                self.close()
        except Exception:
            pass

    @property
    def address(self) -> str:
        """IPC address."""
        return self._addr

    def start(self) -> "ProcessBridge":
        """Start the bridge. Idempotent. Returns self for chaining."""
        if self._started:
            return self
        if self._mode is ProcessBridge.Mode.CLIENT:
            self._start_client()
        else:
            self._start_server()
        return self

    async def call(self, func: Callable, *args, timeout: float = 60.0, **kwargs) -> Any:
        """Execute func on server. Starts client connection if needed.

        Safe for concurrent calls from multiple coroutines.
        """
        if self._mode is ProcessBridge.Mode.SERVER:
            raise RuntimeError("Cannot call() in server mode")
        loop = asyncio.get_running_loop()
        if not self._started or self._transport is None:
            self._start_client()
        elif self._loop is not None and self._loop is not loop:
            # A new loop (a second asyncio.run()): rebuild whole. pyzmq keeps
            # one receive queue, so the dead loop's pending recv would take our
            # reply; cancelling it would schedule on that dead loop, and the
            # asyncio.Lock does not migrate either. Only a close clears the queue.
            self.close()
            self._start_client()
        elif self._reader_task is None or self._reader_task.done():
            # Adopts a start() made before any loop ran: no recv is queued
            # elsewhere, so this loop takes the generation over.
            self._loop = loop
            self._reader_task = loop.create_task(
                self._read_responses(self._transport)
            )

        req_id = next(self._req_id).to_bytes(8)
        fut: asyncio.Future[tuple[bytes, bytes]] = (
            asyncio.get_running_loop().create_future()
        )
        self._pending[req_id] = fut

        # Generation-bound: a close()+start() while we wait on the lock has
        # already failed this call, and sending on the new socket would run it
        # anyway.
        transport, send_lock = self._transport, self._send_lock
        try:
            # The timeout covers the send too: with no peer, a DEALER blocks at
            # its high-water mark, and every later call queues behind it.
            async with asyncio.timeout(timeout):
                async with send_lock:
                    # Re-checked inside the lock, where a close() lands: our
                    # transport's sock may be gone, and nothing will read the
                    # ConnectionError close() put on our future.
                    if transport is None or transport is not self._transport:
                        raise ConnectionError("Bridge closed")
                    await transport.sock.send_multipart(
                        [req_id, _internal.SmartPickle.dumps((func, args, kwargs))]
                    )
                status, payload = await fut
        except TimeoutError:
            raise TimeoutError(f"Timed out after {timeout}s") from None
        except asyncio.CancelledError:
            # pyzmq's close() cancels pending sends, so a call blocked on
            # backpressure is cancelled when the bridge closes under it. Ours
            # or not is told as in the asyncio worker's handle() (a caller that
            # swallowed an earlier cancel without uncancel() still counts).
            task = asyncio.current_task()
            if task is None or task.cancelling():
                raise
            raise ConnectionError("Bridge closed") from None
        finally:
            self._pending.pop(req_id, None)

        try:
            result = _internal.SmartPickle.loads(payload)
        except KeyboardInterrupt:
            raise
        except BaseException as e:
            # Unpickling runs the sender's code: a SystemExit from it is one
            # failed call, not the caller's exit. ``from None``: rendering the
            # cause would run that same object's __str__.
            log.warning("Failed to deserialize reply", exc_info=True)
            raise _internal.ProcessError(
                f"Bad response: {type(e).__name__}"
            ) from None
        if status != _workers.OK:
            if tb := _internal.remote_traceback(result):
                log.error(f"Remote traceback:\n{tb}")
            raise result
        return result

    async def _read_responses(self, transport: _internal.ZmqTransport) -> None:
        """Single reader task: dispatch responses to pending futures until
        ``transport`` is no longer the published generation."""
        sock = transport.sock
        try:
            while True:
                if transport is not self._transport:
                    return
                parts = await sock.recv_multipart()
                if len(parts) < 3:
                    continue
                resp_id, status, payload = parts[:3]
                if (fut := self._pending.get(resp_id)) and not fut.done():
                    fut.set_result((status, payload))
        except asyncio.CancelledError:
            pass
        except Exception as e:
            log.warning(f"Bridge reader task died: {e}", exc_info=True)
            for fut in self._pending.values():
                if not fut.done():
                    fut.set_exception(e)
            self._pending.clear()

    def _start_server(self):
        """Initialize server (gevent ROUTER socket)."""
        import zmq.green as zmq_mod

        transport = _internal.ZmqTransport.open(
            zmq_mod.Context, zmq_mod.ROUTER, self._addr, bind=True
        )
        # Published only once the transport is ours: close() and __del__ gate
        # teardown on ``_started``.
        self._transport = transport
        self._started = True
        try:
            self._server_greenlet = gevent.spawn(self._serve, transport)
        except BaseException:
            # A refused spawn leaves nothing claimed, or start() no-ops on retry.
            self._started = False
            self._transport = None
            transport.close()
            raise

    def _start_client(self):
        """Initialize client (asyncio DEALER socket + reader task)."""
        import zmq.asyncio

        # No running loop is allowed (start() before run_until_complete): the
        # reader is then deferred to call(), which always runs in one, rather
        # than put on a policy loop that may never run it.
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None

        # The lock is built before the transport, so its failure cannot leak one.
        send_lock = asyncio.Lock()
        transport = _internal.ZmqTransport.open(
            zmq.asyncio.Context, zmq.DEALER, self._addr, bind=False
        )
        self._transport = transport
        self._send_lock = send_lock
        reader = None
        if loop is not None:
            try:
                # Published first: an eager task factory runs the reader inside
                # create_task. A refusing factory rolls back, as in _start_server.
                reader = loop.create_task(self._read_responses(transport))
            except BaseException:
                self._transport = self._send_lock = None
                transport.close()
                raise
        self._started = True
        self._reader_task = reader
        self._loop = loop

    def _serve(self, transport: _internal.ZmqTransport):
        """Server loop: dispatch each request to a greenlet for concurrency."""
        try:
            import gevent.lock
            import gevent.pool
            import zmq.green as zmq_mod

            group = gevent.pool.Group()
            send_lock = gevent.lock.Semaphore()
            # Generation-bound: a handler outliving close() must not send on a
            # later start()'s socket.
            sock = transport.sock

            def _handle(identity: bytes, req_id: bytes, payload: bytes) -> None:
                import traceback

                try:
                    func, args, kwargs = _internal.SmartPickle.loads(payload)
                    data = func(*args, **kwargs)
                    ok = True
                except KeyboardInterrupt:
                    raise
                # BaseException: a GreenletExit raised by func would otherwise
                # end this greenlet like a return, with no reply.
                except BaseException as exc:
                    data = _internal.wrap_exception(exc, traceback.format_exc())
                    ok = False
                resp, ok = _workers.safe_dumps(data, ok)
                with send_lock:
                    with contextlib.suppress(zmq_mod.ZMQError):
                        sock.send_multipart(
                            [identity, req_id, _workers.OK if ok else _workers.ERR, resp]
                        )
        except BaseException:
            # A failing prelude releases the claim, as the loop's failure does.
            if transport is self._transport:
                self._started = False
                self._transport = None
                transport.close()
            raise

        reclaim = False
        try:
            # Generation-bound: close() detaches ``_transport`` before it
            # yields, so no old loop outlives its closer.
            while transport is self._transport:
                if not sock.poll(100):
                    continue
                parts: list[bytes] = sock.recv_multipart()  # type: ignore[assignment]
                if len(parts) < 3:
                    continue
                identity, req_id, payload = parts[:3]
                if payload == _workers.SHUTDOWN:
                    break
                try:
                    group.spawn(_handle, identity, req_id, payload)
                except (KeyboardInterrupt, gevent.GreenletExit):
                    raise
                except BaseException as exc:
                    # One request's failure, not the server's. Answered under
                    # the send lock: a green multipart send yields between
                    # frames, and interleaving would corrupt both replies.
                    resp, _ok = _workers.safe_dumps(
                        _internal.wrap_exception(exc), False
                    )
                    with send_lock:
                        with contextlib.suppress(zmq_mod.ZMQError):
                            sock.send_multipart(
                                [identity, req_id, _workers.ERR, resp]
                            )
        except BaseException:
            # A real mid-serve failure: release the claim so start() can
            # rebuild, and stay loud. Guarded: after close()'s kill the
            # generation is already detached and the teardown is the closer's.
            if transport is self._transport:
                reclaim = True
                self._started = False
                self._transport = None
            raise
        finally:
            try:
                group.join(timeout=6)
            finally:
                # Kill the stragglers, as the gevent worker's teardown does: no
                # process exit follows close(). Nested, since close()'s kill
                # can cut the join short.
                try:
                    group.kill(block=True, timeout=1)
                finally:
                    if reclaim:
                        transport.close()

    def close(self):
        """Cleanup resources. Idempotent."""
        if not self._started:
            return
        # Allocate everything first: a failure after the claim below would
        # strand the transport or the waiters. No await until the detach.
        fresh: dict[bytes, Any] = {}
        closed_error = ConnectionError("Bridge closed")
        waiters = list(self._pending.values())
        # Claimed and detached before anything switches (the join does), and
        # never read off ``self`` again: a second closer or a rebuilding
        # start() may get in behind us.
        self._started = False
        transport, self._transport = self._transport, None
        greenlet, self._server_greenlet = self._server_greenlet, None
        reader, self._reader_task = self._reader_task, None
        self._pending = fresh  # the old futures live on in `waiters`

        try:
            if reader is not None and not reader.done():
                # A reader on a closed loop raises on cancel(); closing the
                # transport below is what retires it anyway.
                try:
                    reader.cancel()
                except RuntimeError:
                    pass

            while waiters:
                fut = waiters.pop()
                if not fut.done():
                    # Likewise on a closed loop; its waiter went with it.
                    try:
                        fut.set_exception(closed_error)
                    except RuntimeError:
                        pass

            if self._mode is ProcessBridge.Mode.SERVER:
                if greenlet is not None:
                    greenlet.join(timeout=2)
                    if not greenlet.dead:
                        greenlet.kill(block=True, timeout=1)
        finally:
            # In a finally: a Timeout can land in the join, and no later
            # close() or __del__ comes back for this transport.
            if transport is not None:
                transport.close()
