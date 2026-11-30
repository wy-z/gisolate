"""Internal primitives: unpatched stdlib, exceptions, serialization."""

import contextlib
import contextvars
import multiprocessing.spawn as mp_spawn
import os
import pickle
from typing import Any, Callable, Iterable, Protocol

import dill
import gevent.monkey

# ---------------------------------------------------------------------------
# Unpatched stdlib primitives
# ---------------------------------------------------------------------------

current_thread = gevent.monkey.get_original("threading", "current_thread")
RLock = gevent.monkey.get_original("threading", "RLock")
# get_original returns the original CLASS; its instances still build patched
# internals (see hub.AsyncResult).
Event = gevent.monkey.get_original("threading", "Event")
Local = gevent.monkey.get_original("threading", "local")

# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class ProcessError(RuntimeError):
    """Child process died or communication failed."""


class RemoteError(RuntimeError):
    """Wrapper for exceptions from child process that can't be pickled."""

    def __init__(self, message: str, exc_type: str = ""):
        self.exc_type = exc_type
        super().__init__(message)


# ---------------------------------------------------------------------------
# Serialization
# ---------------------------------------------------------------------------


class Serializer(Protocol):
    """Pluggable serializer protocol: ``dumps(obj) -> bytes`` / ``loads(bytes) -> obj``."""

    @staticmethod
    def dumps(obj: Any) -> bytes: ...

    @staticmethod
    def loads(data: bytes) -> Any: ...


class SmartPickle:
    """Serializer preferring pickle, falling back to dill.

    Implements the :class:`Serializer` protocol.
    """

    _PICKLE = b"P"
    _DILL = b"D"

    @classmethod
    def dumps(cls, obj: Any) -> bytes:
        try:
            return cls._PICKLE + pickle.dumps(obj, protocol=5)
        except (pickle.PicklingError, TypeError, AttributeError):
            return cls._DILL + dill.dumps(obj)

    @classmethod
    def loads(cls, data: bytes) -> Any:
        mv = memoryview(data)
        tag = mv[:1]
        if tag == cls._PICKLE:
            return pickle.loads(mv[1:])
        return dill.loads(bytes(mv[1:]))


def _ipc_path(address: str) -> str | None:
    """Filesystem path behind an ``ipc://`` address, or None for another
    transport or a Linux abstract endpoint (``@name``), whose ``address[6:]``
    would name an unrelated relative file. Leaking a file beats deleting one.
    """
    if not address.startswith("ipc://") or address.startswith("ipc://@"):
        return None
    return address[6:]


class IpcLease:
    """A claim on the socket file behind an address; one constructor per model.

    - :meth:`claim` — we bound it. libzmq unlinks an ipc path before binding,
      so a replacement silently takes the address over; release removes the
      file only while (device, inode) still match, or it strands the new owner.
    - :meth:`private` — we own the process that binds it, at an address nobody
      else can name, so release removes whatever is there.
    - :meth:`none` — not ours to remove. Every connector holds this one.

    Two microsecond windows stay open (a rebind between our bind and claim's
    stat, or between release's stat and unlink): libzmq exposes no listening
    descriptor to fstat instead of the path.
    """

    __slots__ = ("_path", "_file_id")

    def __init__(self, path: str | None, file_id: tuple[int, int] | None):
        self._path = path
        self._file_id = file_id

    @classmethod
    def none(cls) -> "IpcLease":
        return cls(None, None)

    @classmethod
    def claim(cls, address: str) -> "IpcLease":
        """Record the file just bound at *address*. Call AFTER the bind.

        A failed stat raises: none() would leak the file, and private() would
        blind-unlink for the transport's whole lifetime. ZmqTransport.open's
        rollback does that for microseconds only.
        """
        path = _ipc_path(address)
        if path is None:
            return cls.none()
        st = os.stat(path)
        return cls(path, (st.st_dev, st.st_ino))

    @classmethod
    def private(cls, address: str) -> "IpcLease":
        path = _ipc_path(address)
        return cls.none() if path is None else cls(path, None)

    def release(self) -> None:
        """Remove the file if it is ours. Idempotent; raises only KeyboardInterrupt.

        The claim clears only once the outcome is known, so a later release()
        can retry a failed one.
        """
        path, file_id = self._path, self._file_id
        if path is None:
            return
        try:
            if file_id is not None:
                st = os.stat(path)
                if st.st_dev != file_id[0] or st.st_ino != file_id[1]:
                    self._path = self._file_id = None
                    return  # somebody rebound the address; it is theirs now
            os.unlink(path)
        except FileNotFoundError:
            pass  # already gone — released
        except KeyboardInterrupt:
            raise
        except BaseException:  # noqa: BLE001
            return
        self._path = self._file_id = None


class ZmqTransport:
    """One local ZMQ context, its socket, and its ipc claim: acquired together,
    released exactly once.

    Its IDENTITY is the generation: a loop that captured a transport checks
    ``t is owner._transport`` to learn whether a restart has replaced it.
    """

    sock: Any

    __slots__ = ("sock", "_ctx", "_lease")

    def __init__(self, sock: Any, ctx: Any, lease: IpcLease):
        self.sock = sock
        self._ctx = ctx
        self._lease = lease

    def __del__(self):
        # The lease only (a full close may reach a dead hub at GC): the last
        # retry for a claim a failed release retained. Fully contained, since
        # nothing propagates out of __del__ anyway.
        try:
            if (lease := getattr(self, "_lease", None)) is not None:
                lease.release()
        except BaseException:  # noqa: BLE001 — GC context; nothing propagates
            pass

    @classmethod
    def open(
        cls,
        context_factory: Callable[[], Any],
        socket_type: int,
        address: str,
        *,
        bind: bool,
        options: Iterable[tuple[int, Any]] = (),
    ) -> "ZmqTransport":
        """Build context and socket together, or leave neither behind: a leaked
        context wedges the next term() in a process that survives the failure
        (:func:`gisolate.serve`). LINGER is always 0.
        """
        import zmq

        carrier = cls(None, None, IpcLease.none())
        rollback_lease = IpcLease.private(address) if bind else IpcLease.none()
        sock = ctx = None
        bound = False
        try:
            ctx = context_factory()
            sock = ctx.socket(socket_type)
            sock.setsockopt(zmq.LINGER, 0)
            for option, value in options:
                sock.setsockopt(option, value)
            (sock.bind if bind else sock.connect)(address)
            bound = bind
            # Inside: the claim's stat can raise.
            lease = IpcLease.claim(address) if bind else IpcLease.none()
        except BaseException:
            # Same release path as a normal close. Private once our bind made
            # the file: the claim is what failed, and nobody else holds it.
            carrier.sock, carrier._ctx = sock, ctx
            if bound:
                carrier._lease = rollback_lease
            carrier.close()
            raise
        carrier.sock, carrier._ctx, carrier._lease = sock, ctx, lease
        return carrier

    def close(self) -> None:
        """Release everything acquired. Idempotent.

        Stages are nested and each suppresses Exception: a failing stage must
        neither skip the next nor mask the caller's own diagnostic. A
        BaseException out of ``term()``'s switch point (the caller's deadline or
        kill) propagates once every stage has run.
        """
        # A second close reaches only the lease: the retry of a failed release.
        sock, ctx, lease = self.sock, self._ctx, self._lease
        self.sock = self._ctx = None
        try:
            try:
                if sock is not None:
                    sock.close(linger=0)
            except Exception:
                pass
        finally:
            try:
                # Before term(), a switch point: a blind rollback lease held
                # across it would widen its unlink window from microseconds.
                lease.release()
            finally:
                try:
                    if ctx is not None:
                        ctx.term()
                except Exception:
                    pass


_suppress_main: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "gisolate_suppress_main", default=False
)
if "_real_get_preparation_data" not in globals():  # reload() keeps this dict
    _real_get_preparation_data = mp_spawn.get_preparation_data


def _get_preparation_data(name: str) -> dict[str, Any]:
    d = _real_get_preparation_data(name)
    if _suppress_main.get():
        d.pop("init_main_from_path", None)
        d.pop("init_main_from_name", None)
    return d


# Installed once, for good: a pass-through outside suppress_main_reimport().
mp_spawn.get_preparation_data = _get_preparation_data


@contextlib.contextmanager
def suppress_main_reimport():
    """Prevent child process from reimporting the caller's __main__ module.

    spawn/forkserver reimport __main__ in the child; gisolate workers live in
    their own modules, so that only causes errors (duplicate patches, main-module
    side effects). A ContextVar: an unrelated Process started in another
    greenlet or thread meanwhile keeps the preparation it needs.
    """
    token = _suppress_main.set(True)
    try:
        yield
    finally:
        _suppress_main.reset(token)


def require_ipc(address: str, who: str) -> None:
    """Reject a shared-worker address that is not an absolute ipc:// path.

    Calls carry a monotonic deadline and plain pickle: meaningful only on one
    machine, under one privilege. Absolute, because directory permissions are
    the only protection: abstract endpoints (``ipc://@name``) have none, and a
    relative path names a different socket per working directory.
    """
    if not address.startswith("ipc:///"):
        raise ValueError(
            f"{who} supports absolute ipc:/// addresses only, got {address!r}"
        )


def remote_traceback(exc: Any) -> str | None:
    """The traceback attached to a failure that came off the wire, if any.

    Guarded: reading the attribute can run the sender's ``__getattribute__``.
    """
    try:
        tb = getattr(exc, "__remote_traceback__", None)
    except BaseException:  # noqa: BLE001
        return None
    return tb if isinstance(tb, str) else None


def wrap_exception(e: BaseException, tb_str: str | None = None) -> Exception:
    """Ensure exception survives serialization round-trip, attach remote traceback."""
    exc: Exception | None = None
    # A non-Exception BaseException (gevent.Timeout, SystemExit) stays wrapped
    # even if it pickles: re-raised intact it reads as control flow.
    if isinstance(e, Exception):
        # BaseException: a __reduce__ raising SystemExit would leave the caller
        # with no reply (and kill the asyncio worker for everyone).
        with contextlib.suppress(BaseException):
            SmartPickle.loads(SmartPickle.dumps(e))
            exc = e
    if exc is None:
        # str() runs client code too: same width, same reason.
        name = type(e).__name__
        try:
            detail = str(e)
        except BaseException:  # noqa: BLE001
            detail = "<unprintable>"
        exc = RemoteError(f"{name}: {detail}", name)
    if tb_str:
        # A custom __setattr__ can raise anything, and the traceback is not
        # worth losing the reply over.
        with contextlib.suppress(BaseException):
            exc.__remote_traceback__ = tb_str  # type: ignore[attr-defined]
    return exc
