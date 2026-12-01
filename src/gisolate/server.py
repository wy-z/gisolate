"""serve(): turn THIS process into the isolated worker, so clients can share it."""

from typing import Any, Callable

import dill

from . import _internal, _workers


def serve(
    factory: Callable[[], Any],
    address: str,
    *,
    patch_kwargs: dict | None = None,
    max_concurrency: int | None = None,
) -> None:
    """Run the worker loop in this process, bound to *address*. Blocks.

    The counterpart to :meth:`gisolate.ProcessProxy.attach`: where several
    client processes need the same isolated library, one runs this and the rest
    attach, instead of each spawning (and importing into) a worker of its own.

    Blocks until the process is interrupted or terminated; no signal handling is
    installed, and an attached client never asks the worker to exit.
    ``max_concurrency`` bounds the WORKER, shared by every attached process.

    ``ipc://`` only: a call carries the caller's monotonic deadline, which means
    nothing on another machine's clock.

    Choose *address* as you would a unix socket for anything privileged: the
    wire is unauthenticated pickle and an empty frame stops the worker, so
    whoever can connect can run code here or shut it down for every client.
    Enforcing that is the caller's job; the safe recipe is a directory created
    ``0700``, since the socket file's mode follows the host's umask.
    """
    _internal.require_ipc(address, "gisolate.serve()")
    config = _workers.WorkerConfig(
        ipc_addr=address,
        # The round trip through dill is redundant in-process, but it keeps ONE
        # worker entry point: the same config a spawned child is handed.
        factory_bytes=dill.dumps(factory),
        max_concurrency=max_concurrency,
    )
    if patch_kwargs is not None:
        _workers.gevent_worker(config, patch_kwargs)
    else:
        _workers.asyncio_worker(config)
