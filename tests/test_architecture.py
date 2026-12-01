"""Rules that hold across the package, checked instead of remembered.

These test shape, not behaviour: the bugs they stand for were a site that
forgot a rule written down in somebody else's comment."""

import ast
import pathlib

SRC = pathlib.Path(__file__).resolve().parent.parent / "src" / "gisolate"

# Acquiring a ZMQ transport by hand (context, socket, LINGER, bind/connect, and
# on the bind side the inode to release) must not be written again.
ACQUISITION = {"Context", "socket", "bind", "connect"}

# _internal owns the carrier. Only the package is scanned, recursively and by
# path, so a subpackage's own _internal.py cannot exempt itself.
OWNER = SRC / "_internal.py"


def _acquisitions(path: pathlib.Path) -> list[tuple[int, str]]:
    tree = ast.parse(path.read_text(), filename=str(path))
    found = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
        if name in ACQUISITION:
            found.append((node.lineno, name))
    return found


def test_only_internal_acquires_a_zmq_transport():
    """A new subsystem cannot quietly grow its own sock/ctx pair.

    Catches forgetting, not evading: a call through an alias
    (``make = ctx.socket``) or getattr passes."""
    offenders = {
        str(path.relative_to(SRC)): hits
        for path in sorted(SRC.rglob("*.py"))
        if path != OWNER and (hits := _acquisitions(path))
    }
    assert not offenders, (
        "these acquire a transport outside _internal.ZmqTransport:\n"
        + "\n".join(
            f"  {name}:{line} calls {call}()"
            for name, hits in offenders.items()
            for line, call in hits
        )
    )


def _own_nodes(func: ast.AST):
    """Walk a function's body without descending into nested ones, so a closure's
    handlers are attributed to the closure and not to whatever encloses it."""
    stack = list(ast.iter_child_nodes(func))
    while stack:
        node = stack.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        yield node
        stack.extend(ast.iter_child_nodes(node))


# A broad catch that CONTAINS its exception (does not re-raise) must let the
# interrupt through first. These contain one on purpose.
INTERRUPT_CONTAINED_ON_PURPOSE = {
    # Formatting an error reply: the caller is owed it.
    ("_workers.py", "safe_dumps"),
    ("_workers.py", "_malformed"),
    ("_internal.py", "wrap_exception"),
    # Reading the traceback attached to a failure, mid-way through building the reply.
    ("_internal.py", "remote_traceback"),
    # A one-shot child: the parent is given the error and the process ends.
    ("subprocess.py", "_worker"),
    # GC context: nothing above __del__ can receive the interrupt, and re-raising
    # would lose the teardown below the catch.
    ("proxy.py", "__del__"),
    ("_internal.py", "__del__"),
    # A raw native thread: no interrupt is raised there, and re-raising would
    # skip the exit signal below the catch.
    ("asyncio_thread.py", "_run"),
    ("asyncio_thread.py", "_close"),
}


def _reraises(node: ast.ExceptHandler | ast.If) -> bool:
    """True when the handler re-raises the interrupt: its own bare ``raise``, or one
    under an ``if`` naming KeyboardInterrupt (other ifs pass only what they select)."""
    return any(
        _reraises(s) if isinstance(s, ast.If) and "KeyboardInterrupt" in ast.unparse(s.test)
        else isinstance(s, ast.Raise) and s.exc is None
        for s in node.body
    )


def _caught(handler: ast.ExceptHandler) -> set[str]:
    """What one ``except`` clause catches, by name.

    A tuple counts as all of its members, and a bare ``except`` as
    BaseException — both were ways to write the same catch and slip past a
    check that only read ``except <Name>``.
    """
    if handler.type is None:
        return {"BaseException"}
    parts = (
        handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    )
    return {
        p.attr if isinstance(p, ast.Attribute) else getattr(p, "id", "") for p in parts
    }


def _unguarded_broad_catches(path: pathlib.Path) -> list[tuple[int, str]]:
    tree = ast.parse(path.read_text(), filename=str(path))
    found = []
    for func in ast.walk(tree):
        if not isinstance(func, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if (path.name, func.name) in INTERRUPT_CONTAINED_ON_PURPOSE:
            continue
        for node in _own_nodes(func):
            # TryStar too: `except* BaseException` contains the same way.
            if not isinstance(node, (ast.Try, ast.TryStar)):
                continue
            caught = [_caught(h) for h in node.handlers]
            broad = next(
                (i for i, names in enumerate(caught) if "BaseException" in names), None
            )
            if broad is None:
                continue
            if _reraises(node.handlers[broad]):
                continue  # the interrupt passes through with everything else
            # The earlier clause must RE-RAISE, not merely exist.
            if not any(
                "KeyboardInterrupt" in names and _reraises(node.handlers[i])
                for i, names in enumerate(caught[:broad])
            ):
                found.append((node.handlers[broad].lineno, func.name))
    return found


def test_a_broad_catch_lets_the_operators_interrupt_through():
    """A real SIGINT is raised in whatever greenlet is running on the main OS
    thread, so it lands inside client code: a bare ``except BaseException``
    there absorbs Ctrl-C.

    Reads ``except`` clauses only: ``contextlib.suppress(BaseException)`` would
    pass; every current use is a teardown path with nothing left to interrupt."""
    offenders = {
        str(path.relative_to(SRC)): hits
        for path in sorted(SRC.rglob("*.py"))
        if (hits := _unguarded_broad_catches(path))
    }
    assert not offenders, (
        "these catch BaseException without letting KeyboardInterrupt past "
        "first — add `except KeyboardInterrupt: raise`, or list the site in "
        "INTERRUPT_CONTAINED_ON_PURPOSE with its reason:\n"
        + "\n".join(
            f"  {name}:{line} in {func}()"
            for name, hits in offenders.items()
            for line, func in hits
        )
    )
