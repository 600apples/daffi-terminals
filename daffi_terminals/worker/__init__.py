import atexit
import os
import signal
import socket
import subprocess
import sys
import threading
from argparse import Namespace

from daffi.utils.logger import get_daffi_logger
from daffi.utils import colors

from daffi_terminals._utils import rpc_transport, silence_native_stdio, worker_display_name

logger = get_daffi_logger("worker", colors.cyan)


def _spawn_pty_helper(debug: bool) -> tuple[socket.socket, subprocess.Popen]:
    """
    Fork the PTY helper subprocess (macOS only) *before* daffi is imported.

    Must be called while the worker process is still single-threaded:
    after daffi's native client is created, spawning a child from a daffi
    callback thread on macOS has been observed to close the parent's RPC
    socket fd as a side effect.  Spawning the helper first means every
    later ``pty.fork()`` happens in this dedicated, single-purpose child
    instead of in the worker itself.
    """
    parent_sock, child_sock = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
    env = dict(os.environ)
    env["DAFFI_PTY_HELPER_FD"] = str(child_sock.fileno())
    if debug:
        env["DAFFI_PTY_HELPER_DEBUG"] = "1"

    logger.debug(
        "spawning PTY helper: py=%s cwd=%s fd=%d",
        sys.executable, os.getcwd(), child_sock.fileno(),
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "daffi_terminals.worker.pty_helper"],
        pass_fds=(child_sock.fileno(),),
        env=env,
        stdin=subprocess.DEVNULL,
        close_fds=True,
    )
    logger.debug("PTY helper spawned: pid=%d", proc.pid)
    # Helper inherits its end of the pair; our end stays open for IPC.
    child_sock.close()

    def _cleanup() -> None:
        logger.debug(
            "PTY helper cleanup: pid=%d alive=%s", proc.pid, proc.poll() is None
        )
        try:
            parent_sock.close()
        except OSError:
            pass
        if proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=1)
            except Exception:
                try:
                    proc.kill()
                except Exception:
                    pass

    atexit.register(_cleanup)
    return parent_sock, proc


def start_worker(args: Namespace) -> None:
    """
    Start a worker node:
      1. (macOS only) Spawn the PTY helper while we're still single-threaded.
      2. Offer the worker methods as a service named after this worker.
      3. Connect a client, used to call the TermRouter service.
      4. Reconnect both if the router goes away, until the process is killed.

    The TermRouter discovers this worker from the service methods and calls
    get_worker_info() to fetch metadata (host, mac, id).
    """
    debug = bool(getattr(args, "debug", False))
    logger.debug("start_worker: args=%r (pid=%d)", vars(args), os.getpid())

    helper_sock = None
    helper_proc = None
    if sys.platform == "darwin":
        helper_sock, helper_proc = _spawn_pty_helper(debug=debug)

    logger.debug("importing daffi_terminals.worker.worker …")
    import daffi_terminals.worker.worker as _worker_module

    if helper_sock is not None:
        _worker_module._helper_sock = helper_sock
        _worker_module._helper_proc = helper_proc

    from daffi import Client, Service

    worker_name = worker_display_name(args.name, socket.gethostname())
    # The service name is the process UUID, so two workers with the same
    # display name stay separately addressable.  The UUID is 36 bytes and the
    # longest method is receive_terminal_input (22), which fits in 64.
    service_name = _worker_module._WORKER_UUID
    # Same gate as the router CLI: both flags enable TLS. The certificate is
    # what the worker checks the router against.
    ssl_cert = getattr(args, "ssl_cert", None) or ""
    ssl_key = getattr(args, "ssl_key", None) or ""
    use_tls = bool(ssl_cert and ssl_key)
    if use_tls:
        args.ssl_key = ""  # rpc_transport treats a lone cert as the CA to check
        args.ssl_cert = ssl_cert
    transport = rpc_transport(args)

    # Set these before the service connects. The router calls get_worker_info()
    # as soon as it sees the service.
    _worker_module._GROUP = getattr(args, "group", None) or ""
    _worker_module._NAME = worker_name

    RECONNECT_DELAY = 3.0
    _should_exit = threading.Event()
    _live: list = [None, None]  # service, client

    def _stop_live() -> None:
        service, client = _live
        _live[0] = _live[1] = None
        for node in (client, service):
            if node is None:
                continue
            try:
                node.stop()
            except Exception:
                logger.debug("stop raised", exc_info=True)

    def _graceful_exit(signum, _frame):
        logger.debug("signal %d received; stopping worker", signum)
        _should_exit.set()
        _stop_live()

    signal.signal(signal.SIGINT, _graceful_exit)
    signal.signal(signal.SIGTERM, _graceful_exit)

    logger.debug("entering reconnect loop (pid=%d)", os.getpid())

    def _connect() -> bool:
        """Connect the service and the caller client. Retry until stopped."""
        while not _should_exit.is_set():
            _stop_live()
            service = Service(service_name, callbacks=list(_worker_module.WORKER_METHODS))
            client = Client()
            _live[0], _live[1] = service, client
            # daffi replaces the signal handlers when a node starts.
            signal.signal(signal.SIGINT, _graceful_exit)
            signal.signal(signal.SIGTERM, _graceful_exit)
            try:
                logger.debug(
                    "connecting: host=%s port=%s tls=%s",
                    args.rpc_host, args.rpc_port, use_tls,
                )
                # One worker thread: keystrokes are separate calls, and more
                # than one thread writes them to the PTY out of order.
                service.connect_to_router(transport, workers=1)
                _worker_module._conn = client.connect(transport)
                return True
            except Exception as exc:
                logger.warning(
                    "Connect failed (%s); retrying in %.1fs...", exc, RECONNECT_DELAY
                )
                _stop_live()
                _should_exit.wait(timeout=RECONNECT_DELAY)
        return False

    try:
        if not _connect():
            return

        logger.info(
            "%r connected to router at %s:%s", worker_name, args.rpc_host, args.rpc_port
        )

        while not _should_exit.is_set():
            service, client = _live
            service_up = service is not None and service._daffi_running
            client_up = client is not None and client._conn_num is not None and not client._disconnected
            if service_up and client_up:
                _should_exit.wait(timeout=0.5)
                continue
            if _should_exit.is_set():
                break
            # The router is gone, so these shells can no longer be used.
            _worker_module.drop_terminals()
            logger.info("Connection lost; reconnecting in %.1fs...", RECONNECT_DELAY)
            _should_exit.wait(timeout=RECONNECT_DELAY)
            if not _connect():
                break
            logger.info(
                "%r reconnected to router at %s:%s",
                worker_name, args.rpc_host, args.rpc_port,
            )
    finally:
        silence_native_stdio()
        _stop_live()
