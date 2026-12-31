"""
daffi-terminals router — FastAPI web server + daffi TermRouter node.

TermRouter service methods (called remotely by worker nodes):
  send_terminal_output(term_id, data)   → None   (PTY output → browser WebSocket)
  terminal_closed(term_id)             → None   (PTY session ended → close WebSocket)

The TermRouter client registers ``on_member_added`` / ``on_member_removed``
handlers so it learns about worker connect/disconnect events without any
explicit "register" call from the worker.  When a worker connects,
``_on_member_added`` fetches its metadata by calling get_worker_info() on
that worker's service.
"""

import uuid
import asyncio
import logging
from pathlib import Path
from dataclasses import dataclass, asdict, field
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Dict

if TYPE_CHECKING:
    from daffi.aio import AsyncClient, AsyncService
    from daffi.transports import UnixTransport

import uvicorn
from fastapi import FastAPI, WebSocket, APIRouter
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.websockets import WebSocketDisconnect

from daffi._bindings import get_available_members
from daffi.utils.logger import get_daffi_logger
from daffi.utils import colors

from daffi_terminals._utils import ROUTER_SERVICE

logger = get_daffi_logger("router", colors.green)

ROUTER_ROOT = Path(__file__).parent
STOP_MARKER = None  # sentinel: put in queue to signal terminal session ended

# ─── Shared state (set by start_router / WebHandler lifespan) ────────────────

_conn = None                              # daffi AsyncClientConnection for TermRouter
_ws_queues: Dict[str, asyncio.Queue] = {}      # term_id → asyncio.Queue[bytes | None]
_workers: Dict[str, "Worker"] = {}       # display name → Worker currently shown
_worker_terminals: Dict[str, set] = {}   # worker service name → set of active term_ids
_member_services: Dict[str, set] = {}    # router member name → worker service names
_sessions: Dict[str, "_Session"] = {}    # worker service name → live session
_term_service: Dict[str, str] = {}       # term_id → worker service that owns the PTY
_join_seq = 0                            # connection order, newest display wins
# Initialised to an asyncio.Event in WebHandler._lifespan (needs a running loop).
# All setters (_on_member_added, _on_member_removed, _fetch_worker_info) run as
# async tasks on that same loop, so plain asyncio.Event.set() is always safe.
_worker_update_event: asyncio.Event


# ─── service methods exposed to worker nodes ─────────────────────────────────

async def send_terminal_output(term_id: str, data: bytes):
    """Receive a PTY output chunk from a worker and queue it for the browser.

    Runs as a coroutine on the event loop via AsyncTaskDispatcher, so
    put_nowait is safe to call directly without call_soon_threadsafe.
    """
    q = _ws_queues.get(term_id)
    if q is not None:
        q.put_nowait(data)


async def terminal_closed(term_id: str):
    """Worker signals that the PTY session has ended — unblock the WebSocket reader."""
    q = _ws_queues.get(term_id)
    if q is not None:
        q.put_nowait(STOP_MARKER)


# ─── Worker metadata ──────────────────────────────────────────────────────────

@dataclass
class Worker:
    host: str
    mac: str
    process_name: str
    id: str
    group: str = field(repr=False, default="")
    active: bool = field(repr=False, default=True)

    def serialize(self) -> dict:
        return asdict(self)


@dataclass
class _Session:
    """One connected worker process."""
    service: str
    member: str
    name: str
    seq: int
    worker: Worker


# ─── daffi member-lifecycle handlers (called from daffi's poller thread) ──────

def _active_service(name: str) -> str | None:
    """Service name of the newest live worker shown as *name*."""
    newest = None
    for session in _sessions.values():
        if session.name != name:
            continue
        if newest is None or session.seq > newest.seq:
            newest = session
    return None if newest is None else newest.service


def _show_worker(name: str) -> None:
    """Publish the newest live session for *name*, or mark the name inactive."""
    service = _active_service(name)
    if service is None:
        worker = _workers.get(name)
        if worker and worker.active:
            worker.active = False
            logger.info("Worker disconnected: %s", worker)
        return
    session = _sessions[service]
    previous = _workers.get(name)
    previous_live = previous is not None and any(
        s.worker.id == previous.id for s in _sessions.values()
    )
    if previous_live and previous.id != session.worker.id:
        logger.warning(
            "Duplicate worker name %r detected — previous session deactivated.", name
        )
    session.worker.active = True
    _workers[name] = session.worker
    logger.info("Worker connected: %s", session.worker)


def _close_service_terminals(service: str) -> None:
    """Unblock every browser session whose shell lived on *service*."""
    for term_id in list(_worker_terminals.pop(service, set())):
        _term_service.pop(term_id, None)
        q = _ws_queues.get(term_id)
        if q is not None:
            q.put_nowait(STOP_MARKER)


async def _fetch_worker_info(service: str, member: str, seq: int) -> None:
    """Fetch metadata for a freshly-connected worker service."""
    attempts = 3
    delay = 0.5
    for attempt in range(1, attempts + 1):
        try:
            logger.debug("get_worker_info(%r) attempt %d …", service, attempt)
            info = await _conn.rpc(service, timeout=5).get_worker_info()
            break
        except Exception as exc:
            if attempt == attempts:
                logger.error("Failed to fetch info from %r: %s", service, exc)
                return
            logger.debug(
                "get_worker_info(%r) failed (%s); retry %d/%d in %.1fs",
                service, exc, attempt, attempts, delay,
            )
            await asyncio.sleep(delay)
            delay *= 2

    name = info.get("name") or service
    worker = Worker(
        host=info["host"],
        mac=info["mac"],
        process_name=name,
        id=info["id"],
        group=info.get("group") or "",
        active=True,
    )
    # The member may have left while the call was in flight.
    if service not in _member_services.get(member, ()):
        return
    _sessions[service] = _Session(
        service=service, member=member, name=name, seq=seq, worker=worker
    )
    _show_worker(name)
    _worker_update_event.set()


def _worker_services(member: str) -> set[str]:
    """Service names of *member* that look like a terminal worker."""
    if _conn is None:
        return set()
    found = set()
    for entry in get_available_members(_conn.client._conn_num):
        if entry.get("name") != member:
            continue
        for method in entry.get("methods") or ():
            # A service name may contain dots; a method name does not.
            service, _, name = method.rpartition(".")
            if name == "get_worker_info" and service and service != ROUTER_SERVICE:
                found.add(service)
    return found


async def _discover_member(member: str, seq: int) -> None:
    """Wait until *member* advertises worker methods, then fetch each worker."""
    services = _worker_services(member)
    # The methods can arrive just after the join event.  A client member
    # never offers any, so the wait ends without a worker.
    for _ in range(6):
        if services:
            break
        await asyncio.sleep(0.2)
        services = _worker_services(member)
    if not services:
        return
    _member_services[member] = services
    logger.debug("member added: %s services=%s", member, sorted(services))
    for service in services:
        asyncio.create_task(
            _fetch_worker_info(service, member, seq), name=f"fetch-info-{service}"
        )


async def _on_member_added(member: str) -> None:
    """Called by daffi when a peer joins the network.

    Discovery runs in a task so this handler returns immediately.  The join
    sequence is taken now, before any retry, so the worker that connected
    last is the one shown when two share a display name.
    """
    global _join_seq
    _join_seq += 1
    asyncio.create_task(_discover_member(member, _join_seq), name=f"discover-{member}")


async def _on_member_removed(member: str) -> None:
    """Called by daffi when a peer leaves the network.

    Runs on the event loop — asyncio.Queue.put_nowait and asyncio.Event.set
    are safe to call directly without call_soon_threadsafe.
    """
    services = _member_services.pop(member, set())
    if not services:
        return
    logger.debug("member removed: %s services=%s", member, sorted(services))

    names = set()
    for service in services:
        session = _sessions.pop(service, None)
        if session is not None:
            names.add(session.name)
        # Signal every open terminal session for this worker to close now.
        # Without this, _pump_output blocks on queue.get() forever because
        # the dead worker will never send terminal_closed().
        _close_service_terminals(service)

    for name in names:
        _show_worker(name)

    _worker_update_event.set()


# ─── Pure-ASGI wrapper ────────────────────────────────────────────────────────
#
# Starlette's BaseHTTPMiddleware has a long-standing quirk
# (https://github.com/encode/starlette/issues/1438) that turns a client-side
# disconnection mid-request into an `asyncio.CancelledError` surfacing as a 500
# with a noisy traceback.  We don't use BaseHTTPMiddleware any more, but we
# still want to guard against the same pattern at the edge: if the browser
# closes a tab while /api/workers/.../facts is blocked in a slow RPC, the
# inner task gets cancelled and the error would otherwise be logged by
# uvicorn.  Swallowing `CancelledError` here keeps the router silent and
# stable when clients come and go.

class _CancelSafeASGI:
    """Wraps an ASGI app, dropping CancelledError from disconnected clients."""

    def __init__(self, app):
        self._app = app

    async def __call__(self, scope, receive, send):
        # DevTools source-map probes produce harmless 404 noise.  Answer them
        # with a cheap 204 before they reach the router.
        if scope["type"] == "http" and scope.get("path", "").endswith(".map"):
            await send({"type": "http.response.start", "status": 204, "headers": []})
            await send({"type": "http.response.body", "body": b""})
            return
        try:
            await self._app(scope, receive, send)
        except asyncio.CancelledError:
            # Client went away mid-request; uvicorn's request task will be
            # torn down cleanly.  Swallowing here prevents a spurious
            # "Exception in ASGI application" log entry.
            return
        except Exception:
            logger.exception("unhandled error in ASGI app")
            raise


# ─── FastAPI web handler ───────────────────────────────────────────────────────

class WebHandler:
    """Manages the browser-facing FastAPI application."""

    def __init__(
        self,
        web_host: str,
        web_port: int,
        ssl_cert: str | None = None,
        ssl_key:  str | None = None,
        daffi_client: "AsyncClient | None" = None,
        daffi_service: "AsyncService | None" = None,
        unix_transport: "UnixTransport | None" = None,
    ) -> None:
        self.web_host = web_host
        self.web_port = web_port
        self.ssl_cert = ssl_cert
        self.ssl_key  = ssl_key
        self._daffi_client = daffi_client
        self._daffi_service = daffi_service
        self._unix_transport = unix_transport
        self._director_sockets: Dict[int, WebSocket] = {}
        self._terminal_sockets: Dict[int, WebSocket] = {}
        self.app = _CancelSafeASGI(self._build_app())

    # ── app construction ──────────────────────────────────────────────────────

    def _build_app(self) -> FastAPI:
        app = FastAPI(lifespan=self._lifespan)

        static = StaticFiles(directory=ROUTER_ROOT / "static")
        app.mount("/static", static, name="static")

        api = APIRouter()
        api.add_api_route("/", self._index, methods=["GET"])
        api.add_api_route("/api/version", self._version, methods=["GET"])
        api.add_api_route("/api/workers/{worker_id}/facts", self._worker_facts, methods=["GET"])
        api.add_api_websocket_route("/director", self._director)
        api.add_api_websocket_route("/terminal", self._terminal)
        app.include_router(api)
        return app

    @asynccontextmanager
    async def _lifespan(self, *_):
        global _conn, _worker_update_event

        # asyncio.Event must be created with a running loop.  All setters
        # (_on_member_added, _on_member_removed, _fetch_worker_info) run as
        # async tasks on this same loop, so plain .set() is always safe.
        _worker_update_event = asyncio.Event()

        # Connect on the uvicorn event loop. The service answers workers;
        # the client calls them.
        await self._daffi_service.connect_to_router(
            self._unix_transport, workers=3, runtime="evented"
        )
        conn = await self._daffi_client.connect(
            self._unix_transport, runtime="evented"
        )
        _conn = conn

        observer = asyncio.create_task(self._worker_update_observer())
        yield

        # ── Shutdown sequence ────────────────────────────────────────────────
        # uvicorn will not force-close open WebSocket connections on shutdown;
        # it just waits for their ASGI handlers to return.  Proactively close
        # every open WebSocket and unblock every pending coroutine first.

        # Wake every _pump_output coroutine blocked on queue.get().
        for q in list(_ws_queues.values()):
            try:
                q.put_nowait(STOP_MARKER)
            except Exception:
                pass

        # Force-close every open director/terminal WebSocket.
        for sock in list(self._director_sockets.values()):
            try:
                await sock.close(code=1001)
            except Exception:
                pass
        for sock in list(self._terminal_sockets.values()):
            try:
                await sock.close(code=1001)
            except Exception:
                pass

        observer.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(observer), timeout=2.0)
        except (asyncio.CancelledError, asyncio.TimeoutError):
            pass

        await self._daffi_client.stop()
        await self._daffi_service.stop()

    # ── HTTP ──────────────────────────────────────────────────────────────────

    async def _index(self):
        return FileResponse(ROUTER_ROOT / "static" / "index.html", media_type="text/html")

    async def _version(self):
        try:
            from daffi_terminals.__about__ import __version__
            version = __version__
        except Exception:
            version = "1.0.0-debug"
        return {"version": version}

    async def _worker_facts(self, worker_id: str):
        """Fetch host facts live from the worker on demand (never cached).

        Awaits the async RPC directly — no executor thread needed.
        asyncio.wait_for cancels the RPC coroutine if the worker is slow,
        preventing a stalled node from blocking the router indefinitely.
        """
        worker = _workers.get(worker_id)
        service = _active_service(worker_id)
        if not worker or not worker.active or service is None:
            return {}
        rpc_timeout = 3
        try:
            facts = await asyncio.wait_for(
                _conn.rpc(service, timeout=rpc_timeout).get_host_facts(),
                timeout=rpc_timeout + 1,
            )
            return facts or {}
        except asyncio.TimeoutError:
            logger.debug("get_host_facts from %r timed out", worker_id)
            return {}
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.debug("get_host_facts from %r: %s", worker_id, exc)
            return {}

    # ── /director WebSocket ───────────────────────────────────────────────────

    async def _director(self, websocket: WebSocket):
        """
        Keeps the browser's worker-list sidebar up to date.
        Sends the full worker list on connect and on every change.
        Also handles 'delete_terminal' commands from the UI.
        """
        await websocket.accept()
        did = id(websocket)
        self._director_sockets[did] = websocket
        await websocket.send_json([w.serialize() for w in _workers.values()])
        try:
            async for data in websocket.iter_json():
                if data.get("command") == "delete_terminal":
                    _workers.pop(data.get("term_id"), None)
                    await self._broadcast_workers()
        except (WebSocketDisconnect, RuntimeError, asyncio.CancelledError):
            pass
        finally:
            self._director_sockets.pop(did, None)

    # ── /terminal WebSocket ───────────────────────────────────────────────────

    async def _terminal(self, websocket: WebSocket):
        """
        Bridges a browser xterm.js session to a worker PTY.

        Protocol (first byte of each WebSocket frame from browser):
          0x01 DATA   — keyboard input; rest of bytes sent to PTY
          0x02 RESIZE — "rows,cols" string; resize the PTY window
        """
        await websocket.accept()
        worker_id = websocket.query_params.get("worker_id")
        if not worker_id or worker_id not in _workers or not _workers[worker_id].active:
            logger.warning(
                "terminal ws rejected: worker_id=%r known=%s",
                worker_id, list(_workers.keys()),
            )
            await websocket.close(code=1008)
            return

        service = _active_service(worker_id)
        if service is None:
            await websocket.close(code=1008)
            return

        term_id = str(uuid.uuid4())
        queue: asyncio.Queue = asyncio.Queue()
        _ws_queues[term_id] = queue
        _worker_terminals.setdefault(service, set()).add(term_id)
        _term_service[term_id] = service
        tid = id(websocket)
        self._terminal_sockets[tid] = websocket

        # Tell the worker to start a PTY for this session.
        try:
            await _conn.rpc(service, timeout=10).start_terminal(term_id)
        except Exception as exc:
            logger.error("start_terminal on %r failed: %s", worker_id, exc)
            _ws_queues.pop(term_id, None)
            _worker_terminals.get(service, set()).discard(term_id)
            _term_service.pop(term_id, None)
            await websocket.close()
            return

        # Pump PTY output (enqueued by send_terminal_output callback) → browser.
        #
        # Using asyncio.Queue + await queue.get() means this coroutine
        # suspends (not a thread) while waiting for data — zero thread-pool
        # slots consumed per idle terminal.
        async def _pump_output():
            while True:
                data = await queue.get()
                if data is STOP_MARKER:
                    break
                try:
                    await websocket.send_bytes(data)
                except Exception:
                    break
            try:
                await websocket.close()
            except Exception:
                pass

        output_task = asyncio.create_task(_pump_output())

        # Relay browser keyboard/resize input → worker.
        try:
            async for payload in websocket.iter_bytes():
                if not payload:
                    continue
                cmd, body = payload[0], payload[1:]
                if cmd == 0x01:  # DATA
                    await _conn.rpc_nowait(service).receive_terminal_input(
                        term_id, body
                    )
                elif cmd == 0x02:  # RESIZE
                    try:
                        rows, cols = map(int, body.decode().split(","))
                        await _conn.rpc_nowait(service).resize_terminal(
                            term_id, rows, cols
                        )
                    except (ValueError, UnicodeDecodeError):
                        pass
        except (WebSocketDisconnect, RuntimeError, asyncio.CancelledError):
            pass
        finally:
            try:
                queue.put_nowait(STOP_MARKER)
            except Exception:
                pass
            output_task.cancel()
            _ws_queues.pop(term_id, None)
            _worker_terminals.get(service, set()).discard(term_id)
            _term_service.pop(term_id, None)
            self._terminal_sockets.pop(tid, None)
            try:
                await _conn.rpc_nowait(service).stop_terminal(term_id)
            except Exception:
                pass

    # ── worker list broadcast ─────────────────────────────────────────────────

    async def _broadcast_workers(self):
        """Push the current worker list to every open director socket."""
        data = [w.serialize() for w in _workers.values()]
        for sock in list(self._director_sockets.values()):
            try:
                await sock.send_json(data)
            except Exception:
                pass

    async def _worker_update_observer(self):
        """
        Await _worker_update_event (an asyncio.Event set by async member
        handlers and callbacks), then broadcast the updated worker list.
        Runs until cancelled by the lifespan shutdown sequence.
        """
        try:
            while True:
                await _worker_update_event.wait()
                _worker_update_event.clear()
                await self._broadcast_workers()
        except asyncio.CancelledError:
            pass

    # ── entry point ───────────────────────────────────────────────────────────

    def run(self):
        kwargs = dict(host=self.web_host, port=self.web_port)
        if self.ssl_cert and self.ssl_key:
            kwargs["ssl_certfile"] = self.ssl_cert
            kwargs["ssl_keyfile"]  = self.ssl_key
        uvicorn.run(self.app, **kwargs)
