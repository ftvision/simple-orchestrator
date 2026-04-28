"""
orchestratord.py — the daemon.

Startup sequence:
  1. Bind a Unix domain socket at SOCKET_PATH.
  2. Serve HTTP requests on that socket (one thread per connection).
  3. Run a background reaper thread that notices process exits.
  4. Handle SIGINT/SIGTERM for graceful shutdown.

Phase 2 adds: Container dataclass, in-memory registry, ThreadingMixIn,
process lifecycle endpoints (create/run/start/stop/rm), list/inspect,
and the reaper thread.

Phase 3 adds: per-container log reader thread, GET /containers/{id}/logs,
chunked-transfer follow mode (?follow=1).

Phase 4 adds: HTTP upgrade (101) for attach and exec, bidirectional raw
socket stream, per-container attach subscriber queues.

Phase 5 adds: graceful shutdown (SIGTERM all running containers, wait,
SIGKILL stragglers), --socket PATH flag.
"""

import json
import os
import queue
import signal
import socket
import socketserver
import subprocess
import sys
import threading
import time
import urllib.parse
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from http.server import BaseHTTPRequestHandler

from shared import SOCKET_PATH, State, generate_id


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class Container:
    """
    One managed process — our equivalent of a Docker container.

    `proc` is runtime-only (a live Popen handle) and is never sent over the
    wire.  `stdout_log`, `log_cond`, and `log_closed` are also runtime-only;
    they exist to support the logs endpoint and are excluded from to_dict().
    """
    id:         str
    name:       str
    cmd:        list[str]
    state:      State
    created_at: datetime
    pid:        int | None               = None
    proc:       subprocess.Popen | None  = None   # never serialized
    started_at: datetime | None          = None
    exited_at:  datetime | None          = None
    exit_code:  int | None               = None

    # Phase 3: log capture.  All three fields are always accessed while
    # holding log_cond to keep reads and writes consistent.
    # deque(maxlen=1000) evicts the oldest line when full — bounded memory regardless
    # of how much output the process produces.
    stdout_log: deque               = field(default_factory=lambda: deque(maxlen=1000))
    log_cond:   threading.Condition = field(default_factory=threading.Condition)
    log_closed: bool                = False   # True once stdout pipe reaches EOF

    # Working directory captured at launch time so exec can run in the same dir.
    cwd: str | None = None

    # Phase 4: attach subscribers.  Each attached client gets one Queue[str|None].
    # _log_reader fans output into every queue; None is the EOF sentinel.
    # Protected by log_cond (same lock as the other log fields).
    _attach_subs: list = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "id":         self.id,
            "name":       self.name,
            "cmd":        self.cmd,
            "state":      self.state.value,
            "pid":        self.pid,
            "cwd":        self.cwd,
            "created_at": self.created_at.isoformat(),
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "exited_at":  self.exited_at.isoformat()  if self.exited_at  else None,
            "exit_code":  self.exit_code,
            "log_lines":  len(self.stdout_log),
        }


# ---------------------------------------------------------------------------
# Log capture (Phase 3)
# ---------------------------------------------------------------------------

def _log_reader(c: Container, proc: subprocess.Popen):
    """
    Drain the process's stdout/stderr pipe into c.stdout_log.

    Runs in its own daemon thread per container.  Blocks on proc.stdout
    (a plain file-read loop) until the pipe closes — which happens when
    the process exits and all buffered data has been read.

    Notifies c.log_cond on every new line so that follow handlers can
    wake up immediately instead of polling.  The finally block sets
    c.log_closed = True and does one last notify so follow handlers know
    the stream is over and can close the connection.
    """
    try:
        for raw in proc.stdout:
            line = raw.decode(errors="replace").rstrip("\n")
            with c.log_cond:
                c.stdout_log.append(line)
                c.log_cond.notify_all()
                for q in c._attach_subs:   # fan out to any attached clients
                    q.put(line)
    finally:
        with c.log_cond:
            c.log_closed = True
            c.log_cond.notify_all()
            for q in c._attach_subs:       # signal EOF to attached clients
                q.put(None)


def _launch(c: Container):
    """
    Fork the managed process and wire up log capture.

    stdout and stderr are merged onto a single PIPE (stderr=STDOUT) so the
    log reader sees interleaved output in the order the process wrote it —
    matching Docker's default `docker logs` behaviour.

    Must be called while the registry lock is held.  fork() + exec() is
    O(μs) due to copy-on-write, so the hold time is negligible.
    """
    c.cwd = os.getcwd()
    proc = subprocess.Popen(
        c.cmd,
        stdin=subprocess.PIPE,      # writable so attach can forward client input
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,   # merge stderr into stdout
        start_new_session=True,     # new process group so killpg reaches all descendants
    )
    c.proc        = proc
    c.pid         = proc.pid
    c.state       = State.RUNNING
    c.started_at  = datetime.now()
    c.exit_code   = None
    c.exited_at   = None
    c.log_closed  = False   # reset on restart so follow handlers don't exit early

    reader = threading.Thread(target=_log_reader, args=(c, proc), daemon=True)
    reader.start()


# ---------------------------------------------------------------------------
# Unix socket HTTP server
# ---------------------------------------------------------------------------

class UnixStreamServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    """
    TCPServer rewired to AF_UNIX with one thread per accepted connection.

    ThreadingMixIn is critical for Phase 4 (attach): a long-running attach
    stream on one connection must not block ps/stop/etc on other connections.
    Without it, serve_forever() handles one connection at a time.

    daemon_threads = True: worker threads must not prevent sys.exit() in the
    shutdown handler from actually terminating the process.
    """

    address_family      = socket.AF_UNIX
    allow_reuse_address = True   # SO_REUSEADDR is a no-op on AF_UNIX but harmless
    daemon_threads      = True

    def __init__(self, *args, **kwargs):
        # Initialise the registry *before* super().__init__ because super()
        # calls server_bind() + server_activate(), making the socket live.
        # A client theoretically connecting before __init__ returns would see
        # an AttributeError if containers/lock didn't exist yet.
        self.containers: dict[str, Container] = {}
        self.lock = threading.Lock()
        super().__init__(*args, **kwargs)

    def server_bind(self):
        # A stale socket file from a crashed previous run causes bind() to
        # fail with EADDRINUSE.  Remove it first.
        try:
            os.unlink(self.server_address)
        except FileNotFoundError:
            pass
        super().server_bind()


# ---------------------------------------------------------------------------
# HTTP request handler
# ---------------------------------------------------------------------------

class OrchestratorHandler(BaseHTTPRequestHandler):
    """
    Routes one HTTP request to the right handler method.

    Instantiation IS handling — BaseHTTPRequestHandler calls handle() in
    __init__, which calls do_GET / do_POST / do_DELETE.  State shared across
    requests lives on self.server, not on self.

    Lock discipline: acquire self.server.lock only while touching the registry.
    Never hold it while doing socket I/O — compute the response under the lock,
    store it in a local variable, release, then call self._json().

    Exceptions to the tuple pattern: _stop (releases lock during SIGTERM wait)
    and _logs (manages its own streaming response).
    """

    # ------------------------------------------------------------------
    # HTTP verb dispatchers
    # ------------------------------------------------------------------

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path   = parsed.path
        parts  = path.strip("/").split("/")
        qs     = urllib.parse.parse_qs(parsed.query)

        if parts == ["ping"]:
            status, result = 200, {"status": "ok"}

        elif parts == ["containers"]:
            status, result = self._list(show_all="all" in qs)

        elif len(parts) == 2 and parts[0] == "containers":
            status, result = self._inspect(parts[1])

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "logs":
            # _logs manages its own response (snapshot JSON or chunked stream)
            self._logs(parts[1], follow="follow" in qs)
            return

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "attach":
            # _attach manages its own response (HTTP upgrade + raw stream)
            self._attach(parts[1])
            return

        else:
            status, result = 404, {"error": f"no route for GET {self.path}"}

        self._json(status, result)

    def do_POST(self):
        path  = urllib.parse.urlparse(self.path).path
        parts = path.strip("/").split("/")

        if parts == ["containers", "create"]:
            status, result = self._create()

        elif parts == ["containers", "run"]:
            status, result = self._run()

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "start":
            status, result = self._start(parts[1])

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "stop":
            # stop manages its own response because it releases the lock mid-flight
            self._stop(parts[1])
            return

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "pause":
            status, result = self._pause(parts[1])

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "unpause":
            status, result = self._unpause(parts[1])

        elif len(parts) == 3 and parts[0] == "containers" and parts[2] == "exec":
            # _exec manages its own response (HTTP upgrade + raw stream)
            self._exec(parts[1])
            return

        else:
            status, result = 404, {"error": f"no route for POST {self.path}"}

        self._json(status, result)

    def do_DELETE(self):
        path  = urllib.parse.urlparse(self.path).path
        parts = path.strip("/").split("/")

        if len(parts) == 2 and parts[0] == "containers":
            status, result = self._rm(parts[1])
        else:
            status, result = 404, {"error": f"no route for DELETE {self.path}"}

        self._json(status, result)

    # ------------------------------------------------------------------
    # Route handlers — return (status_code, body) to the dispatcher
    # ------------------------------------------------------------------

    def _list(self, show_all: bool = False) -> tuple[int, list]:
        """GET /containers[?all=1] — snapshot of containers.

        Default (show_all=False) mirrors `docker ps`: only RUNNING and PAUSED
        containers are returned.  Pass ?all=1 to see CREATED and EXITED too.
        """
        active = {State.RUNNING, State.PAUSED}
        with self.server.lock:
            result = [
                c.to_dict() for c in self.server.containers.values()
                if show_all or c.state in active
            ]
        return 200, result

    def _inspect(self, id_or_name: str) -> tuple[int, dict]:
        """GET /containers/{id} — full detail for one container."""
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return 404, {"error": f"not found: {id_or_name}"}
            return 200, c.to_dict()

    def _create(self) -> tuple[int, dict]:
        """POST /containers/create — allocate a container without starting it."""
        body = self._read_json()
        name = body.get("name", "").strip()
        cmd  = body.get("cmd",  [])

        if not name: return 400, {"error": "'name' is required"}
        if not cmd:  return 400, {"error": "'cmd' is required (list of strings)"}

        with self.server.lock:
            if any(c.name == name for c in self.server.containers.values()):
                return 409, {"error": f"name '{name}' already in use"}

            c = Container(
                id=generate_id(), name=name, cmd=cmd,
                state=State.CREATED, created_at=datetime.now(),
            )
            self.server.containers[c.id] = c
            return 201, c.to_dict()

    def _run(self) -> tuple[int, dict]:
        """POST /containers/run — create + start in one round-trip."""
        body = self._read_json()
        name = body.get("name", "").strip()
        cmd  = body.get("cmd",  [])

        if not name: return 400, {"error": "'name' is required"}
        if not cmd:  return 400, {"error": "'cmd' is required (list of strings)"}

        with self.server.lock:
            if any(c.name == name for c in self.server.containers.values()):
                return 409, {"error": f"name '{name}' already in use"}

            c = Container(
                id=generate_id(), name=name, cmd=cmd,
                state=State.CREATED, created_at=datetime.now(),
            )
            self.server.containers[c.id] = c
            _launch(c)   # sets state=RUNNING, starts log reader thread
            return 201, c.to_dict()

    def _start(self, id_or_name: str) -> tuple[int, dict]:
        """POST /containers/{id}/start — fork the process for a CREATED/EXITED container."""
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return 404, {"error": f"not found: {id_or_name}"}
            if c.state not in (State.CREATED, State.EXITED):
                return 409, {"error": f"cannot start: container is {c.state.value}"}

            _launch(c)   # sets state=RUNNING, starts log reader thread
            return 200, c.to_dict()

    def _stop(self, id_or_name: str):
        """
        POST /containers/{id}/stop — SIGTERM, wait up to 5 s, then SIGKILL.

        Sends its own response instead of returning a tuple because it must
        release the lock during the wait.  Holding the lock for 5 s would
        block every other concurrent request (ps, inspect, run, etc.).

        The pattern mirrors Docker: SIGTERM gives the process a chance to
        flush state / close connections; SIGKILL is the hard backstop.
        """
        # Step 1: validate state and grab the proc handle, then release lock.
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return self._json(404, {"error": f"not found: {id_or_name}"})
            if c.state not in (State.RUNNING, State.PAUSED):
                return self._json(409, {"error": f"container is {c.state.value}, not stoppable"})
            was_paused = c.state == State.PAUSED
            proc = c.proc  # safe to use after lock release — proc itself is thread-safe

        # Step 2: send signal and wait *outside* the lock.
        if was_paused:
            # A SIGSTOP'd process won't receive SIGTERM — it's frozen.  Send
            # SIGCONT first to unfreeze it so the normal termination flow works.
            try:
                os.killpg(proc.pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        try:
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=5.0)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(proc.pid, signal.SIGKILL)  # process ignored SIGTERM
            except ProcessLookupError:
                pass
            proc.wait()   # reap the leader to avoid zombie

        # Step 3: update state.  The reaper may have already transitioned to
        # EXITED if the process died between our terminate() call and wait().
        # Setting EXITED again is idempotent and safe.
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return self._json(404, {"error": "container disappeared during stop"})
            c.state     = State.EXITED
            c.exit_code = proc.returncode
            c.exited_at = datetime.now()
            c.pid       = None
            snapshot = c.to_dict()

        self._json(200, snapshot)

    def _rm(self, id_or_name: str) -> tuple[int, dict]:
        """DELETE /containers/{id} — remove a stopped container from the registry."""
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return 404, {"error": f"not found: {id_or_name}"}
            if c.state in (State.RUNNING, State.PAUSED):
                return 409, {"error": "stop the container before removing it"}
            del self.server.containers[c.id]
            return 200, c.to_dict()

    def _pause(self, id_or_name: str) -> tuple[int, dict]:
        """POST /containers/{id}/pause — freeze the process with SIGSTOP."""
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return 404, {"error": f"not found: {id_or_name}"}
            if c.state != State.RUNNING:
                return 409, {"error": f"cannot pause: container is {c.state.value}"}

            # SIGSTOP cannot be caught or ignored.  killpg sends it to the whole
            # process group (set up by start_new_session=True in _launch) so
            # child processes spawned by the container are frozen too.
            os.killpg(c.pid, signal.SIGSTOP)
            c.state = State.PAUSED
            return 200, c.to_dict()

    def _unpause(self, id_or_name: str) -> tuple[int, dict]:
        """POST /containers/{id}/unpause — resume a paused process with SIGCONT."""
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return 404, {"error": f"not found: {id_or_name}"}
            if c.state != State.PAUSED:
                return 409, {"error": f"cannot unpause: container is {c.state.value}"}

            os.killpg(c.pid, signal.SIGCONT)
            c.state = State.RUNNING
            return 200, c.to_dict()

    def _logs(self, id_or_name: str, follow: bool):
        """
        GET /containers/{id}/logs[?follow=1]

        Without ?follow: returns a JSON snapshot {"lines": [...], "count": N}.
        With ?follow=1: streams lines in real time using HTTP chunked transfer
        encoding, one chunk per line.  The connection stays open until the
        process exits (stdout pipe closes) or the client disconnects.

        Why chunked and not Content-Length?  We don't know the total size
        in advance when following.  Chunked encoding lets us send each line
        the moment it arrives without buffering the whole output first.
        """
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return self._json(404, {"error": f"not found: {id_or_name}"})

        if not follow:
            with c.log_cond:
                lines = list(c.stdout_log)
            self._json(200, {"lines": lines, "count": len(lines)})
            return

        # --- follow mode ---
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        # Chunked encoding: no Content-Length; terminal "0\r\n\r\n" signals EOF.
        # http.client on the CLI side decodes chunked framing transparently,
        # so resp.readline() returns plain text lines without the hex sizes.
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        sent = 0
        try:
            while True:
                with c.log_cond:
                    # Block until there are unsent lines or stdout has closed.
                    # Timeout of 5 s is a safety net: if log_closed was set
                    # between the predicate check and wait(), we catch it next
                    # iteration at the latest.
                    c.log_cond.wait_for(
                        lambda: len(c.stdout_log) > sent or c.log_closed,
                        timeout=5.0,
                    )
                    # Read new lines and the done flag atomically while holding
                    # log_cond, so we can't race with the log reader thread.
                    new_lines = list(c.stdout_log)[sent:]
                    is_done   = c.log_closed

                for line in new_lines:
                    payload = (line + "\n").encode()
                    # Chunked frame: "{hex_len}\r\n{data}\r\n"
                    self.wfile.write(f"{len(payload):x}\r\n".encode() + payload + b"\r\n")
                self.wfile.flush()
                sent += len(new_lines)

                if is_done:
                    break

        except (BrokenPipeError, ConnectionResetError):
            return  # client disconnected (normal: Ctrl-C on `logs -f`)

        # Terminal chunk tells the HTTP client the response is complete.
        try:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _attach(self, id_or_name: str):
        """
        GET /containers/{id}/attach — HTTP upgrade to bidirectional raw stream.

        After the 101 handshake the socket carries two independent byte streams:
          client → daemon → proc.stdin   (keystrokes / input)
          proc.stdout → daemon → client  (output, via the attach-subscriber queue)

        Output goes through the _attach_subs queue rather than reading
        proc.stdout directly, so this handler never races with _log_reader
        (they both hold log_cond while touching the queue list).

        The input direction runs in its own daemon thread so both directions
        can proceed concurrently without blocking each other.
        """
        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return self._json(404, {"error": f"not found: {id_or_name}"})
            if c.state != State.RUNNING:
                return self._json(409, {"error": f"container is {c.state.value}, not running"})

        # Tell BaseHTTPRequestHandler.handle() not to read another request
        # from this socket after we return — the connection is no longer HTTP.
        self.close_connection = True

        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "tcp")
        self.send_header("Connection", "Upgrade")
        self.end_headers()
        self.wfile.flush()

        sock = self.connection
        sub  = queue.Queue()

        # Register subscriber.  log_cond protects _attach_subs (same lock
        # used by _log_reader when it writes to the queues).
        with c.log_cond:
            c._attach_subs.append(sub)

        def forward_input():
            """Relay raw bytes from the client socket into the container's stdin."""
            try:
                while True:
                    data = sock.recv(4096)
                    if not data:
                        break
                    if c.proc and c.proc.stdin:
                        c.proc.stdin.write(data)
                        c.proc.stdin.flush()
            except OSError:
                pass
            finally:
                # Wake the output loop so it can exit even if the process
                # is still running (client disconnected intentionally).
                sub.put(None)

        threading.Thread(target=forward_input, daemon=True).start()

        try:
            while True:
                try:
                    item = sub.get(timeout=1.0)
                except queue.Empty:
                    # No output for 1 s.  Loop and wait again, unless the
                    # process has already exited and nothing more will arrive.
                    if c.log_closed:
                        break
                    continue

                if item is None:   # sentinel: process exited or client closed
                    break

                try:
                    sock.sendall((item + "\n").encode())
                except (BrokenPipeError, ConnectionResetError):
                    break
        finally:
            with c.log_cond:
                try:
                    c._attach_subs.remove(sub)
                except ValueError:
                    pass

    def _exec(self, id_or_name: str):
        """
        POST /containers/{id}/exec — spawn a new process and stream its I/O.

        Unlike attach, exec starts a fresh process (not the container's main
        process).  It reads stdout directly from the exec'd process's PIPE
        rather than going through _attach_subs, because this process isn't
        tracked in the registry and has no log reader thread of its own.

        The exec'd process is killed when the client disconnects.
        """
        body = self._read_json()
        cmd  = body.get("cmd", [])
        if not cmd:
            return self._json(400, {"error": "'cmd' is required"})

        with self.server.lock:
            c = self._resolve(id_or_name)
            if c is None:
                return self._json(404, {"error": f"not found: {id_or_name}"})
            if c.state != State.RUNNING:
                return self._json(409, {"error": f"container is {c.state.value}, not running"})
            container_cwd = c.cwd  # snapshot before releasing the lock

        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                cwd=container_cwd,        # run in the same directory as the container
                start_new_session=True,   # own process group so signals don't bleed
            )
        except FileNotFoundError:
            return self._json(404, {"error": f"executable not found: {cmd[0]}"})

        self.close_connection = True

        self.send_response(101, "Switching Protocols")
        self.send_header("Upgrade", "tcp")
        self.send_header("Connection", "Upgrade")
        self.end_headers()
        self.wfile.flush()

        sock = self.connection

        def forward_input():
            """Relay raw bytes from the client socket into the exec'd stdin."""
            try:
                while True:
                    data = sock.recv(4096)
                    if not data:
                        break
                    proc.stdin.write(data)
                    proc.stdin.flush()
            except OSError:
                pass
            finally:
                try:
                    proc.stdin.close()   # send EOF to the exec'd process
                except OSError:
                    pass

        threading.Thread(target=forward_input, daemon=True).start()

        # Read the exec'd process's stdout and relay it to the client.
        # Unlike attach, we read the PIPE directly — no log buffer needed
        # because exec sessions are ephemeral.
        try:
            for raw in proc.stdout:
                sock.sendall(raw)
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    # ------------------------------------------------------------------
    # Shared utilities
    # ------------------------------------------------------------------

    def _resolve(self, id_or_name: str) -> Container | None:
        """
        Look up a container by full ID, ID prefix, or exact name.
        Must be called with self.server.lock already held.

        Prefix matching (e.g. "abc12" finding "abc123def456") mirrors Docker's
        short-ID UX so the user doesn't have to type 12 chars every time.
        """
        containers = self.server.containers

        if id_or_name in containers:
            return containers[id_or_name]

        prefix = [c for cid, c in containers.items() if cid.startswith(id_or_name)]
        if len(prefix) == 1:
            return prefix[0]

        named = [c for c in containers.values() if c.name == id_or_name]
        if len(named) == 1:
            return named[0]

        return None

    def _json(self, status: int, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _read_json(self) -> dict:
        length = int(self.headers.get("Content-Length", 0))
        if length == 0:
            return {}
        return json.loads(self.rfile.read(length))

    def log_message(self, fmt, *args):
        # The default implementation calls self.address_string() which tries
        # reverse-DNS on client_address.  AF_UNIX sets client_address = ""
        # which crashes getnameinfo().  Print a simpler line instead.
        print(f"[daemon] {fmt % args}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Reaper thread
# ---------------------------------------------------------------------------

def _run_reaper(server: UnixStreamServer):
    """
    Background thread: transition RUNNING containers to EXITED when their
    process exits without an explicit `stop` call.

    This is the equivalent of containerd-shim: it sits between the process
    and PID 1 of the host, waits for exit, and records the exit code so that
    `inspect` / `ps` reflect the real state even if no one called `stop`.

    Poll interval is 0.5 s — imperceptible latency for a demo; lower burns
    more CPU, higher makes `ps` lag after a process exits naturally.

    Note: the log reader thread captures stdout independently.  The reaper
    only updates the state machine; it does not need to know about logs.
    """
    while True:
        time.sleep(0.5)
        with server.lock:
            for c in server.containers.values():
                if c.state == State.RUNNING and c.proc is not None:
                    rc = c.proc.poll()  # non-blocking; None means still alive
                    if rc is not None:
                        c.state     = State.EXITED
                        c.exit_code = rc
                        c.exited_at = datetime.now()
                        c.pid       = None


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------

def _stop_all_containers(server: UnixStreamServer, timeout: float = 5.0):
    """
    SIGTERM every RUNNING/PAUSED container, wait up to `timeout` seconds for
    them all to exit, then SIGKILL any still alive.

    Called from the shutdown handler — mirrors what `docker stop` does to
    each container when the Docker daemon is asked to shut down cleanly.

    PAUSED containers get SIGCONT first so they can actually receive SIGTERM
    (a frozen process queues signals but doesn't act on them).
    """
    with server.lock:
        # Collect (container, proc) pairs for every active container.
        # We snapshot them here so we can release the lock before the slow wait.
        active = [
            (c, c.proc)
            for c in server.containers.values()
            if c.state in (State.RUNNING, State.PAUSED) and c.proc is not None
        ]

    if not active:
        return

    print(f"[daemon] stopping {len(active)} container(s)...", file=sys.stderr)

    # Phase 1: send SIGTERM to process groups (unfreeze paused containers first)
    for c, proc in active:
        try:
            if c.state == State.PAUSED:
                os.killpg(proc.pid, signal.SIGCONT)
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass   # already gone — race with natural exit

    # Phase 2: wait up to `timeout` seconds for all to exit
    deadline = time.monotonic() + timeout
    for c, proc in active:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            proc.wait(timeout=remaining)
        except subprocess.TimeoutExpired:
            pass

    # Phase 3: SIGKILL any still alive
    for c, proc in active:
        if proc.poll() is None:
            print(f"[daemon] killing {c.id[:12]} ({c.name}) — did not stop in time",
                  file=sys.stderr)
            try:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
            except ProcessLookupError:
                pass


def _make_shutdown_handler(server: UnixStreamServer, socket_path: str):
    """Closure so the signal handler can reference the server and socket path."""
    def handler(*_):
        print("\n[daemon] shutting down...", file=sys.stderr)
        _stop_all_containers(server)
        server.server_close()
        try:
            os.unlink(socket_path)
        except FileNotFoundError:
            pass
        sys.exit(0)

    return handler


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    import argparse
    parser = argparse.ArgumentParser(prog="orchestratord",
                                     description="Simple process orchestrator daemon.")
    parser.add_argument("--socket", default=SOCKET_PATH, metavar="PATH",
                        help=f"Unix socket path to bind (default: {SOCKET_PATH})")
    args = parser.parse_args()

    socket_path = args.socket

    server = UnixStreamServer(socket_path, OrchestratorHandler)

    signal.signal(signal.SIGINT,  _make_shutdown_handler(server, socket_path))
    signal.signal(signal.SIGTERM, _make_shutdown_handler(server, socket_path))

    # daemon=True: reaper must not keep the process alive after sys.exit()
    reaper = threading.Thread(target=_run_reaper, args=(server,), daemon=True)
    reaper.start()

    print(f"[daemon] listening on {socket_path}", file=sys.stderr)
    server.serve_forever()


if __name__ == "__main__":
    main()
