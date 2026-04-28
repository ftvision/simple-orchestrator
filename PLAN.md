# Simple Unix Socket Orchestrator — Plan

Mimic Docker's architecture: a daemon that manages processes, a CLI that talks to it
over a Unix socket via HTTP. No containers — just OS processes — but the same
wire protocol and state machine.

---

## Architecture

```
orchestrate (CLI)
      │  HTTP over /tmp/orchestrator.sock
      ▼
orchestratord (daemon)
      │  subprocess.Popen / os.kill / pty
      ▼
managed processes (your "containers")
```

Two binaries, one shared socket path. The daemon is the source of truth;
the CLI is stateless and just formats requests/responses.

---

## File Layout

```
simple-orchestrator/
├── orchestratord.py     # daemon: socket + HTTP server + process manager
├── orchestrate.py       # CLI: sends HTTP requests to daemon
└── shared.py            # constants (socket path, state enum, helpers)
```

---

## The Daemon (`orchestratord.py`)

### Startup sequence

1. Create a `socket(AF_UNIX, SOCK_STREAM)`
2. `bind()` to `/tmp/orchestrator.sock` — remove stale socket file first
3. `listen()` — enter accept loop
4. Each accepted connection → hand off to HTTP handler (one thread per connection)
5. Register `SIGTERM`/`SIGINT` handler → graceful shutdown (stop all processes, remove socket)

### HTTP server approach

Use Python's `http.server.BaseHTTPRequestHandler` mounted on a
`socketserver.UnixStreamServer` (subclass `TCPServer` with `address_family = AF_UNIX`).
No external dependencies.

### Process registry

In-memory dict, keyed by container ID (short UUID):

```python
containers: dict[str, Container] = {}

@dataclass
class Container:
    id: str          # 12-char hex
    name: str
    cmd: list[str]
    state: State
    pid: int | None
    proc: Popen | None
    stdout_log: list[str]   # ring buffer, last 1000 lines
    created_at: datetime
    started_at: datetime | None
    exited_at: datetime | None
    exit_code: int | None
```

### State machine

```
CREATED → RUNNING → EXITED
              ↑         │
              └─(start)─┘   (restart a stopped process)

RUNNING → PAUSED → RUNNING   (SIGSTOP / SIGCONT)
RUNNING → EXITED             (process dies naturally, or docker stop)
```

Transition rules:
- `create` → CREATED (Popen not called yet)
- `start`  → CREATED/EXITED → RUNNING (calls Popen)
- `stop`   → RUNNING → sends SIGTERM, wait 5s, SIGKILL → EXITED
- `pause`  → RUNNING → SIGSTOP → PAUSED
- `unpause`→ PAUSED  → SIGCONT → RUNNING
- `rm`     → EXITED  → removed from registry (error if RUNNING)

A background reaper thread calls `proc.poll()` every 0.5s on all RUNNING
containers and transitions them to EXITED when the process dies.

### Log capture

Redirect `stdout`/`stderr` to `subprocess.PIPE`. A per-container reader thread
pumps lines into `stdout_log` ring buffer. This is what `logs` reads.

---

## API Endpoints

All request/response bodies are JSON. Errors return `{"error": "message"}`.

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/containers/create` | Create (no start). Body: `{name, cmd[]}` |
| `POST` | `/containers/{id}/start` | Start a CREATED or EXITED container |
| `POST` | `/containers/{id}/stop` | SIGTERM → wait → SIGKILL |
| `POST` | `/containers/{id}/pause` | SIGSTOP |
| `POST` | `/containers/{id}/unpause` | SIGCONT |
| `DELETE` | `/containers/{id}` | Remove (must be EXITED) |
| `GET` | `/containers` | List all containers + state |
| `GET` | `/containers/{id}` | Inspect one container |
| `GET` | `/containers/{id}/logs` | Return buffered log lines |
| `POST` | `/containers/{id}/exec` | Run a new command inside container's cwd/env. Body: `{cmd[]}` |
| `GET` | `/containers/{id}/attach` | Upgrade to raw stream (stdin→proc, proc stdout→client) |
| `GET` | `/ping` | Health check, returns `{"status": "ok"}` |

### `run` shortcut

`POST /containers/run` = create + start in one call. CLI `run` maps here.

---

## The Attach Endpoint (HTTP Upgrade)

This is the interesting one. Mimics Docker's `101 Switching Protocols`.

**Server side:**
1. Detect `Upgrade: tcp` header on the attach request
2. Reply `HTTP/1.1 101 Switching Protocols\r\n\r\n`
3. Grab the raw socket from the HTTP handler (`self.connection`)
4. Spawn two threads:
   - Thread A: read from raw socket → write to `proc.stdin`
   - Thread B: read from `proc.stdout` → write to raw socket
5. Block until process exits or client disconnects

**Client side:**
1. Send the HTTP request with `Upgrade: tcp`
2. Read until `\r\n\r\n` (end of HTTP headers)
3. Switch to raw mode: pump `sys.stdin` → socket, socket → `sys.stdout`
4. On `Ctrl-C` / EOF → close socket

**Exec** works similarly but spawns a new `Popen` inside the same working
directory with the same environment instead of reusing the existing process's stdio.

---

## The CLI (`orchestrate.py`)

Thin wrapper. Each subcommand builds an HTTP request, sends it over the Unix
socket, and pretty-prints the response.

```
orchestrate ps                    # GET /containers
orchestrate run <name> -- <cmd>   # POST /containers/run
orchestrate create <name> -- <cmd># POST /containers/create
orchestrate start <id|name>       # POST /containers/{id}/start
orchestrate stop <id|name>        # POST /containers/{id}/stop
orchestrate pause <id|name>       # POST /containers/{id}/pause
orchestrate unpause <id|name>     # POST /containers/{id}/unpause
orchestrate rm <id|name>          # DELETE /containers/{id}
orchestrate inspect <id|name>     # GET /containers/{id}
orchestrate logs [-f] <id|name>   # GET /containers/{id}/logs
orchestrate exec <id|name> -- <cmd> # POST /containers/{id}/exec
orchestrate attach <id|name>      # GET /containers/{id}/attach  (upgrade)
orchestrate ping                  # GET /ping
```

Use Python's `socket` + `http.client.HTTPConnection` with
`HTTPConnection.set_tunnel` removed — instead subclass to use a Unix socket.
This keeps zero external dependencies.

For `attach`: after the 101 response, use `select.select()` on
`[sys.stdin, sock]` to multiplex raw I/O without threads.

---

## Implementation Phases

### Phase 1 — Skeleton (daemon up, ping works)
- [ ] `shared.py`: socket path constant, ID generator
- [ ] `orchestratord.py`: `UnixHTTPServer`, `GET /ping`
- [ ] `orchestrate.py`: `ping` command

### Phase 2 — Process lifecycle ✓
- [x] `Container` dataclass + state enum
- [x] `create`, `start`, `stop`, `rm` endpoints
- [x] Reaper thread
- [x] `ps`, `inspect`, `run` commands

### Phase 3 — Logs ✓
- [x] Per-container log reader thread
- [x] `GET /containers/{id}/logs`
- [x] `orchestrate logs` command

### Phase 4 — Attach & exec ✓
- [x] HTTP upgrade in server
- [x] Bidirectional raw stream
- [x] `orchestrate attach` raw I/O loop
- [x] `exec` endpoint + command

### Phase 5 — Polish ✓
- [x] `pause`/`unpause`
- [x] Name-to-ID resolution (so CLI accepts names)
- [x] Graceful daemon shutdown (SIGTERM handler)
- [x] `orchestrate logs -f` (follow/tail mode using long-poll or chunked transfer)

---

## Key Implementation Notes

**`UnixStreamServer`** — subclass `socketserver.TCPServer`:
```python
class UnixStreamServer(socketserver.TCPServer):
    address_family = socket.AF_UNIX
    def server_bind(self):
        os.unlink(self.server_address)  # remove stale socket
        super().server_bind()
```

**Unix socket HTTP client** — subclass `http.client.HTTPConnection`:
```python
class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("localhost")
        self.unix_path = path
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self.unix_path)
```

**Raw attach after 101** — detect upgrade response, then drop into select loop:
```python
# after sending request and reading headers...
while True:
    readable, _, _ = select.select([sys.stdin.buffer, sock], [], [])
    if sys.stdin.buffer in readable:
        data = sys.stdin.buffer.read1(4096)
        if not data: break
        sock.sendall(data)
    if sock in readable:
        data = sock.recv(4096)
        if not data: break
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
```

**Thread safety** — use `threading.Lock` on the containers dict for all
reads/writes. The reaper thread and HTTP handler threads both touch it.

---

## What This Teaches

| Docker concept | This project's equivalent |
|---|---|
| `dockerd` HTTP server on Unix socket | `orchestratord` + `UnixStreamServer` |
| Container state machine | `State` enum + transition guards |
| `docker attach` / `101 Switching Protocols` | HTTP upgrade → raw socket loop |
| `docker exec` | new `Popen` joining same cwd/env |
| Shim process keeping stdio alive | per-container log reader thread |
| cgroups / namespaces | just OS processes (no isolation, intentionally) |
