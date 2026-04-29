# Changelog

Each entry describes not just what changed, but why — what problem existed,
what it taught, and what it made possible.

---

## Step 1 — Core skeleton: Unix socket daemon + CLI

**Commits:** `3e15d68`, `0dd01b3`

The first question was: how does Docker actually work at the wire level?
The answer is a daemon that binds a Unix socket and speaks HTTP over it, and
a CLI that dials the same socket.

Built with zero external dependencies — Python's `socketserver` + a subclassed
`http.client.HTTPConnection` forced the plumbing to be fully explicit:

- `socketserver.TCPServer` subclassed with `address_family = AF_UNIX` becomes a
  Unix socket server without changing anything else
- `HTTPConnection.connect()` overridden to open a `socket.AF_UNIX` connection
  instead of a TCP one
- `ThreadingMixIn` added so the daemon handles each connection in its own thread
  — without it, `attach` and `exec` would block all other commands

**State machine:** `Container` dataclass with `State` enum
(`CREATED → RUNNING ↔ PAUSED → EXITED`). Each route handler validates the
current state under a lock before any side effect, rejecting invalid transitions
with a 409.

**Reaper thread:** a background thread polling `proc.poll()` every 500ms to
catch containers that exit without an explicit `stop`.

**Commands implemented:** `ping`, `run`, `create`, `start`, `stop`, `rm`, `ps`,
`inspect`, `pause`, `unpause`.

---

## Step 2 — Log capture and streaming

**Commit:** `1332781`

Containers producing output needed two things: a buffered snapshot (for
`logs`) and a live tail (for `logs -f`).

- Each container gets a reader thread draining `proc.stdout` (stderr merged
  via `stderr=STDOUT`) into a `deque` ring buffer
- A `threading.Condition` on the buffer means follow-mode handlers sleep zero
  CPU until the reader thread pushes a new line (`notify_all`)
- `logs -f` uses HTTP **chunked transfer encoding** — the server streams lines
  as they arrive; `http.client` decodes chunked framing transparently

---

## Step 3 — Interactive attach and exec

**Commit:** `1be72a2`

`docker attach` and `docker exec` both require a **bidirectional raw byte
stream** — the normal JSON request/response model doesn't fit.  Docker's
solution is HTTP `101 Switching Protocols`, the same upgrade mechanism as
WebSocket.

- Server replies `101`, grabs the raw socket out of the HTTP handler, then
  bridges `socket ↔ proc.stdin` and `proc.stdout ↔ socket` in parallel threads
- CLI bypasses `http.client` buffering (it pre-reads and holds data) by
  constructing the raw HTTP request manually, reads until `\r\n\r\n`, then
  enters a `select` loop
- A key subtlety: when stdin reaches EOF in `exec`, the CLI sends `SHUT_WR`
  on the socket so the daemon closes `proc.stdin` and commands like `cat`
  get their EOF rather than hanging forever

---

## Step 4 — Graceful shutdown

**Commit:** `6774019`

A daemon that `SIGKILL`s its children on exit leaves orphaned processes.
Graceful shutdown:

1. Resume any paused containers with `SIGCONT` first — a frozen process
   queues signals but never acts on them, so `SIGTERM` sent to a paused
   container would sit in the queue forever
2. `SIGTERM` to every running container's **process group** (`killpg`)
3. Wait up to 5 seconds for voluntary exit
4. `SIGKILL` stragglers
5. Remove the socket file

A `--socket` flag lets multiple daemon instances coexist (important for the
test suite, which uses a separate socket from any dev daemon).

---

## Step 5 — Bug fixes and first test suite

**Commit:** `68e86c4`

Running the implementation against real workloads revealed four bugs that only
appear when exercised end-to-end:

| Bug | Root cause | Fix |
|-----|-----------|-----|
| `exec cat` hangs with piped input | `proc.stdin` never received EOF because the CLI didn't call `SHUT_WR` | Call `sock.shutdown(socket.SHUT_WR)` on stdin EOF |
| Memory unbounded for verbose containers | Log stored in `list`, never capped | Replace with `deque(maxlen=1000)` |
| `stop` leaves grandchildren alive | `os.kill(pid)` only signals the direct child, not `bash -c 'sleep 999'` descendants | `start_new_session=True` in Popen + `os.killpg` everywhere |
| `exec pwd` wrong | `cwd` not captured at launch time | Record `os.getcwd()` into `Container.cwd` at `start`, pass to exec `Popen` |

The test suite (bash integration tests against a real daemon) was introduced at
the same time — these bugs were found by writing tests, not by inspection.

---

## Step 6 — Documentation

**Commit:** `11e61d9`

`docs/daemon.md` and `docs/unix_socket.md` written for the stdlib version,
explaining the non-obvious parts: why `ThreadingMixIn` is required, the
two-lock discipline (never hold `server.lock` while doing I/O), why `killpg`
matters for nested processes, and the HTTP 101 upgrade mechanics.

---

## Step 7 — Async rewrite: FastAPI + Typer + WebSocket

**Commit:** `59adf44`

The stdlib version made every low-level mechanism visible, which was the
point. The second version (`orchestrator/`) replaces each hand-rolled piece
with the idiomatic library:

| stdlib | async rewrite |
|--------|--------------|
| `BaseHTTPRequestHandler` + `socketserver` | FastAPI + uvicorn |
| `subprocess.Popen` + threading | `asyncio.create_subprocess_exec` + tasks |
| `threading.Lock` / `Condition` | `asyncio.Lock` / `asyncio.Condition` |
| HTTP `101` upgrade loop | FastAPI `@app.websocket` |
| `http.client` over Unix socket | `httpx.HTTPTransport(uds=)` |
| `websockets.connect(sock=)` replaces manual upgrade | same |
| argparse | Typer |
| manual table printing | Rich |

The key architectural upgrade: `asyncio.Condition` with `wait_for()` and
`notify_all()` replaces the polling loop in log follow-mode, and
`StreamingResponse` with an async generator replaces chunked transfer.

---

## Step 8 — Shim process: containers survive daemon restarts

**Commits:** `9fb2cad`, `cf82d79`

The fundamental problem with the async rewrite: the daemon holds a live
`asyncio.subprocess.Process` object for each container, wrapping pipes into
the process.  When the daemon restarts, those pipes are gone — the container's
stdout write-end sees a broken pipe, and all buffered output is lost.

**Solution:** a per-container shim process that outlives the daemon.

```
daemon → shim → container
```

The shim writes output to an **append-only log file** on disk and exposes a
Unix socket (`shim.sock`) for stdin forwarding.  The daemon can crash and
restart; the shim keeps running, the log keeps accumulating, and a new daemon
can reconnect by scanning the shim's state directory.

**State directory per container:**
```
/tmp/orchestrator-shims/<id>/
  shim.pid   — shim liveness sentinel
  pid        — container PID (written once alive)
  meta.json  — {id, name, cmd, cwd, created_at, started_at}
  log        — append-only stdout + stderr
  exit       — exit code, written atomically on container exit
  shim.sock  — Unix socket for stdin forwarding
```

**`CREATED`-state persistence** (commit `cf82d79`): `meta.json` is written at
`create` time, not just at `start` — matching Docker's `config.v2.json`
behaviour.  Without this, containers that were created but never started would
not survive a daemon restart.

`rm` now calls `shutil.rmtree` on the shim directory so state directories
don't accumulate indefinitely.

---

## Step 9 — Package refactor + exec stdin fix

**Commit:** `41f2832`

The 923-line `orchestratord.py` monolith was split into a proper package:

```
orchestratord/
  models.py    — Container dataclass, out(), resolve(), ServerState
  process.py   — launch(), persist_meta(), tail_log()
  lifecycle.py — lifespan, recovery on startup
  routes.py    — FastAPI app and all HTTP/WebSocket handlers
  shim.py      — per-container shim process
  __main__.py  — uvicorn entry point
```

Two correctness bugs fixed along the way:

- **exec stdin half-close:** the WebSocket `send(str)` API sends a TEXT frame;
  FastAPI's `iter_bytes()` reads `message["bytes"]` which is `None` for text
  frames.  The `{"stdin_eof": true}` sentinel must be encoded to bytes first
  so it arrives as a BINARY frame.  The server must also wait for remaining
  output after receiving the sentinel before tearing down the WebSocket.

- **Pause timing race in tests:** the baseline log count was captured before
  `pause` was confirmed, so an in-flight tick could land between the snapshot
  and `SIGSTOP`, causing a spurious failure.  Baseline captured after pause
  state is asserted.

---

## Step 10 — Orphaned grandchild cleanup via `PR_SET_CHILD_SUBREAPER`

**Commit:** `5cce52c`

`killpg` sends a signal to a process group.  A child that calls `setpgrp()`
moves itself to its own process group and escapes `killpg` entirely.  When
such a child's parent (the container) exits, the child orphans to init and
leaks indefinitely.

**Fix:** the shim calls `prctl(PR_SET_CHILD_SUBREAPER, 1)` at startup.
This makes the shim the re-parent target for all orphaned descendants
(regardless of process group), not init.  After `proc.wait()`, the shim
scans `/proc` for any re-parented children, sends `SIGKILL`, and reaps them.

`prctl` is not in Python's standard library; it's accessed via
`ctypes.CDLL(None)` (loads the current process's C runtime).

---

## Step 11 — Event-driven exit detection

**Commit:** `f3f06fc`

The reaper thread polled `proc.returncode` every 500ms across all containers.
This had two problems: CPU cost proportional to container count, and up to
500ms latency between a container exiting and the state update.

**Fix:** replace the global polling loop with per-container tasks that use
`await c.proc.wait()`.  The asyncio event loop implements this via `SIGCHLD` +
`waitpid` internally — zero CPU, fires the instant the process exits.

Two cases:

- **Freshly launched containers:** `c.proc` is the asyncio shim subprocess.
  `asyncio.create_task(_watch_shim(c))` is fired from `launch()`.  When the
  shim exits, `_collect_exit` runs immediately.

- **Recovered containers:** the shim is not a child of the (restarted) daemon
  process, so `waitpid` cannot be used.  `watch_exit_file(c)` polls the exit
  file at 0.5s intervals — still polling, but isolated to the recovery path.

The global `_run_reaper` loop is deleted entirely.

A side effect: this revealed that `test_lifecycle` was accidentally passing
because 500ms of stale state masked a race — the test container (`sleep 0.3`)
would exit before the inspect assertion, but the old reaper hadn't noticed
yet.  With instant exit detection, the container lifetime was extended to 5s
so it genuinely outlasts the assertions.
