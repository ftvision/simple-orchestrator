# Shim Process Design

## Problem statement

In the current design the daemon holds a live `asyncio.subprocess.Process` object
for each running container.  That object wraps three file descriptors (stdin pipe,
stdout pipe, stderr → stdout) and a waitable process handle — all kernel resources
that live only inside the daemon's address space.

When the daemon crashes or is intentionally restarted:

- Every `proc` object is destroyed.
- The stdout pipe read-end is closed; the container's write-end sees a broken pipe
  the next time it emits output.
- All buffered log lines (held in `c.stdout_log`) are lost.
- There is no way to reconnect a new daemon instance to the same OS-level process
  because pipes are not addressable by PID.

The containers themselves continue to run as orphaned processes reparented to init
(PID 1), but the daemon has no handle to:

1. Read their future output.
2. Deliver stdin.
3. Know when they exit.
4. Update container state reliably.

Storing the PID alone is insufficient.  PIDs are recycled by the kernel; a bare PID
cannot be trusted as a stable identity once the process that originally owned it may
have exited.

## Shim process design

A *shim* is a small, long-lived helper process that sits between the daemon and each
managed container.  The shim is launched once per container and persists across
daemon restarts.  It acts as the durable connection point that a new daemon can
re-attach to after recovery.

### State directory layout

Each container gets a dedicated directory under a well-known base path:

```
/tmp/orchestrator-shims/<container-id>/
  shim.pid   — PID of the shim process (written at shim startup)
  pid        — PID of the managed container (written after fork succeeds)
  meta.json  — {id, name, cmd, cwd, created_at, started_at}
  log        — append-only stdout+stderr of the container
  exit       — exit code written atomically when the container terminates
  shim.sock  — Unix domain socket for stdin forwarding
```

`meta.json` is the minimal record needed to reconstruct a `Container` object after
a daemon restart.  `shim.pid` serves as a liveness sentinel: if `kill(shim_pid, 0)`
returns an error the shim is dead and the state directory is stale.

### Launch flow

```
orchestratord          shim                    container
     │                   │                         │
     ├─ spawn shim ──────►│                         │
     │  (DEVNULL I/O)     ├─ write shim.pid         │
     │                   ├─ bind shim.sock          │
     │                   ├─ open log (append)       │
     │                   ├─ spawn container ────────►
     │                   ├─ write pid               │ stdout → log
     │◄─ poll pid file ──┤                          │
     │  (container alive) ├─ accept connections      │
     │                   ├─ forward stdin bytes ────►
     │                   │                          │
```

The daemon spawns the shim with `start_new_session=True` and DEVNULL I/O, then
polls the state directory until `pid` appears (the shim writes it once the
container is alive).  The daemon never holds a pipe to the container directly.

### Recovery flow

On startup the daemon scans `SHIM_STATE_BASE` for existing shim directories:

1. Read `shim.pid` and send `signal 0` to check liveness.
2. If the shim is alive, read `pid` and `meta.json` and reconstruct a `Container`
   object.  If `exit` already exists, the container is `EXITED`; otherwise it is
   `RUNNING`.
3. Start a log-tail task to pick up lines written to the `log` file going forward.
4. Record the shim directory so that subsequent stop and attach operations can reach
   the shim.

If the shim is dead the state directory is left in place (logs remain readable) but
the container is not registered — it is treated as gone.

### Stop flow

Stopping a container sends `SIGTERM` (then `SIGKILL` after a timeout) to the
container's **process group** using the PID from the `pid` file, not the shim PID.
The shim detects the container's exit via its own `proc.wait()` call, writes the
`exit` file, and exits.  The daemon waits for the shim process (or polls the exit
file for recovered containers) to confirm the exit code before marking the container
`EXITED`.

```
orchestratord          shim                    container
     │                   │                         │
     ├─ SIGTERM ─────────────────────────────────►  │
     │                   │          (terminates)    │
     │                   ◄─ proc.wait() returns ────┘
     │                   ├─ write exit              │
     │                   ├─ close shim.sock         │
     │◄─ shim exits ─────┤                          │
     ├─ read exit code   │                          │
```

### Stdin forwarding

The shim listens on `shim.sock`.  When a client attaches, the daemon opens an
`asyncio` Unix connection to that socket and relays WebSocket bytes into it.  The
shim reads from the socket and writes to `proc.stdin`.  This forwarding path is
independent of the daemon's lifetime: a restarted daemon instance can open a new
connection to the same `shim.sock` without disrupting the running container.

### Limitations

- **No central store.**  State lives in the local filesystem under `/tmp`.  There is
  no distributed coordination; running two daemon instances against the same base
  directory would cause races.

- **Log rotation is not handled.**  The `log` file grows unboundedly.  Very verbose
  containers over long periods should use an external log sink.

- **Shim crash loses stdin.**  If the shim is OOM-killed or receives a fatal signal,
  `shim.sock` disappears and stdin delivery stops until the container is restarted.
  Stdout/stderr are unaffected (the log file survives the shim).

- **Not a namespace boundary.**  The shim is a process-supervision layer only.
  It provides no cgroup isolation, no filesystem namespaces, and no network
  isolation.  It solves daemon-crash survivability, not multi-tenancy.
