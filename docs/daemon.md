# Daemon Processes

A daemon is a long-running background process that waits for work, does it, and
keeps running. It has no controlling terminal and is not owned by any interactive
session. `orchestratord` is a minimal example of the pattern Docker uses for
`dockerd`.

---

## Startup sequence

```
main()
  │
  ├─ UnixStreamServer(socket_path, handler)   # binds socket, makes it live
  ├─ signal.signal(SIGINT/SIGTERM, handler)   # arm graceful shutdown
  ├─ threading.Thread(_run_reaper, daemon=True).start()
  └─ server.serve_forever()                  # blocks; dispatches one thread per connection
```

[orchestratord.py:876-892](../orchestratord.py#L876-L892)

The order matters: the signal handler references `server`, so the server must
exist before the signals are armed. The reaper thread is marked `daemon=True`
so it does not prevent `sys.exit()` from returning during shutdown.

---

## One thread per connection

`UnixStreamServer` mixes in `socketserver.ThreadingMixIn`, which spawns a new
OS thread for every accepted connection.

[orchestratord.py:167-181](../orchestratord.py#L167-L181)

Without this, `serve_forever()` handles connections serially. That breaks
`attach` and `exec`, where a single connection stays open for the lifetime of
a process — every other command (ps, stop, etc.) would block behind it.

`daemon_threads = True` on the server means worker threads do not hold the
process alive after `sys.exit()` is called from the shutdown handler.

---

## Graceful shutdown

When the daemon receives SIGTERM or SIGINT, it:

1. Sends SIGCONT to any paused containers (a frozen process cannot receive
   SIGTERM — it queues signals but does not act on them).
2. Sends SIGTERM to every running container's **process group** (`os.killpg`).
3. Waits up to 5 seconds for all containers to exit voluntarily.
4. Sends SIGKILL to any that remain.
5. Calls `server.server_close()` and removes the socket file.

[orchestratord.py:796-865](../orchestratord.py#L796-L865)

The snapshot pattern — collect `(container, proc)` pairs under the lock, then
release before doing the slow wait — is essential. Holding `server.lock` for
5 seconds would block every other in-flight request.

---

## The reaper thread

A process can exit without anyone calling `stop`. The reaper notices this:

```python
while True:
    time.sleep(0.5)
    with server.lock:
        for c in server.containers.values():
            if c.state == State.RUNNING and c.proc is not None:
                rc = c.proc.poll()      # non-blocking check
                if rc is not None:
                    c.state     = State.EXITED
                    c.exit_code = rc
                    c.exited_at = datetime.now()
                    c.pid       = None
```

[orchestratord.py:764-779](../orchestratord.py#L764-L779)

`proc.poll()` is non-blocking: it returns `None` if the process is still
running, or an integer exit code otherwise. The reaper is the equivalent of
`containerd-shim` — it sits between the managed process and PID 1, waits for
the exit event, and records it so that `ps` and `inspect` reflect reality.

---

## Thread safety

Two locks govern shared state:

| Lock | Protects | Held by |
|---|---|---|
| `server.lock` | `containers` dict | every HTTP handler, reaper |
| `c.log_cond` (a `Condition`) | `stdout_log`, `log_closed`, `_attach_subs` | log reader thread, `_logs` follow handler, `_attach` |

**The cardinal rule**: never hold `server.lock` while doing socket I/O.
Computing the response under the lock, storing it in a local variable, then
releasing before calling `self._json()` keeps all handlers composable.

[orchestratord.py:207-219](../orchestratord.py#L207-L219)

`_stop` is the one handler that breaks the tuple-return pattern because it must
release the lock during a potentially 5-second `proc.wait()` call. It validates
state, grabs `proc`, releases the lock, blocks on `wait`, then reacquires to
write the final state.

[orchestratord.py:382-432](../orchestratord.py#L382-L432)

`threading.Condition` combines a lock with `wait_for()` / `notify_all()`. The
`_logs` follow handler uses it to sleep until the log reader thread appends a
new line, rather than busy-polling.

---

## Process groups

By default, `os.kill(pid, sig)` signals only the direct child. If that child
is a shell (`bash -c 'sleep 999'`), the `sleep` subprocess escapes the signal
and becomes an orphan.

`start_new_session=True` in `Popen` puts the child in a new session and makes
it the leader of a new process group. Its process group ID (PGID) equals its
PID. `os.killpg(pid, sig)` then delivers the signal to every process in that
group — the container process and all descendants.

[orchestratord.py:144-150](../orchestratord.py#L144-L150)

This applies to start, stop, pause, unpause, and graceful shutdown. SIGSTOP in
particular must reach descendants: a paused parent with a running child that
keeps writing to stdout would fill the pipe buffer and eventually block the
daemon's log reader thread.

---

## State machine

```
CREATED ──start──► RUNNING ──stop/exit──► EXITED ──start──► RUNNING
                      │                      │
                   pause                     rm
                      │
                   PAUSED ──unpause──► RUNNING
```

Transitions are enforced in each handler before any side effect. For example,
`_stop` checks `c.state in (RUNNING, PAUSED)` under the lock before sending
any signal. This prevents double-stop races where two concurrent calls both
think they are the one to SIGKILL.

[orchestratord.py:392-432](../orchestratord.py#L392-L432)
