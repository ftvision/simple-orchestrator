#!/usr/bin/env python3
"""
shim.py — per-container shim process.

Invoked by the daemon (never run directly by users):

    python3 shim.py <container_id> <state_dir> <work_dir> <cmd> [args...]

Lifecycle:
  1. Write shim.pid so the daemon can liveness-check us with signal 0.
  2. Bind shim.sock for stdin forwarding.
  3. Open the append-only log file.
  4. Spawn the container command (stdout+stderr → log, stdin ← pipe).
  5. Write pid so the daemon knows the container is alive.
  6. Accept connections on shim.sock; relay bytes to proc.stdin (threaded).
  7. Wait for the container to exit.
  8. Write exit code to the exit file; clean up shim.sock; exit.
"""

import ctypes
import os
import signal
import sys
import socket
import threading
import subprocess
from pathlib import Path

# ---------------------------------------------------------------------------
# Subreaper: adopt and reap orphaned grandchildren
#
# By default, when a process exits its orphaned children are re-parented to
# PID 1 (init).  prctl(PR_SET_CHILD_SUBREAPER) makes THIS process the
# re-parent target instead.  We set it at startup so that if the container
# forks children that move to their own process groups (escaping killpg),
# those processes still come back to us when the container exits rather than
# leaking to init.  After proc.wait() we scan /proc for any that landed here
# and SIGKILL them.
# ---------------------------------------------------------------------------

# ctypes gives us access to prctl(2), which Python's os module doesn't expose.
# CDLL(None) loads the current process's C runtime (glibc on Linux) without
# needing to locate the .so by name.
_libc = ctypes.CDLL(None)

# Linux prctl option number (from <sys/prctl.h>).
_PR_SET_CHILD_SUBREAPER = 36


def _become_subreaper():
    # prctl(2): arg1=option, arg2=enable (1), remaining args unused (0).
    _libc.prctl(_PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0)


def _kill_and_reap_children():
    """Kill any grandchildren that re-parented to us after the container exited."""
    mypid = os.getpid()
    for entry in os.listdir('/proc'):
        if not entry.isdigit():
            continue
        try:
            with open(f'/proc/{entry}/status') as f:
                for line in f:
                    if line.startswith('PPid:'):
                        if int(line.split()[1]) == mypid:
                            try:
                                os.kill(int(entry), signal.SIGKILL)
                            except ProcessLookupError:
                                pass
                        break
        except (FileNotFoundError, OSError):
            pass
    # Reap: SIGKILL takes effect almost immediately, drain the zombies
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
            if pid == 0:
                break
        except ChildProcessError:
            break


# ---------------------------------------------------------------------------
# Stdin relay
# ---------------------------------------------------------------------------

def _relay(conn: socket.socket, proc: subprocess.Popen):
    """Forward bytes from one accepted connection into proc.stdin."""
    try:
        while True:
            data = conn.recv(4096)
            if not data:
                break
            try:
                proc.stdin.write(data)
                proc.stdin.flush()
            except OSError:
                break
    finally:
        conn.close()


def _accept_loop(srv: socket.socket, proc: subprocess.Popen):
    """Accept connections forever; each gets its own relay thread."""
    while True:
        try:
            conn, _ = srv.accept()
        except OSError:
            break
        threading.Thread(target=_relay, args=(conn, proc), daemon=True).start()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    if len(sys.argv) < 5:
        print("usage: shim.py <id> <state_dir> <work_dir> <cmd...>", file=sys.stderr)
        sys.exit(1)

    state_dir = Path(sys.argv[2])
    work_dir  = sys.argv[3]
    cmd       = sys.argv[4:]

    state_dir.mkdir(parents=True, exist_ok=True)

    # Make this process the re-parent target for any orphaned descendants so
    # grandchildren that escape the container's process group still re-parent
    # here (not to init) and can be reaped when the container exits.
    _become_subreaper()

    # 1. Write shim.pid immediately so the daemon can verify we're alive.
    (state_dir / "shim.pid").write_text(str(os.getpid()))

    # 2. Bind shim.sock before spawning so the daemon can connect before we
    #    write pid (prevents a tiny race where the daemon connects and we
    #    haven't listened yet).
    sock_path = str(state_dir / "shim.sock")
    srv = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    srv.bind(sock_path)
    srv.listen(8)

    # 3. Open log file in append mode so restarts accumulate, not overwrite.
    log_file = open(state_dir / "log", "ab")

    # 4. Spawn container.
    proc = subprocess.Popen(
        cmd,
        stdin=subprocess.PIPE,
        stdout=log_file,
        stderr=log_file,
        cwd=work_dir,
        start_new_session=True,  # own process group for killpg
    )

    # 5. Write container pid — daemon polls for this file.
    (state_dir / "pid").write_text(str(proc.pid))

    # 6. Accept loop in background thread (daemon is free as soon as pid appears).
    threading.Thread(target=_accept_loop, args=(srv, proc), daemon=True).start()

    # 7. Wait for container to exit, then kill any re-parented grandchildren.
    rc = proc.wait()
    _kill_and_reap_children()

    # 8. Flush log, write exit file, clean up socket, propagate exit code.
    log_file.flush()
    log_file.close()
    srv.close()
    try:
        os.unlink(sock_path)
    except FileNotFoundError:
        pass
    # Write atomically via rename so readers see a complete file.
    tmp = state_dir / "exit.tmp"
    tmp.write_text(str(rc))
    tmp.rename(state_dir / "exit")
    sys.exit(rc)


if __name__ == "__main__":
    main()
