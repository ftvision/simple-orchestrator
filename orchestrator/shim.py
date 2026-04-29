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

import os
import sys
import socket
import threading
import subprocess
from pathlib import Path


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

    # 7. Wait for container to exit.
    rc = proc.wait()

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
