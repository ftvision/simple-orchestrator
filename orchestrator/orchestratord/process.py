import asyncio
import json
import os
import sys
from datetime import datetime
from pathlib import Path

from shared import State
from orchestratord.models import Container, state

SHIM_STATE_BASE = Path(os.environ.get("ORCHESTRATOR_SHIM_BASE", "/tmp/orchestrator-shims"))
SHIM_SCRIPT     = Path(__file__).parent / "shim.py"


def persist_meta(c: Container):
    """
    Snapshot container metadata to disk.  Idempotent — call at create time
    and again at launch time (to add cwd / started_at).
    """
    shim_dir = SHIM_STATE_BASE / c.id
    shim_dir.mkdir(parents=True, exist_ok=True)
    c.shim_dir = shim_dir
    (shim_dir / "meta.json").write_text(json.dumps({
        "id":         c.id,
        "name":       c.name,
        "cmd":        c.cmd,
        "cwd":        c.cwd,
        "created_at": c.created_at.isoformat(),
        "started_at": c.started_at.isoformat() if c.started_at else None,
    }))


async def tail_log(c: Container):
    """
    Tail c.shim_dir/log line by line, pushing to stdout_log and subscribers.

    Runs as an asyncio Task.  Uses asyncio.to_thread for the blocking file
    read so the event loop is never blocked on disk I/O.  Stops when the
    container's exit file appears and no new data arrives.
    """
    log_path  = c.shim_dir / "log"
    exit_path = c.shim_dir / "exit"
    buf    = b""
    offset = 0

    # Wait up to 5 s for the shim to create the log file.
    for _ in range(50):
        if log_path.exists():
            break
        await asyncio.sleep(0.1)

    def _read_chunk() -> bytes:
        nonlocal offset
        try:
            with open(log_path, "rb") as f:
                f.seek(offset)
                data = f.read(65536)
            if data:
                offset += len(data)
            return data
        except FileNotFoundError:
            return b""

    async def _push(text: str):
        async with c.log_cond:
            c.stdout_log.append(text)
            c.log_cond.notify_all()
            for q in c._attach_subs:
                q.put_nowait(text)

    try:
        while True:
            chunk = await asyncio.to_thread(_read_chunk)

            if chunk:
                buf += chunk
                while b"\n" in buf:
                    line, buf = buf.split(b"\n", 1)
                    await _push(line.decode(errors="replace"))

            if not chunk and exit_path.exists():
                if buf:
                    await _push(buf.decode(errors="replace"))
                break

            if not chunk:
                await asyncio.sleep(0.05)

    finally:
        async with c.log_cond:
            c.log_closed = True
            c.log_cond.notify_all()
            for q in c._attach_subs:
                q.put_nowait(None)


async def launch(c: Container):
    """
    Start the shim process for container c, wait for the container to be
    alive (pid file appears), then start the log-tailer task.
    Must be called while state.lock is held.
    """
    c.cwd        = os.getcwd()
    c.started_at = datetime.now()
    persist_meta(c)   # sets c.shim_dir, updates meta.json with cwd + started_at

    # Remove stale files from a previous run of the same container id.
    for fname in ("exit", "pid", "shim.pid"):
        try:
            (c.shim_dir / fname).unlink()
        except FileNotFoundError:
            pass

    proc = await asyncio.create_subprocess_exec(
        sys.executable, str(SHIM_SCRIPT), c.id, str(c.shim_dir), c.cwd, *c.cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        start_new_session=True,
    )
    c.proc = proc

    # Poll for the pid file (shim writes it once the container is alive).
    pid_path = c.shim_dir / "pid"
    for _ in range(100):     # up to 5 s
        if pid_path.exists():
            break
        if proc.returncode is not None:
            raise RuntimeError(f"shim exited prematurely (rc={proc.returncode})")
        await asyncio.sleep(0.05)
    else:
        proc.kill()
        raise RuntimeError("shim did not start container within 5 s")

    c.pid        = int(pid_path.read_text().strip())
    c.state      = State.RUNNING
    c.exit_code  = None
    c.exited_at  = None
    c.log_closed = False

    asyncio.create_task(tail_log(c))
