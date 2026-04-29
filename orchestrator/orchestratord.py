"""
orchestratord.py — async daemon (FastAPI + asyncio rewrite).

Key differences from the stdlib version:
  - FastAPI replaces BaseHTTPRequestHandler: routing, body parsing, and JSON
    serialisation are declarative.
  - asyncio.create_subprocess_exec replaces subprocess.Popen: process I/O is
    awaitable, no blocking calls on the event loop thread.
  - asyncio.Lock / asyncio.Condition replace their threading counterparts.
  - WebSocket (via FastAPI) replaces the hand-rolled HTTP 101 upgrade for
    attach and exec.
  - StreamingResponse with an async generator replaces chunked transfer for
    logs -f.
  - asyncio.create_task replaces daemon threads for the reaper and log tailer.
  - Graceful shutdown lives in FastAPI's lifespan context instead of a
    SIGTERM signal handler.
  - A shim process persists each container's stdout to disk so the daemon can
    recover running containers after a crash/restart (see docs/shim-process.md).
"""

import asyncio
import json
import os
import shutil
import signal
import sys
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import uvicorn
from fastapi import FastAPI, HTTPException, WebSocket
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from shared import SOCKET_PATH, State, generate_id


# ---------------------------------------------------------------------------
# Shim configuration
# ---------------------------------------------------------------------------

SHIM_STATE_BASE = Path(os.environ.get("ORCHESTRATOR_SHIM_BASE", "/tmp/orchestrator-shims"))
SHIM_SCRIPT     = Path(__file__).parent / "shim.py"


# ---------------------------------------------------------------------------
# Data model
# ---------------------------------------------------------------------------

@dataclass
class Container:
    id:         str
    name:       str
    cmd:        list[str]
    state:      State
    created_at: datetime
    pid:        int | None                        = None   # container PID
    proc:       asyncio.subprocess.Process | None = None   # shim process
    started_at: datetime | None                   = None
    exited_at:  datetime | None                   = None
    exit_code:  int | None                        = None
    cwd:        str | None                        = None
    shim_dir:   Path | None                       = None   # state directory

    stdout_log:   deque             = field(default_factory=lambda: deque(maxlen=1000))
    log_cond:     asyncio.Condition = field(default_factory=asyncio.Condition)
    log_closed:   bool              = False
    _attach_subs: list              = field(default_factory=list)


def _out(c: Container) -> dict:
    """Serialise a Container to a JSON-safe dict for API responses."""
    return {
        "id":         c.id,
        "name":       c.name,
        "cmd":        c.cmd,
        "state":      c.state.value,
        "pid":        c.pid,
        "cwd":        c.cwd,
        "created_at": c.created_at.isoformat(),
        "started_at": c.started_at.isoformat() if c.started_at else None,
        "exited_at":  c.exited_at.isoformat()  if c.exited_at  else None,
        "exit_code":  c.exit_code,
        "log_lines":  len(c.stdout_log),
    }


# ---------------------------------------------------------------------------
# Server state
# ---------------------------------------------------------------------------

@dataclass
class ServerState:
    containers: dict[str, Container] = field(default_factory=dict)
    lock:       asyncio.Lock         = field(default_factory=asyncio.Lock)


state = ServerState()


# ---------------------------------------------------------------------------
# Log tailer  (replaces _log_reader pipe drain)
# ---------------------------------------------------------------------------

async def _tail_log(c: Container):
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
                # Flush any partial final line.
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


# ---------------------------------------------------------------------------
# Process management
# ---------------------------------------------------------------------------

def _persist_meta(c: Container):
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


async def _launch(c: Container):
    """
    Start the shim process for container c, wait for the container to be
    alive (pid file appears), then start the log-tailer task.
    Must be called while state.lock is held.
    """
    c.cwd        = os.getcwd()
    c.started_at = datetime.now()
    _persist_meta(c)   # update meta with cwd + started_at

    # Remove stale files from a previous run of the same container id.
    for fname in ("exit", "pid", "shim.pid"):
        try:
            (shim_dir / fname).unlink()
        except FileNotFoundError:
            pass

    proc = await asyncio.create_subprocess_exec(
        sys.executable, str(SHIM_SCRIPT), c.id, str(shim_dir), c.cwd, *c.cmd,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        start_new_session=True,
    )
    c.proc = proc

    # Poll for the pid file (shim writes it once the container is alive).
    pid_path = shim_dir / "pid"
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

    asyncio.create_task(_tail_log(c))


# ---------------------------------------------------------------------------
# Reaper
# ---------------------------------------------------------------------------

def _collect_exit(c: Container):
    """Mark container as exited and read the exit code from the exit file."""
    exit_code = -1
    if c.shim_dir:
        try:
            exit_code = int((c.shim_dir / "exit").read_text().strip())
        except (FileNotFoundError, ValueError):
            exit_code = c.proc.returncode if c.proc and c.proc.returncode is not None else -1
    elif c.proc and c.proc.returncode is not None:
        exit_code = c.proc.returncode

    c.state     = State.EXITED
    c.exit_code = exit_code
    c.exited_at = datetime.now()
    c.pid       = None


async def _run_reaper():
    """Detect containers whose process exited without an explicit stop call."""
    while True:
        await asyncio.sleep(0.5)
        async with state.lock:
            for c in state.containers.values():
                if c.state != State.RUNNING:
                    continue
                # Freshly launched: shim process exited ⇒ container exited.
                if c.proc is not None and c.proc.returncode is not None:
                    _collect_exit(c)
                # Recovered (no proc): check for exit file.
                elif c.proc is None and c.shim_dir is not None:
                    if (c.shim_dir / "exit").exists():
                        _collect_exit(c)


# ---------------------------------------------------------------------------
# Startup recovery
# ---------------------------------------------------------------------------

async def _recover_one(shim_dir: Path):
    """Attempt to reconstruct one container from its shim directory."""
    meta_path     = shim_dir / "meta.json"
    shim_pid_path = shim_dir / "shim.pid"

    if not meta_path.exists():
        return

    meta = json.loads(meta_path.read_text())
    container_id = meta["id"]

    if container_id in state.containers:
        return

    # No shim.pid means the container was created but never started.
    if not shim_pid_path.exists():
        c = Container(
            id=container_id,
            name=meta["name"],
            cmd=meta["cmd"],
            state=State.CREATED,
            created_at=datetime.fromisoformat(meta["created_at"]),
            cwd=meta.get("cwd"),
            shim_dir=shim_dir,
        )
        state.containers[container_id] = c
        print(f"[daemon] recovered {container_id[:12]} ({c.name}) [created]",
              file=sys.stderr)
        return

    shim_pid  = int(shim_pid_path.read_text().strip())
    exit_path = shim_dir / "exit"
    pid_path  = shim_dir / "pid"

    shim_alive = False
    try:
        os.kill(shim_pid, 0)
        shim_alive = True
    except ProcessLookupError:
        pass

    if exit_path.exists():
        try:
            exit_code = int(exit_path.read_text().strip())
        except ValueError:
            exit_code = -1
        ctr_state = State.EXITED
        ctr_pid   = None
        exited_at = datetime.now()
    elif shim_alive:
        ctr_state = State.RUNNING
        exit_code = None
        exited_at = None
        ctr_pid   = None
        if pid_path.exists():
            try:
                ctr_pid = int(pid_path.read_text().strip())
            except ValueError:
                pass
    else:
        # Shim died without writing an exit file (OOM-kill, SIGKILL on shim, etc.)
        ctr_state = State.EXITED
        exit_code = -1
        ctr_pid   = None
        exited_at = datetime.now()

    started_at = None
    if meta.get("started_at"):
        started_at = datetime.fromisoformat(meta["started_at"])

    c = Container(
        id=container_id,
        name=meta["name"],
        cmd=meta["cmd"],
        state=ctr_state,
        created_at=datetime.fromisoformat(meta["created_at"]),
        pid=ctr_pid,
        started_at=started_at,
        exited_at=exited_at,
        exit_code=exit_code,
        cwd=meta.get("cwd"),
        shim_dir=shim_dir,
    )
    state.containers[container_id] = c

    if ctr_state == State.RUNNING:
        asyncio.create_task(_tail_log(c))

    print(f"[daemon] recovered {container_id[:12]} ({c.name}) [{ctr_state.value}]",
          file=sys.stderr)


async def _recover_containers():
    """Scan SHIM_STATE_BASE and rebuild containers from live shim directories."""
    if not SHIM_STATE_BASE.exists():
        return
    for entry in SHIM_STATE_BASE.iterdir():
        if not entry.is_dir():
            continue
        try:
            await _recover_one(entry)
        except Exception as e:
            print(f"[daemon] recovery failed for {entry.name}: {e}", file=sys.stderr)


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------

async def _stop_all_containers(timeout: float = 5.0):
    """SIGTERM every running/paused container; SIGKILL stragglers after timeout."""
    async with state.lock:
        active = [
            c for c in state.containers.values()
            if c.state in (State.RUNNING, State.PAUSED) and c.pid is not None
        ]

    if not active:
        return

    print(f"[daemon] stopping {len(active)} container(s)...", file=sys.stderr)

    for c in active:
        try:
            if c.state == State.PAUSED:
                os.killpg(c.pid, signal.SIGCONT)
            os.killpg(c.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    async def _wait_one(c: Container):
        if c.proc is not None:
            try:
                await asyncio.wait_for(c.proc.wait(), timeout=timeout)
                return
            except asyncio.TimeoutError:
                pass
        else:
            # Recovered container: poll exit file.
            deadline = asyncio.get_event_loop().time() + timeout
            while asyncio.get_event_loop().time() < deadline:
                if c.shim_dir and (c.shim_dir / "exit").exists():
                    return
                await asyncio.sleep(0.1)

        # Timeout: SIGKILL.
        try:
            os.killpg(c.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if c.proc is not None:
            try:
                await asyncio.wait_for(c.proc.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass

    await asyncio.gather(*[_wait_one(c) for c in active], return_exceptions=True)


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    await _recover_containers()
    reaper = asyncio.create_task(_run_reaper())
    yield
    reaper.cancel()
    await _stop_all_containers()


app = FastAPI(lifespan=lifespan)


# ---------------------------------------------------------------------------
# Request bodies
# ---------------------------------------------------------------------------

class CreateBody(BaseModel):
    name: str
    cmd:  list[str]

class ExecBody(BaseModel):
    cmd: list[str]


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def _resolve(id_or_name: str) -> Container | None:
    """Prefix/name lookup. Must be called with state.lock held."""
    cs = state.containers
    if id_or_name in cs:
        return cs[id_or_name]
    prefix = [c for cid, c in cs.items() if cid.startswith(id_or_name)]
    if len(prefix) == 1:
        return prefix[0]
    named = [c for c in cs.values() if c.name == id_or_name]
    return named[0] if len(named) == 1 else None


# ---------------------------------------------------------------------------
# Routes — simple request/response
# ---------------------------------------------------------------------------

@app.get("/ping")
def ping():
    return {"status": "ok"}


@app.get("/containers")
async def list_containers(all: bool = False):
    active = {State.RUNNING, State.PAUSED}
    async with state.lock:
        return [
            _out(c) for c in state.containers.values()
            if all or c.state in active
        ]


@app.get("/containers/{id}")
async def inspect(id: str):
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        return _out(c)


@app.post("/containers/create", status_code=201)
async def create(body: CreateBody):
    async with state.lock:
        if any(c.name == body.name for c in state.containers.values()):
            raise HTTPException(409, f"name '{body.name}' already in use")
        c = Container(
            id=generate_id(), name=body.name, cmd=body.cmd,
            state=State.CREATED, created_at=datetime.now(),
        )
        _persist_meta(c)
        state.containers[c.id] = c
        return _out(c)


@app.post("/containers/run", status_code=201)
async def run(body: CreateBody):
    async with state.lock:
        if any(c.name == body.name for c in state.containers.values()):
            raise HTTPException(409, f"name '{body.name}' already in use")
        c = Container(
            id=generate_id(), name=body.name, cmd=body.cmd,
            state=State.CREATED, created_at=datetime.now(),
        )
        _persist_meta(c)
        state.containers[c.id] = c
        await _launch(c)
        return _out(c)


@app.post("/containers/{id}/start")
async def start(id: str):
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state not in (State.CREATED, State.EXITED):
            raise HTTPException(409, f"cannot start: container is {c.state.value}")
        await _launch(c)
        return _out(c)


@app.post("/containers/{id}/stop")
async def stop(id: str):
    # Grab what we need before releasing the lock — don't hold it during the wait.
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state not in (State.RUNNING, State.PAUSED):
            raise HTTPException(409, f"container is {c.state.value}, not stoppable")
        was_paused    = c.state == State.PAUSED
        container_pid = c.pid
        shim_proc     = c.proc
        shim_dir      = c.shim_dir

    if was_paused:
        try:
            os.killpg(container_pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
    try:
        os.killpg(container_pid, signal.SIGTERM)
    except ProcessLookupError:
        pass

    # Wait up to 5 s for the shim to report exit.
    exited = False
    if shim_proc is not None:
        try:
            await asyncio.wait_for(shim_proc.wait(), timeout=5.0)
            exited = True
        except asyncio.TimeoutError:
            pass
    if not exited and shim_dir is not None:
        for _ in range(50):
            if (shim_dir / "exit").exists():
                exited = True
                break
            await asyncio.sleep(0.1)

    if not exited:
        try:
            os.killpg(container_pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        if shim_proc is not None:
            try:
                await asyncio.wait_for(shim_proc.wait(), timeout=2.0)
            except asyncio.TimeoutError:
                pass
        elif shim_dir is not None:
            for _ in range(20):
                if (shim_dir / "exit").exists():
                    break
                await asyncio.sleep(0.1)

    # Read exit code from the exit file written by the shim.
    exit_code = -1
    if shim_dir is not None:
        try:
            exit_code = int((shim_dir / "exit").read_text().strip())
        except (FileNotFoundError, ValueError):
            pass
    if exit_code == -1 and shim_proc is not None and shim_proc.returncode is not None:
        exit_code = shim_proc.returncode

    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, "container disappeared during stop")
        c.state     = State.EXITED
        c.exit_code = exit_code
        c.exited_at = datetime.now()
        c.pid       = None
        return _out(c)


@app.delete("/containers/{id}")
async def rm(id: str):
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state in (State.RUNNING, State.PAUSED):
            raise HTTPException(409, "stop the container before removing it")
        del state.containers[c.id]
    out = _out(c)
    if c.shim_dir and c.shim_dir.exists():
        shutil.rmtree(c.shim_dir, ignore_errors=True)
    return out


@app.post("/containers/{id}/pause")
async def pause(id: str):
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state != State.RUNNING:
            raise HTTPException(409, f"cannot pause: container is {c.state.value}")
        os.killpg(c.pid, signal.SIGSTOP)
        c.state = State.PAUSED
        return _out(c)


@app.post("/containers/{id}/unpause")
async def unpause(id: str):
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state != State.PAUSED:
            raise HTTPException(409, f"cannot unpause: container is {c.state.value}")
        os.killpg(c.pid, signal.SIGCONT)
        c.state = State.RUNNING
        return _out(c)


# ---------------------------------------------------------------------------
# Routes — streaming
# ---------------------------------------------------------------------------

@app.get("/containers/{id}/logs")
async def logs(id: str, follow: bool = False):
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")

    if not follow:
        async with c.log_cond:
            return {"lines": list(c.stdout_log), "count": len(c.stdout_log)}

    async def _stream():
        sent = 0
        try:
            while True:
                async with c.log_cond:
                    await c.log_cond.wait_for(
                        lambda: len(c.stdout_log) > sent or c.log_closed
                    )
                    new_lines = list(c.stdout_log)[sent:]
                    done = c.log_closed
                for line in new_lines:
                    yield line + "\n"
                sent += len(new_lines)
                if done:
                    break
        except (GeneratorExit, asyncio.CancelledError):
            pass

    return StreamingResponse(_stream(), media_type="text/plain")


# ---------------------------------------------------------------------------
# Routes — WebSocket (attach and exec)
# ---------------------------------------------------------------------------

@app.websocket("/containers/{id}/attach")
async def attach(websocket: WebSocket, id: str):
    """
    Bridge the client's stdin/stdout to a running container's stdio.

    Output is delivered via the _attach_subs fan-out queue so this handler
    never races with _tail_log over the log file.  Stdin is forwarded by
    opening a connection to the shim's Unix socket; the shim relays bytes to
    proc.stdin.  The container keeps running when the client disconnects.
    """
    await websocket.accept()

    async with state.lock:
        c = _resolve(id)
        if c is None:
            await websocket.send_json({"error": f"not found: {id}"})
            await websocket.close(4004)
            return
        if c.state != State.RUNNING:
            await websocket.send_json({"error": f"container is {c.state.value}, not running"})
            await websocket.close(4009)
            return
        shim_dir = c.shim_dir

    sub = asyncio.Queue()
    async with c.log_cond:
        c._attach_subs.append(sub)

    async def forward_input():
        writer = None
        try:
            if shim_dir is not None:
                _, writer = await asyncio.open_unix_connection(str(shim_dir / "shim.sock"))
            async for data in websocket.iter_bytes():
                if writer is not None:
                    writer.write(data)
                    await writer.drain()
        except Exception:
            pass
        finally:
            if writer is not None:
                try:
                    writer.close()
                    await writer.wait_closed()
                except Exception:
                    pass
            sub.put_nowait(None)

    async def forward_output():
        try:
            while True:
                item = await sub.get()
                if item is None:
                    break
                await websocket.send_bytes((item + "\n").encode())
        except Exception:
            pass

    input_task  = asyncio.create_task(forward_input())
    output_task = asyncio.create_task(forward_output())

    done, pending = await asyncio.wait(
        {input_task, output_task}, return_when=asyncio.FIRST_COMPLETED
    )
    for task in pending:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    async with c.log_cond:
        try:
            c._attach_subs.remove(sub)
        except ValueError:
            pass
    try:
        await websocket.close()
    except Exception:
        pass


@app.websocket("/containers/{id}/exec")
async def exec_ws(websocket: WebSocket, id: str):
    """
    Spawn a new process inside the container's working directory and stream
    its I/O over the WebSocket.

    Protocol:
      1. Client sends the first message as JSON: {"cmd": ["python3", "-c", "..."]}
      2. Subsequent messages are raw bytes forwarded to the process's stdin.
      3. Process stdout/stderr is sent back as raw bytes.
      4. WebSocket closes when the process exits or the client disconnects.
    """
    await websocket.accept()

    async with state.lock:
        c = _resolve(id)
        if c is None:
            await websocket.send_json({"error": f"not found: {id}"})
            await websocket.close(4004)
            return
        if c.state != State.RUNNING:
            await websocket.send_json({"error": f"container is {c.state.value}, not running"})
            await websocket.close(4009)
            return
        container_cwd = c.cwd

    try:
        first = await asyncio.wait_for(websocket.receive_json(), timeout=5.0)
    except (asyncio.TimeoutError, Exception):
        await websocket.close(1008)
        return

    cmd = first.get("cmd", [])
    if not cmd:
        await websocket.send_json({"error": "'cmd' is required"})
        await websocket.close(1008)
        return

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
            cwd=container_cwd,
            start_new_session=True,
        )
    except FileNotFoundError:
        await websocket.send_json({"error": f"executable not found: {cmd[0]}"})
        await websocket.close(1008)
        return

    async def forward_input():
        try:
            async for data in websocket.iter_bytes():
                proc.stdin.write(data)
                await proc.stdin.drain()
        except Exception:
            pass
        finally:
            try:
                proc.stdin.close()
            except Exception:
                pass

    async def forward_output():
        try:
            while True:
                chunk = await proc.stdout.read(4096)
                if not chunk:
                    break
                await websocket.send_bytes(chunk)
        except Exception:
            pass

    input_task  = asyncio.create_task(forward_input())
    output_task = asyncio.create_task(forward_output())

    done, pending = await asyncio.wait(
        {input_task, output_task}, return_when=asyncio.FIRST_COMPLETED
    )
    for task in pending:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, OSError):
        pass
    try:
        await asyncio.wait_for(proc.wait(), timeout=2.0)
    except asyncio.TimeoutError:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except (ProcessLookupError, OSError):
            pass
        await proc.wait()

    try:
        await websocket.close()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    import argparse
    parser = argparse.ArgumentParser(prog="orchestratord")
    parser.add_argument("--socket", default=SOCKET_PATH,
                        help=f"Unix socket path (default: {SOCKET_PATH})")
    args = parser.parse_args()

    try:
        os.unlink(args.socket)
    except FileNotFoundError:
        pass

    uvicorn.run(app, uds=args.socket, log_level="warning")


if __name__ == "__main__":
    main()
