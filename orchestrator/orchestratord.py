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
  - asyncio.create_task replaces daemon threads for the reaper and log reader.
  - Graceful shutdown lives in FastAPI's lifespan context instead of a
    SIGTERM signal handler.
"""

import asyncio
import os
import signal
import sys
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime

import uvicorn
from fastapi import FastAPI, HTTPException, Query, WebSocket
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from shared import SOCKET_PATH, State, generate_id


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
    pid:        int | None                        = None
    proc:       asyncio.subprocess.Process | None = None
    started_at: datetime | None                   = None
    exited_at:  datetime | None                   = None
    exit_code:  int | None                        = None
    cwd:        str | None                        = None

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
# Process management
# ---------------------------------------------------------------------------

async def _log_reader(c: Container, proc: asyncio.subprocess.Process):
    """
    Drain the process's stdout+stderr into c.stdout_log.

    Runs as an asyncio Task (not a thread) — awaiting readline() yields
    control back to the event loop while waiting for output.  When the pipe
    closes (process exited), sets log_closed and notifies all waiters.
    """
    try:
        while True:
            line = await proc.stdout.readline()
            if not line:
                break
            text = line.decode(errors="replace").rstrip("\n")
            async with c.log_cond:
                c.stdout_log.append(text)
                c.log_cond.notify_all()
                for q in c._attach_subs:
                    q.put_nowait(text)   # unbounded queue; put_nowait never blocks
    finally:
        async with c.log_cond:
            c.log_closed = True
            c.log_cond.notify_all()
            for q in c._attach_subs:
                q.put_nowait(None)   # EOF sentinel for every attached client


async def _launch(c: Container):
    """
    Fork the managed process and start its log-reader task.
    Must be called while state.lock is held.
    """
    c.cwd = os.getcwd()
    proc = await asyncio.create_subprocess_exec(
        *c.cmd,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        start_new_session=True,   # own process group for killpg
    )
    c.proc       = proc
    c.pid        = proc.pid
    c.state      = State.RUNNING
    c.started_at = datetime.now()
    c.exit_code  = None
    c.exited_at  = None
    c.log_closed = False

    asyncio.create_task(_log_reader(c, proc))


# ---------------------------------------------------------------------------
# Reaper
# ---------------------------------------------------------------------------

async def _run_reaper():
    """Detect containers whose process exited without an explicit stop call."""
    while True:
        await asyncio.sleep(0.5)
        async with state.lock:
            for c in state.containers.values():
                if c.state == State.RUNNING and c.proc is not None:
                    rc = c.proc.returncode   # None if still running
                    if rc is not None:
                        c.state     = State.EXITED
                        c.exit_code = rc
                        c.exited_at = datetime.now()
                        c.pid       = None


# ---------------------------------------------------------------------------
# Graceful shutdown
# ---------------------------------------------------------------------------

async def _stop_all_containers(timeout: float = 5.0):
    """SIGTERM every running/paused container; SIGKILL stragglers after timeout."""
    async with state.lock:
        active = [
            (c, c.proc) for c in state.containers.values()
            if c.state in (State.RUNNING, State.PAUSED) and c.proc is not None
        ]

    if not active:
        return

    print(f"[daemon] stopping {len(active)} container(s)...", file=sys.stderr)

    for c, proc in active:
        try:
            if c.state == State.PAUSED:
                os.killpg(proc.pid, signal.SIGCONT)
            os.killpg(proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    # Wait for all concurrently — much faster than sequential waits
    async def _wait(proc):
        try:
            await asyncio.wait_for(proc.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            pass

    await asyncio.gather(*[_wait(proc) for _, proc in active], return_exceptions=True)

    for c, proc in active:
        if proc.returncode is None:
            print(f"[daemon] killing {c.id} ({c.name})", file=sys.stderr)
            try:
                os.killpg(proc.pid, signal.SIGKILL)
                await proc.wait()
            except (ProcessLookupError, OSError):
                pass


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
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
    # Validate and grab proc outside the slow wait — don't hold the lock
    # while waiting up to 5 s for the process to exit.
    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state not in (State.RUNNING, State.PAUSED):
            raise HTTPException(409, f"container is {c.state.value}, not stoppable")
        was_paused = c.state == State.PAUSED
        proc = c.proc

    if was_paused:
        try:
            os.killpg(proc.pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        await asyncio.wait_for(proc.wait(), timeout=5.0)
    except asyncio.TimeoutError:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        await proc.wait()

    async with state.lock:
        c = _resolve(id)
        if c is None:
            raise HTTPException(404, "container disappeared during stop")
        c.state     = State.EXITED
        c.exit_code = proc.returncode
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
        return _out(c)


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
                    # wait_for releases the lock while sleeping and reacquires
                    # when the predicate becomes True — same semantics as the
                    # threading.Condition version but cooperative.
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
            pass   # client disconnected

    return StreamingResponse(_stream(), media_type="text/plain")


# ---------------------------------------------------------------------------
# Routes — WebSocket (replaces HTTP 101 upgrade)
# ---------------------------------------------------------------------------

@app.websocket("/containers/{id}/attach")
async def attach(websocket: WebSocket, id: str):
    """
    Bridge the client's stdin/stdout to a running container's stdio.

    Output is delivered via the _attach_subs fan-out queue so this handler
    never races with _log_reader over proc.stdout.  The container keeps
    running when the client disconnects — reconnect with another attach.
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

    sub = asyncio.Queue()
    async with c.log_cond:
        c._attach_subs.append(sub)

    async def forward_input():
        try:
            async for data in websocket.iter_bytes():
                if c.proc and c.proc.stdin:
                    c.proc.stdin.write(data)
                    await c.proc.stdin.drain()
        except Exception:
            pass
        finally:
            sub.put_nowait(None)   # unblock forward_output if client disconnects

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

    # Remove a stale socket file so uvicorn's bind succeeds after a crash.
    try:
        os.unlink(args.socket)
    except FileNotFoundError:
        pass

    uvicorn.run(app, uds=args.socket, log_level="warning")


if __name__ == "__main__":
    main()
