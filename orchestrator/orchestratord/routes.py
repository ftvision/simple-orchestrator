import asyncio
import json
import os
import shutil
import signal
from datetime import datetime

from fastapi import FastAPI, HTTPException, WebSocket
from fastapi.responses import StreamingResponse
from pydantic import BaseModel

from shared import State, generate_id
from orchestratord.lifecycle import lifespan
from orchestratord.models import Container, out, resolve, state
from orchestratord.process import launch, persist_meta

app = FastAPI(lifespan=lifespan)


class CreateBody(BaseModel):
    name: str
    cmd:  list[str]


# ---------------------------------------------------------------------------
# Simple request/response
# ---------------------------------------------------------------------------

@app.get("/ping")
def ping():
    return {"status": "ok"}


@app.get("/containers")
async def list_containers(all: bool = False):
    active = {State.RUNNING, State.PAUSED}
    async with state.lock:
        return [
            out(c) for c in state.containers.values()
            if all or c.state in active
        ]


@app.get("/containers/{id}")
async def inspect(id: str):
    async with state.lock:
        c = resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        return out(c)


@app.post("/containers/create", status_code=201)
async def create(body: CreateBody):
    async with state.lock:
        if any(c.name == body.name for c in state.containers.values()):
            raise HTTPException(409, f"name '{body.name}' already in use")
        c = Container(
            id=generate_id(), name=body.name, cmd=body.cmd,
            state=State.CREATED, created_at=datetime.now(),
        )
        persist_meta(c)
        state.containers[c.id] = c
        return out(c)


@app.post("/containers/run", status_code=201)
async def run(body: CreateBody):
    async with state.lock:
        if any(c.name == body.name for c in state.containers.values()):
            raise HTTPException(409, f"name '{body.name}' already in use")
        c = Container(
            id=generate_id(), name=body.name, cmd=body.cmd,
            state=State.CREATED, created_at=datetime.now(),
        )
        persist_meta(c)
        state.containers[c.id] = c
        await launch(c)
        return out(c)


@app.post("/containers/{id}/start")
async def start(id: str):
    async with state.lock:
        c = resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state not in (State.CREATED, State.EXITED):
            raise HTTPException(409, f"cannot start: container is {c.state.value}")
        await launch(c)
        return out(c)


@app.post("/containers/{id}/stop")
async def stop(id: str):
    async with state.lock:
        c = resolve(id)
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

    exit_code = -1
    if shim_dir is not None:
        try:
            exit_code = int((shim_dir / "exit").read_text().strip())
        except (FileNotFoundError, ValueError):
            pass
    if exit_code == -1 and shim_proc is not None and shim_proc.returncode is not None:
        exit_code = shim_proc.returncode

    async with state.lock:
        c = resolve(id)
        if c is None:
            raise HTTPException(404, "container disappeared during stop")
        c.state     = State.EXITED
        c.exit_code = exit_code
        c.exited_at = datetime.now()
        c.pid       = None
        return out(c)


@app.delete("/containers/{id}")
async def rm(id: str):
    async with state.lock:
        c = resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state in (State.RUNNING, State.PAUSED):
            raise HTTPException(409, "stop the container before removing it")
        del state.containers[c.id]
    result = out(c)
    if c.shim_dir and c.shim_dir.exists():
        shutil.rmtree(c.shim_dir, ignore_errors=True)
    return result


@app.post("/containers/{id}/pause")
async def pause(id: str):
    async with state.lock:
        c = resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state != State.RUNNING:
            raise HTTPException(409, f"cannot pause: container is {c.state.value}")
        os.killpg(c.pid, signal.SIGSTOP)
        c.state = State.PAUSED
        return out(c)


@app.post("/containers/{id}/unpause")
async def unpause(id: str):
    async with state.lock:
        c = resolve(id)
        if c is None:
            raise HTTPException(404, f"not found: {id}")
        if c.state != State.PAUSED:
            raise HTTPException(409, f"cannot unpause: container is {c.state.value}")
        os.killpg(c.pid, signal.SIGCONT)
        c.state = State.RUNNING
        return out(c)


# ---------------------------------------------------------------------------
# Streaming logs
# ---------------------------------------------------------------------------

@app.get("/containers/{id}/logs")
async def logs(id: str, follow: bool = False):
    async with state.lock:
        c = resolve(id)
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
# WebSocket: attach and exec
# ---------------------------------------------------------------------------

@app.websocket("/containers/{id}/attach")
async def attach(websocket: WebSocket, id: str):
    """
    Bridge the client's stdin/stdout to a running container's stdio.

    Output is delivered via the _attach_subs fan-out queue so this handler
    never races with tail_log over the log file.  Stdin is forwarded by
    opening a connection to the shim's Unix socket.
    """
    await websocket.accept()

    async with state.lock:
        c = resolve(id)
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
        c = resolve(id)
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
                try:
                    msg = json.loads(data)
                    if isinstance(msg, dict) and msg.get("stdin_eof"):
                        break
                except (json.JSONDecodeError, UnicodeDecodeError):
                    pass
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
    if output_task in done:
        # Output finished first — cancel stdin forwarding.
        for task in pending:
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
    else:
        # Stdin EOF sentinel received — wait for remaining output before closing.
        try:
            await asyncio.wait_for(output_task, timeout=10.0)
        except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
            output_task.cancel()
            try:
                await output_task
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
