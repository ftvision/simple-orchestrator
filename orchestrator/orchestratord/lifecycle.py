import asyncio
import json
import os
import signal
import sys
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

from shared import State
from orchestratord.models import Container, state
from orchestratord.process import SHIM_STATE_BASE, tail_log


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
        asyncio.create_task(tail_log(c))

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
            deadline = asyncio.get_event_loop().time() + timeout
            while asyncio.get_event_loop().time() < deadline:
                if c.shim_dir and (c.shim_dir / "exit").exists():
                    return
                await asyncio.sleep(0.1)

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


@asynccontextmanager
async def lifespan(app):
    await _recover_containers()
    reaper = asyncio.create_task(_run_reaper())
    yield
    reaper.cancel()
    await _stop_all_containers()
