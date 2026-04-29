import asyncio
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from shared import State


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


def out(c: Container) -> dict:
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


@dataclass
class ServerState:
    containers: dict[str, Container] = field(default_factory=dict)
    lock:       asyncio.Lock         = field(default_factory=asyncio.Lock)


state = ServerState()


def resolve(id_or_name: str) -> Container | None:
    """Prefix/name lookup. Must be called with state.lock held."""
    cs = state.containers
    if id_or_name in cs:
        return cs[id_or_name]
    prefix = [c for cid, c in cs.items() if cid.startswith(id_or_name)]
    if len(prefix) == 1:
        return prefix[0]
    named = [c for c in cs.values() if c.name == id_or_name]
    return named[0] if len(named) == 1 else None
