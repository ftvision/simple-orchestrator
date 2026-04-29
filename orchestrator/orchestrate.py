"""
orchestrate.py — CLI (Typer + httpx + websockets rewrite).

Key differences from the stdlib version:
  - Typer replaces argparse: commands are plain functions with typed parameters.
  - httpx replaces the hand-rolled UnixHTTPConnection subclass.
  - websockets replaces the manual HTTP 101 upgrade loop for attach and exec.
  - Rich (bundled with Typer) renders the ps table.
"""

import asyncio
import json
import socket
import sys
from datetime import datetime

import httpx
import typer
import websockets
import websockets.exceptions
from rich.console import Console
from rich.table import Table

from shared import SOCKET_PATH

app     = typer.Typer(add_completion=False)
console = Console()


# ---------------------------------------------------------------------------
# HTTP client over Unix socket
# ---------------------------------------------------------------------------

def _client() -> httpx.Client:
    """httpx client wired to the daemon's Unix socket — no TCP involved."""
    return httpx.Client(
        transport=httpx.HTTPTransport(uds=SOCKET_PATH),
        base_url="http://localhost",
    )


def _check(resp: httpx.Response):
    """Print the error field and exit on non-2xx responses."""
    if resp.is_success:
        return
    try:
        msg = resp.json().get("error", resp.text)
    except Exception:
        msg = resp.text
    print(f"error: {msg}", file=sys.stderr)
    raise typer.Exit(1)


def _handle_connect_error():
    print(f"error: daemon not running (no socket at {SOCKET_PATH})", file=sys.stderr)
    raise typer.Exit(1)


# ---------------------------------------------------------------------------
# Display helpers
# ---------------------------------------------------------------------------

def _ago(iso: str | None) -> str:
    if iso is None:
        return "-"
    secs = int((datetime.now() - datetime.fromisoformat(iso)).total_seconds())
    if secs < 60:   return f"{secs}s"
    if secs < 3600: return f"{secs // 60}m"
    return f"{secs // 3600}h"


def _cmd_str(cmd: list[str], max_len: int = 26) -> str:
    s = " ".join(cmd)
    return s if len(s) <= max_len else s[:max_len - 1] + "…"


def _strip_sep(cmd: list[str]) -> list[str]:
    """Drop a leading '--' so users can write `run --name foo -- sleep 5`."""
    return cmd[1:] if cmd and cmd[0] == "--" else cmd


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

@app.command()
def ping():
    """Check if the daemon is running."""
    try:
        with _client() as c:
            _check(c.get("/ping"))
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    print("daemon is up")


@app.command()
def ps(all: bool = typer.Option(False, "--all", "-a", help="include exited containers")):
    """List containers (default: running and paused only)."""
    try:
        with _client() as c:
            resp = c.get("/containers", params={"all": "1" if all else "0"})
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    data = resp.json()
    if not data:
        print("no containers")
        return
    table = Table("ID", "NAME", "STATE", "PID", "AGE", "COMMAND", box=None,
                  header_style="bold")
    for ct in data:
        table.add_row(
            ct["id"][:12],
            ct["name"][:18],
            ct["state"],
            str(ct["pid"] or "-"),
            _ago(ct["created_at"]),
            _cmd_str(ct["cmd"]),
        )
    console.print(table)


@app.command()
def run(
    name: str       = typer.Option(..., "--name", help="container name"),
    cmd:  list[str] = typer.Argument(..., help="command to run"),
):
    """Create and start a container."""
    cmd = _strip_sep(cmd)
    if not cmd:
        print("error: a command is required", file=sys.stderr); raise typer.Exit(1)
    try:
        with _client() as c:
            resp = c.post("/containers/run", json={"name": name, "cmd": cmd})
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    print(resp.json()["id"])


@app.command()
def create(
    name: str       = typer.Option(..., "--name", help="container name"),
    cmd:  list[str] = typer.Argument(..., help="command (not started yet)"),
):
    """Create a container without starting it."""
    cmd = _strip_sep(cmd)
    if not cmd:
        print("error: a command is required", file=sys.stderr); raise typer.Exit(1)
    try:
        with _client() as c:
            resp = c.post("/containers/create", json={"name": name, "cmd": cmd})
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    print(resp.json()["id"])


@app.command()
def start(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Start a created or exited container."""
    try:
        with _client() as c:
            resp = c.post(f"/containers/{id}/start")
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    d = resp.json()
    print(f"started {d['id'][:12]}  (pid {d['pid']})")


@app.command()
def stop(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Stop a running container (SIGTERM → wait → SIGKILL)."""
    try:
        with _client() as c:
            resp = c.post(f"/containers/{id}/stop", timeout=15.0)
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    d = resp.json()
    print(f"stopped {d['id'][:12]}  (exit {d['exit_code']})")


@app.command()
def rm(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Remove a stopped container."""
    try:
        with _client() as c:
            resp = c.delete(f"/containers/{id}")
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    print(f"removed {resp.json()['id'][:12]}")


@app.command()
def inspect(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Show full container detail as JSON."""
    try:
        with _client() as c:
            resp = c.get(f"/containers/{id}")
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    print(json.dumps(resp.json(), indent=2))


@app.command()
def logs(
    id:     str  = typer.Argument(..., metavar="ID|NAME"),
    follow: bool = typer.Option(False, "-f", "--follow", help="stream output"),
):
    """Fetch container output."""
    if not follow:
        try:
            with _client() as c:
                resp = c.get(f"/containers/{id}/logs")
        except (httpx.ConnectError, FileNotFoundError):
            _handle_connect_error()
        _check(resp)
        for line in resp.json()["lines"]:
            print(line)
        return

    # Follow: httpx streaming response — iter_lines() decodes the plain-text
    # stream one line at a time as each chunk arrives from the server.
    try:
        with _client() as client:
            with client.stream("GET", f"/containers/{id}/logs",
                               params={"follow": "1"}) as resp:
                _check(resp)
                try:
                    for line in resp.iter_lines():
                        print(line)
                except KeyboardInterrupt:
                    pass
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()


@app.command()
def pause(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Freeze a running container (SIGSTOP)."""
    try:
        with _client() as c:
            resp = c.post(f"/containers/{id}/pause")
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    print(f"paused {resp.json()['id'][:12]}")


@app.command()
def unpause(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Resume a paused container (SIGCONT)."""
    try:
        with _client() as c:
            resp = c.post(f"/containers/{id}/unpause")
    except (httpx.ConnectError, FileNotFoundError):
        _handle_connect_error()
    _check(resp)
    print(f"unpaused {resp.json()['id'][:12]}")


# ---------------------------------------------------------------------------
# WebSocket interactive session (attach / exec)
# ---------------------------------------------------------------------------

async def _ws_stream(path: str, first_msg: dict | None = None):
    """
    Open a WebSocket to the daemon over the Unix socket and bridge
    stdin/stdout bidirectionally.

    `first_msg` is sent as JSON before switching to raw bytes — used by
    exec to deliver the command before streaming starts.

    stdin is put into raw mode when it is a TTY so interactive programs
    receive keystrokes without waiting for Enter.
    """
    # websockets.connect accepts a pre-connected socket via sock=, which lets
    # us reuse the same Unix socket transport as the rest of the CLI.
    raw_sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        raw_sock.connect(SOCKET_PATH)
    except (ConnectionRefusedError, FileNotFoundError):
        _handle_connect_error()

    is_tty  = sys.stdin.isatty()
    old_tty = None

    try:
        async with websockets.connect(
            f"ws://localhost{path}",
            sock=raw_sock,
            # Don't let websockets close the raw socket on __aexit__ —
            # we handle that in the finally block below.
            close_timeout=2,
        ) as ws:
            if first_msg is not None:
                await ws.send(json.dumps(first_msg))

            # Check for an immediate error reply from the server
            # (container not found / wrong state).
            # We use a short peek — if the server closes immediately after
            # sending JSON the receive will return that JSON, not bytes.
            if is_tty:
                import tty, termios
                old_tty = termios.tcgetattr(sys.stdin.fileno())
                tty.setraw(sys.stdin.fileno())

            loop = asyncio.get_event_loop()

            async def send_stdin():
                try:
                    while True:
                        # run_in_executor lets us read blocking stdin without
                        # stalling the event loop.
                        data = await loop.run_in_executor(
                            None, sys.stdin.buffer.read1, 4096
                        )
                        if not data:
                            # Notify the server that stdin is closed so it can
                            # deliver EOF to the exec'd process and flush output.
                            await ws.send(json.dumps({"stdin_eof": True}).encode())
                            break
                        await ws.send(data)
                except Exception:
                    pass

            async def recv_output():
                try:
                    async for msg in ws:
                        data = msg if isinstance(msg, bytes) else msg.encode()
                        # An immediate JSON error from the server arrives here
                        try:
                            err = json.loads(data)
                            if isinstance(err, dict) and "error" in err:
                                if is_tty and old_tty:
                                    import termios
                                    termios.tcsetattr(sys.stdin.fileno(),
                                                      termios.TCSADRAIN, old_tty)
                                    old_tty = None
                                print(f"error: {err['error']}", file=sys.stderr)
                                return
                        except (json.JSONDecodeError, UnicodeDecodeError):
                            pass
                        sys.stdout.buffer.write(data)
                        sys.stdout.buffer.flush()
                except websockets.exceptions.ConnectionClosed:
                    pass

            send_task = asyncio.create_task(send_stdin())
            recv_task = asyncio.create_task(recv_output())

            done, pending = await asyncio.wait(
                {send_task, recv_task}, return_when=asyncio.FIRST_COMPLETED
            )
            if recv_task in done:
                # Server closed — cancel stdin forwarding.
                for task in pending:
                    task.cancel()
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):
                        pass
            else:
                # Stdin EOF — wait for any remaining output the server sends
                # before it closes the WebSocket (e.g. final output of `cat`).
                try:
                    await asyncio.wait_for(recv_task, timeout=10.0)
                except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
                    recv_task.cancel()
                    try:
                        await recv_task
                    except (asyncio.CancelledError, Exception):
                        pass

    except websockets.exceptions.ConnectionClosed as e:
        if e.code in (4004, 4009):
            print(f"error: {e.reason}", file=sys.stderr)
    finally:
        if is_tty and old_tty is not None:
            import termios
            termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, old_tty)
        try:
            raw_sock.close()
        except OSError:
            pass


@app.command()
def attach(id: str = typer.Argument(..., metavar="ID|NAME")):
    """Connect stdin/stdout to a running container."""
    asyncio.run(_ws_stream(f"/containers/{id}/attach"))


@app.command("exec")
def exec_cmd(
    id:  str       = typer.Argument(..., metavar="ID|NAME"),
    cmd: list[str] = typer.Argument(...),
):
    """Run a command inside a running container."""
    cmd = _strip_sep(cmd)
    if not cmd:
        print("error: a command is required", file=sys.stderr); raise typer.Exit(1)
    asyncio.run(_ws_stream(f"/containers/{id}/exec", first_msg={"cmd": cmd}))


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    app()


if __name__ == "__main__":
    main()
