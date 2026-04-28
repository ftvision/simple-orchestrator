"""
orchestrate.py — the CLI.

Stateless: every command opens a fresh connection to the daemon, sends one
HTTP request, prints the response, and exits.  No local state is kept.

The only non-obvious piece is UnixHTTPConnection — Python's http.client
normally dials a TCP address; we subclass it to dial a Unix socket instead.
Everything above that layer (request building, header parsing, body reading)
is unchanged stdlib code.

Phase 2 adds: ps, run, create, start, stop, rm, inspect.
Phase 3 adds: logs, logs -f (chunked stream via readline()).
Phase 4 adds: attach, exec (HTTP upgrade to raw bidirectional socket).
"""

import argparse
import http.client
import json
import socket
import sys
from datetime import datetime

from shared import SOCKET_PATH


# ---------------------------------------------------------------------------
# Unix socket HTTP client
# ---------------------------------------------------------------------------

class UnixHTTPConnection(http.client.HTTPConnection):
    """
    HTTPConnection that connects over a Unix domain socket instead of TCP.

    http.client.HTTPConnection.connect() normally does:
        self.sock = socket.create_connection((self.host, self.port), ...)
    We override connect() to open an AF_UNIX socket to a filesystem path
    instead.  The rest of HTTPConnection — request serialisation, response
    parsing, chunked transfer, etc. — is reused unchanged.
    """

    def __init__(self, socket_path: str):
        # HTTPConnection requires a host string even though we won't use it
        # for DNS or TCP.  It ends up in the Host: header, which the daemon
        # ignores, but omitting it would raise an error inside http.client.
        super().__init__("localhost")
        self._socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self._socket_path)


# ---------------------------------------------------------------------------
# Low-level request helper
# ---------------------------------------------------------------------------

def request(method: str, path: str, body: dict | None = None) -> tuple[int, dict | list]:
    """
    Send one HTTP request to the daemon and return (status_code, parsed_body).

    Raises SystemExit if the daemon is not reachable — callers don't need to
    handle connection errors individually.
    """
    conn = UnixHTTPConnection(SOCKET_PATH)

    headers = {}
    encoded = None
    if body is not None:
        encoded = json.dumps(body).encode()
        headers["Content-Type"]   = "application/json"
        # http.client doesn't set Content-Length automatically for bytes bodies.
        headers["Content-Length"] = str(len(encoded))

    try:
        conn.request(method, path, body=encoded, headers=headers)
        resp = conn.getresponse()
        data = json.loads(resp.read().decode())
        return resp.status, data
    except (ConnectionRefusedError, FileNotFoundError):
        # FileNotFoundError   — socket file doesn't exist (daemon never started)
        # ConnectionRefusedError — socket exists but nothing is listening
        print(f"error: daemon not running (no socket at {SOCKET_PATH})", file=sys.stderr)
        sys.exit(1)


# ---------------------------------------------------------------------------
# Output helpers
# ---------------------------------------------------------------------------

def _ago(iso: str | None) -> str:
    """Convert an ISO timestamp to a compact elapsed string ('5s', '3m', '2h')."""
    if iso is None:
        return "-"
    secs = int((datetime.now() - datetime.fromisoformat(iso)).total_seconds())
    if secs < 60:   return f"{secs}s"
    if secs < 3600: return f"{secs // 60}m"
    return f"{secs // 3600}h"

def _cmd_str(cmd: list[str], max_len: int = 24) -> str:
    """Truncate a command list to a display string."""
    s = " ".join(cmd)
    return s if len(s) <= max_len else s[:max_len - 1] + "…"

def _err(data: dict) -> str:
    return data.get("error", json.dumps(data))


# ---------------------------------------------------------------------------
# Command implementations
# ---------------------------------------------------------------------------

def cmd_ping(args):
    """GET /ping — verify the daemon is up and responding."""
    status, data = request("GET", "/ping")
    if status == 200:
        print("daemon is up")
    else:
        print(f"unexpected {status}: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_ps(args):
    """GET /containers[?all=1] — tabular list of containers."""
    path = "/containers?all=1" if args.all else "/containers"
    status, data = request("GET", path)
    if status != 200:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)

    if not data:
        print("no containers")
        return

    # Column widths chosen to fit typical values without truncating IDs/names.
    fmt = "{:<13}  {:<18}  {:<10}  {:<7}  {:<6}  {}"
    print(fmt.format("ID", "NAME", "STATE", "PID", "AGE", "COMMAND"))
    for c in data:
        print(fmt.format(
            c["id"][:12],
            c["name"][:18],
            c["state"],
            str(c["pid"] or "-"),
            _ago(c["created_at"]),
            _cmd_str(c["cmd"]),
        ))


def cmd_run(args):
    """POST /containers/run — create and immediately start a container."""
    cmd = _strip_sep(args.cmd)
    if not cmd:
        print("error: a command is required after the name", file=sys.stderr)
        sys.exit(1)
    status, data = request("POST", "/containers/run", {"name": args.name, "cmd": cmd})
    if status == 201:
        print(data["id"])
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_create(args):
    """POST /containers/create — allocate a container without starting it."""
    cmd = _strip_sep(args.cmd)
    if not cmd:
        print("error: a command is required after the name", file=sys.stderr)
        sys.exit(1)
    status, data = request("POST", "/containers/create", {"name": args.name, "cmd": cmd})
    if status == 201:
        print(data["id"])
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_start(args):
    """POST /containers/{id}/start — fork the process."""
    status, data = request("POST", f"/containers/{args.id}/start")
    if status == 200:
        print(f"started {data['id'][:12]}  (pid {data['pid']})")
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_stop(args):
    """POST /containers/{id}/stop — SIGTERM → wait → SIGKILL."""
    status, data = request("POST", f"/containers/{args.id}/stop")
    if status == 200:
        print(f"stopped {data['id'][:12]}  (exit {data['exit_code']})")
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_rm(args):
    """DELETE /containers/{id} — remove a stopped container."""
    status, data = request("DELETE", f"/containers/{args.id}")
    if status == 200:
        print(f"removed {data['id'][:12]}")
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_inspect(args):
    """GET /containers/{id} — dump full container JSON."""
    status, data = request("GET", f"/containers/{args.id}")
    if status == 200:
        print(json.dumps(data, indent=2))
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_logs(args):
    """GET /containers/{id}/logs — print buffered output, optionally follow."""
    if not args.follow:
        status, data = request("GET", f"/containers/{args.id}/logs")
        if status != 200:
            print(f"error: {_err(data)}", file=sys.stderr)
            sys.exit(1)
        for line in data["lines"]:
            print(line)
        return

    # Follow mode: the daemon streams plain text via HTTP chunked transfer
    # encoding.  We open a raw connection (bypassing request(), which calls
    # resp.read() eagerly and would block until the process exits) and call
    # resp.readline() to get one line at a time as each chunk arrives.
    #
    # http.client.HTTPResponse decodes chunked framing transparently, so
    # readline() sees plain "\n"-terminated lines with no hex size prefixes.
    conn = UnixHTTPConnection(SOCKET_PATH)
    try:
        conn.request("GET", f"/containers/{args.id}/logs?follow=1")
        resp = conn.getresponse()
    except (ConnectionRefusedError, FileNotFoundError):
        print(f"error: daemon not running (no socket at {SOCKET_PATH})", file=sys.stderr)
        sys.exit(1)

    if resp.status != 200:
        print(f"error: {_err(json.loads(resp.read()))}", file=sys.stderr)
        sys.exit(1)

    try:
        while True:
            line = resp.readline()
            if not line:   # empty bytes = server closed the stream (process exited)
                break
            sys.stdout.buffer.write(line)
            sys.stdout.buffer.flush()
    except KeyboardInterrupt:
        pass   # Ctrl-C is the normal way to stop following


def cmd_pause(args):
    """POST /containers/{id}/pause — freeze with SIGSTOP."""
    status, data = request("POST", f"/containers/{args.id}/pause")
    if status == 200:
        print(f"paused {data['id'][:12]}")
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def cmd_unpause(args):
    """POST /containers/{id}/unpause — resume with SIGCONT."""
    status, data = request("POST", f"/containers/{args.id}/unpause")
    if status == 200:
        print(f"unpaused {data['id'][:12]}")
    else:
        print(f"error: {_err(data)}", file=sys.stderr)
        sys.exit(1)


def _upgrade_and_stream(method: str, path: str, body: dict | None = None):
    """
    Send an HTTP request with Upgrade: tcp, confirm 101, then enter raw I/O.
    Used by both `attach` and `exec`.

    We bypass UnixHTTPConnection / http.client here because http.client
    buffers the socket internally.  If it reads ahead past the response
    headers it would silently discard the first bytes of the raw stream.
    Instead we send the request manually and control exactly how much we
    read before handing the socket to the I/O loop.

    After the 101, if stdin is a TTY it is put into raw mode so interactive
    programs receive keystrokes immediately rather than line-buffered input.
    Ctrl-C is forwarded to the remote process as the byte 0x03 instead of
    raising KeyboardInterrupt locally — exit by closing stdin (Ctrl-D) or
    waiting for the remote process to finish.
    """
    import select as sel

    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.connect(SOCKET_PATH)
    except (ConnectionRefusedError, FileNotFoundError):
        print(f"error: daemon not running (no socket at {SOCKET_PATH})", file=sys.stderr)
        sys.exit(1)

    # Build the HTTP request as raw bytes.  We include the Upgrade headers
    # so the daemon knows to switch protocols after sending 101.
    hdrs = "Upgrade: tcp\r\nConnection: Upgrade\r\n"
    body_bytes = b""
    if body is not None:
        body_bytes = json.dumps(body).encode()
        hdrs += f"Content-Type: application/json\r\nContent-Length: {len(body_bytes)}\r\n"

    raw_request = (
        f"{method} {path} HTTP/1.1\r\nHost: localhost\r\n{hdrs}\r\n"
    ).encode() + body_bytes
    sock.sendall(raw_request)

    # Read bytes until we have the complete response headers (\r\n\r\n).
    # On a local Unix socket this arrives in one or two recvs at most.
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            print("error: connection closed before upgrade", file=sys.stderr)
            sys.exit(1)
        buf += chunk

    status_line = buf.split(b"\r\n")[0]
    header_end  = buf.index(b"\r\n\r\n") + 4

    if b"101" not in status_line:
        try:
            data = json.loads(buf[header_end:])
            print(f"error: {_err(data)}", file=sys.stderr)
        except Exception:
            print(f"error: {status_line.decode()}", file=sys.stderr)
        sock.close()
        sys.exit(1)

    # Any bytes that arrived after the headers are the start of the stream.
    # Write them immediately so we don't lose them.
    leftover = buf[header_end:]
    if leftover:
        sys.stdout.buffer.write(leftover)
        sys.stdout.buffer.flush()

    # Switch stdin to raw mode if it is a TTY.  This lets interactive
    # programs (shells, REPLs) receive each keystroke without waiting for
    # Enter, and passes control characters through to the remote side.
    is_tty  = sys.stdin.isatty()
    old_tty = None
    if is_tty:
        import tty, termios
        old_tty = termios.tcgetattr(sys.stdin.fileno())
        tty.setraw(sys.stdin.fileno())

    # Track stdin separately: when it reaches EOF we stop sending input but
    # keep reading the socket until the server closes it.  Without this,
    # running exec non-interactively (stdin = /dev/null or a pipe at EOF)
    # would exit the loop before receiving any output from the process.
    stdin_open = True
    try:
        while True:
            watch = [sock] + ([sys.stdin.buffer] if stdin_open else [])
            readable, _, _ = sel.select(watch, [], [], 1.0)

            if sys.stdin.buffer in readable:
                data = sys.stdin.buffer.read1(4096)
                if not data:               # EOF / Ctrl-D
                    stdin_open = False
                    # Signal the daemon that no more input is coming.  Without
                    # this, the daemon's recv() never returns empty bytes, so
                    # forward_input never closes proc.stdin, and commands like
                    # `cat` wait forever for EOF instead of printing their output.
                    sock.shutdown(socket.SHUT_WR)
                else:
                    sock.sendall(data)

            if sock in readable:
                data = sock.recv(4096)
                if not data:               # server closed the connection
                    break
                sys.stdout.buffer.write(data)
                sys.stdout.buffer.flush()

    except KeyboardInterrupt:
        pass
    finally:
        if is_tty and old_tty is not None:
            import termios
            termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, old_tty)
        sock.close()


def cmd_attach(args):
    """GET /containers/{id}/attach — connect stdin/stdout to a running container."""
    _upgrade_and_stream("GET", f"/containers/{args.id}/attach")


def cmd_exec(args):
    """POST /containers/{id}/exec — run a new command inside a running container."""
    cmd = _strip_sep(args.cmd)
    if not cmd:
        print("error: a command is required", file=sys.stderr)
        sys.exit(1)
    _upgrade_and_stream("POST", f"/containers/{args.id}/exec", {"cmd": cmd})


# ---------------------------------------------------------------------------
# Argument parsing helpers
# ---------------------------------------------------------------------------

def _strip_sep(cmd: list[str]) -> list[str]:
    """
    Remove a leading '--' separator if present.

    argparse REMAINDER captures `-- sleep 5` as ['--', 'sleep', '5'].
    Stripping '--' lets users write either form:
        orchestrate run --name foo sleep 5
        orchestrate run --name foo -- sleep 5   (needed when cmd starts with -)
    """
    if cmd and cmd[0] == "--":
        return cmd[1:]
    return cmd


# ---------------------------------------------------------------------------
# CLI wiring
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="orchestrate",
        description="CLI for orchestratord — a Docker-like process manager.",
    )
    sub = parser.add_subparsers(dest="command", metavar="<command>")
    sub.required = True

    # ping
    p = sub.add_parser("ping", help="check if the daemon is running")
    p.set_defaults(func=cmd_ping)

    # ps [-a]
    p = sub.add_parser("ps", help="list containers (default: running + paused only)")
    p.add_argument("-a", "--all", action="store_true", help="show all containers including exited")
    p.set_defaults(func=cmd_ps)

    # run --name NAME [--] cmd [args...]
    p = sub.add_parser("run", help="create and start a container")
    p.add_argument("--name", required=True, metavar="NAME")
    # REMAINDER captures everything after flags, including args starting with '-'
    p.add_argument("cmd", nargs=argparse.REMAINDER, metavar="cmd")
    p.set_defaults(func=cmd_run)

    # create --name NAME [--] cmd [args...]
    p = sub.add_parser("create", help="create a container without starting it")
    p.add_argument("--name", required=True, metavar="NAME")
    p.add_argument("cmd", nargs=argparse.REMAINDER, metavar="cmd")
    p.set_defaults(func=cmd_create)

    # start ID|NAME
    p = sub.add_parser("start", help="start a created or exited container")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_start)

    # stop ID|NAME
    p = sub.add_parser("stop", help="stop a running container (SIGTERM → SIGKILL)")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_stop)

    # rm ID|NAME
    p = sub.add_parser("rm", help="remove a stopped container")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_rm)

    # inspect ID|NAME
    p = sub.add_parser("inspect", help="show full container detail as JSON")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_inspect)

    # logs [-f] ID|NAME
    p = sub.add_parser("logs", help="fetch container output")
    p.add_argument("-f", "--follow", action="store_true", help="stream output until process exits")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_logs)

    # pause / unpause
    p = sub.add_parser("pause", help="freeze a running container (SIGSTOP)")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_pause)

    p = sub.add_parser("unpause", help="resume a paused container (SIGCONT)")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_unpause)

    # attach ID|NAME
    p = sub.add_parser("attach", help="connect stdin/stdout to a running container")
    p.add_argument("id", metavar="ID|NAME")
    p.set_defaults(func=cmd_attach)

    # exec ID|NAME [--] cmd [args...]
    p = sub.add_parser("exec", help="run a command inside a running container")
    p.add_argument("id", metavar="ID|NAME")
    p.add_argument("cmd", nargs=argparse.REMAINDER, metavar="cmd")
    p.set_defaults(func=cmd_exec)

    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
