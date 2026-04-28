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


# TODO Phase 4: cmd_attach — HTTP upgrade to raw bidirectional stream
# TODO Phase 4: cmd_exec   — POST /containers/{id}/exec + attach stream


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

    # TODO Phase 4: attach ID|NAME
    # TODO Phase 4: exec ID|NAME [--] cmd [args...]

    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
