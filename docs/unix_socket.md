# Unix Domain Sockets

A Unix domain socket is an IPC (inter-process communication) mechanism that
looks exactly like a TCP socket from the programmer's perspective — same
`socket()` / `bind()` / `connect()` / `send()` / `recv()` API — but the
"address" is a filesystem path rather than an IP:port pair, and data never
leaves the kernel.

`/tmp/orchestrator.sock` is the one address both sides agree on.

[shared.py:13](../shared.py#L13)

---

## Unix socket vs TCP socket

| Property | Unix socket | TCP socket |
|---|---|---|
| Address | filesystem path | IP + port |
| Transport | kernel memory copy | full TCP stack |
| Latency | ~2–5× lower | higher (TCP handshake, ACK, etc.) |
| Security | file permissions (owner, group, mode) | any process can connect |
| Scope | same host only | across networks |
| Discovery | `ls /tmp/*.sock` | port scanner |

For a local daemon, Unix sockets are the natural choice: faster, no port
conflict, and access can be controlled with `chmod`/`chown` without a
firewall.

---

## Wiring HTTP over a Unix socket

Python's `http.client.HTTPConnection` normally opens a TCP connection.
Overriding `connect()` to open an AF_UNIX socket instead lets all of the
HTTP machinery — request serialisation, header parsing, chunked transfer
decoding — work unchanged.

```python
class UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path):
        super().__init__("localhost")   # host goes into Host: header; ignored by daemon
        self._socket_path = socket_path

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(self._socket_path)
```

[orchestrate.py:31-51](../orchestrate.py#L31-L51)

On the server side, `socketserver.TCPServer` is subclassed the same way:
swapping `address_family` to `AF_UNIX` is the only change needed, because
the rest of `TCPServer` — `accept()` loop, `serve_forever()`, thread dispatch
— is socket-family agnostic.

```python
class UnixStreamServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    address_family = socket.AF_UNIX
```

[orchestratord.py:167-199](../orchestratord.py#L167-L199)

One Unix-specific detail: `bind()` fails with `EADDRINUSE` if the socket file
already exists (left over from a crash). `server_bind()` calls `os.unlink()`
first. This is safe because `AF_UNIX` sockets are not "in use" by address —
the file is just a name; the actual socket lives in the kernel.

---

## The request/response pattern

Every CLI command except `attach` and `exec` follows the same flow:

```
CLI                          daemon
 │                              │
 ├─ connect(/tmp/…sock) ───────►│
 ├─ HTTP request ──────────────►│
 │                              ├─ handler runs under server.lock
 │◄────────────── JSON response─┤
 └─ close                       │
```

The connection is closed after each response. The daemon is stateless per
connection — all state lives in `server.containers`, not in the handler.

---

## HTTP upgrade: bidirectional streaming

Plain request/response cannot model an interactive session. Docker solves
this with `HTTP/1.1 101 Switching Protocols`: after the 101, the socket
carries raw bytes in both directions and is no longer framed as HTTP.

**Server** (`_attach`, `_exec`):

```
client → daemon: HTTP request with "Upgrade: tcp"
daemon → client: HTTP/1.1 101 Switching Protocols\r\n\r\n
         [connection is now a raw bidirectional byte stream]
daemon: two goroutines — forward client→proc.stdin, proc.stdout→client
```

[orchestratord.py:551-612](../orchestratord.py#L551-L612) (attach)  
[orchestratord.py:629-706](../orchestratord.py#L629-L706) (exec)

**Client** (`_upgrade_and_stream`):

The key problem: `http.client` buffers the socket internally. If it reads
ahead past the 101 headers it silently discards the start of the raw stream.
The fix is to bypass `http.client` entirely for upgrade connections — build
the request as raw bytes, read exactly until `\r\n\r\n`, capture any leftover
bytes, then enter the I/O loop directly.

```python
# read headers only
buf = b""
while b"\r\n\r\n" not in buf:
    buf += sock.recv(4096)

leftover = buf[buf.index(b"\r\n\r\n") + 4:]  # stream bytes that arrived early
```

[orchestrate.py:317-344](../orchestrate.py#L317-L344)

After the upgrade, `select.select` multiplexes stdin and the socket without
threads:

```python
while True:
    readable, _, _ = select.select([sock, sys.stdin.buffer], [], [], 1.0)
    if sys.stdin.buffer in readable:
        data = sys.stdin.buffer.read1(4096)
        if not data:
            sock.shutdown(socket.SHUT_WR)   # signal EOF to daemon → proc.stdin closes
        else:
            sock.sendall(data)
    if sock in readable:
        data = sock.recv(4096)
        if not data: break                  # daemon closed → process exited
        sys.stdout.buffer.write(data)
```

[orchestrate.py:360-378](../orchestrate.py#L360-L378)

`sock.shutdown(SHUT_WR)` is the detail that makes piped input work. Without
it, setting `stdin_open = False` stops sending data but leaves the write-half
of the socket open. The daemon's `recv()` never returns empty bytes, so
`proc.stdin` never closes, and commands like `cat` wait forever for more input.

---

## Chunked transfer for log streaming

`logs -f` cannot use `Content-Length` because the total size is unknown.
HTTP chunked transfer encoding solves this: each chunk is prefixed with its
length in hex, and a zero-length chunk signals the end.

```
HTTP/1.1 200 OK
Transfer-Encoding: chunked

5\r\n
hello\r\n
3\r\n
bye\r\n
0\r\n
\r\n
```

The daemon writes raw chunked frames; `http.client.HTTPResponse` on the CLI
side decodes them transparently, so `resp.readline()` returns plain text lines
with no hex prefixes.

[orchestratord.py:484-528](../orchestratord.py#L484-L528) (server)  
[orchestrate.py:235-255](../orchestrate.py#L235-L255) (client)
