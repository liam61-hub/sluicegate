#!/usr/bin/env python3
"""诊断脚本一：并发 keep-alive 客户端，复现反代断连（可指定端口/线程/次数）。"""
import socket
import sys
import threading

host = "127.0.0.1"
port = int(sys.argv[1]) if len(sys.argv) > 1 else 19081
n_threads = int(sys.argv[2]) if len(sys.argv) > 2 else 8
n_req = int(sys.argv[3]) if len(sys.argv) > 3 else 50

stats = {"ok": 0, "err": 0, "first_err": None}
lock = threading.Lock()

req = b"GET /hello.txt HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n"


def read_one(s, want_keepalive):
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = s.recv(65536)
        if not chunk:
            raise ConnectionError("EOF before header")
        buf += chunk
    head, _, rest = buf.partition(b"\r\n\r\n")
    clen = 0
    for h in head.split(b"\r\n")[1:]:
        if h.lower().startswith(b"content-length:"):
            clen = int(h.split(b":")[1])
    while len(rest) < clen:
        chunk = s.recv(65536)
        if not chunk:
            raise ConnectionError("EOF in body")
        rest += chunk
    return head.split(b"\r\n")[0]


def worker():
    global stats
    s = None
    try:
        for _ in range(n_req):
            if s is None:
                s = socket.create_connection((host, port), timeout=5)
                s.settimeout(5)
            try:
                s.sendall(req)
                read_one(s, True)
                with lock:
                    stats["ok"] += 1
            except Exception as e:
                with lock:
                    stats["err"] += 1
                    if stats["first_err"] is None:
                        stats["first_err"] = f"{type(e).__name__}: {e}"
                try:
                    s.close()
                except Exception:
                    pass
                s = None
    finally:
        if s:
            s.close()


ts = [threading.Thread(target=worker) for _ in range(n_threads)]
for t in ts:
    t.start()
for t in ts:
    t.join()

print(f"port={port} threads={n_threads} req/thread={n_req} -> ok={stats['ok']} err={stats['err']}")
print(f"first_err: {stats['first_err']}")
