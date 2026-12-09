#!/usr/bin/env python3
"""诊断脚本二：把 wrk 实际发出的字节原样 dump 出来（排查请求格式差异）。"""
import socket
import sys

port = int(sys.argv[1]) if len(sys.argv) > 1 else 19090
outfile = sys.argv[2] if len(sys.argv) > 2 else "/tmp/rawdump.txt"

srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port))
srv.listen(8)
srv.settimeout(10)
print(f"listening on {port}", flush=True)

with open(outfile, "wb") as f:
    for i in range(3):
        try:
            c, _ = srv.accept()
        except socket.timeout:
            break
        c.settimeout(1.0)
        data = b""
        try:
            while len(data) < 4096:
                chunk = c.recv(4096)
                if not chunk:
                    break
                data += chunk
        except socket.timeout:
            pass
        f.write(f"--- conn {i} ({len(data)} bytes) ---\n".encode())
        f.write(repr(data).encode() + b"\n")
        f.flush()
        c.close()
print("done", flush=True)
