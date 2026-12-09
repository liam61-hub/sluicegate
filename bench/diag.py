#!/usr/bin/env python3
"""诊断脚本：逐字节比对不同请求头组合下的响应，定位反代被断连的原因。"""
import socket
import sys

host = "127.0.0.1"
port = int(sys.argv[1]) if len(sys.argv) > 1 else 19081

cases = {
    "minimal": b"GET /hello.txt HTTP/1.1\r\nHost: h\r\n\r\n",
    "with-ua": b"GET /hello.txt HTTP/1.1\r\nHost: h\r\nUser-Agent: wrk\r\n\r\n",
    "with-accept": b"GET /hello.txt HTTP/1.1\r\nHost: h\r\nAccept: */*\r\n\r\n",
    "keepalive": b"GET /hello.txt HTTP/1.1\r\nHost: h\r\nConnection: keep-alive\r\n\r\n",
    "two-req": (
        b"GET /hello.txt HTTP/1.1\r\nHost: h\r\n\r\n"
        b"GET /hello.txt HTTP/1.1\r\nHost: h\r\n\r\n"
    ),
    "split-send": None,
    "http10": b"GET /hello.txt HTTP/1.0\r\nHost: h\r\n\r\n",
}

for name, payload in cases.items():
    s = socket.create_connection((host, port), timeout=3)
    s.settimeout(3)
    if name == "split-send":
        # 模拟 wrk：请求行与头分两次写出（中间有微小时延）
        s.sendall(b"GET /hello.txt HTTP/1.1\r\n")
        s.sendall(b"Host: h\r\n\r\n")
    else:
        s.sendall(payload)
    data = b""
    try:
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            data += chunk
            if data.count(b"HTTP/1.1") > 1:
                break
    except socket.timeout:
        pass
    s.close()
    first = data.split(b"\r\n")[0] if data else b"<empty>"
    print(f"{name:12s} bytes={len(data):6d} first={first!r}")
