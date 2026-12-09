#!/usr/bin/env python3
"""诊断脚本三：dump 单次响应的原始字节（头 + 前若干字节 body）。"""
import socket
import sys

host = "127.0.0.1"
port = int(sys.argv[1]) if len(sys.argv) > 1 else 19091
path = sys.argv[2] if len(sys.argv) > 2 else "/hello.txt"

s = socket.create_connection((host, port), timeout=3)
s.sendall(f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n\r\n".encode())
data = b""
s.settimeout(1.0)
try:
    while True:
        chunk = s.recv(65536)
        if not chunk:
            print("[EOF]")
            break
        data += chunk
except socket.timeout:
    print("[timeout waiting more]")
s.close()

total = len(data)
head_end = data.find(b"\r\n\r\n")
print(f"total={total} header_len={head_end + 4}")
print("--- headers ---")
print(data[: head_end + 4].decode(errors="replace"))
print("--- body head (first 64) ---")
print(repr(data[head_end + 4 : head_end + 68]))
print(f"--- body_len={total - head_end - 4} ---")
