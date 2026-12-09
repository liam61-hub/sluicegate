#!/usr/bin/env python3
"""诊断脚本：按 wrk 的方式向目标发出 HTTP/1.1 keep-alive 请求，打印响应。

用法：python3 bench/probe.py [port] [path] [连接数] [每连接请求数]

例：python3 bench/probe.py 19081 /hello.txt 10 5
    10 条并发连接，各发 5 个 keep-alive 请求，最后汇总成功/失败与吞吐。

与 wrk 的区别：wrk 只看聚合结果，本脚本可逐请求核对状态行与 body 长度，
用于排查「wrk 报错但手写请求正常」这类问题。
"""
import socket
import sys
import time

host = "127.0.0.1"
port = int(sys.argv[1]) if len(sys.argv) > 1 else 19081
path = sys.argv[2] if len(sys.argv) > 2 else "/hello.txt"
n_conn = int(sys.argv[3]) if len(sys.argv) > 3 else 2
n_req = int(sys.argv[4]) if len(sys.argv) > 4 else 3

req = (
    f"GET {path} HTTP/1.1\r\n"
    f"Host: {host}:{port}\r\n"
    "\r\n"
).encode()

total_ok = 0
total_try = 0
total_fail = 0
started = time.time()

for i in range(n_conn):
    s = socket.create_connection((host, port), timeout=5)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    ok = 0
    for j in range(n_req):
        total_try += 1
        try:
            s.sendall(req)
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = s.recv(65536)
                if not chunk:
                    raise ConnectionError("对端关闭（未收到完整响应头）")
                buf += chunk
            head, _, rest = buf.partition(b"\r\n\r\n")
            line = head.split(b"\r\n")[0].decode(errors="replace")
            # 按 Content-Length 读完 body
            clen = 0
            n_cl = 0
            for h in head.split(b"\r\n")[1:]:
                if h.lower().startswith(b"content-length:"):
                    clen = int(h.split(b":")[1])
                    n_cl += 1
            while len(rest) < clen:
                chunk = s.recv(65536)
                if not chunk:
                    break
                rest += chunk
            note = "" if n_cl == 1 else f"  <-- Content-Length 出现 {n_cl} 次"
            print(f"  conn{i} req{j}: {line}  body={len(rest)}B{note}")
            if not line.endswith(" 200 OK"):
                total_fail += 1
            ok += 1
        except Exception as e:
            total_fail += 1
            print(f"  conn{i} req{j}: FAIL {type(e).__name__}: {e}")
            break
    total_ok += ok
    s.close()
    print(f"conn{i} 完成 {ok}/{n_req}")

elapsed = time.time() - started
print()
print(
    f"汇总: 成功 {total_ok}/{total_try}（非 200 {total_fail}），"
    f"用时 {elapsed:.2f}s ≈ {total_ok / elapsed:.0f} req/s（串行，仅供功能核对）"
)
sys.exit(0 if total_fail == 0 and total_ok == total_try else 1)
