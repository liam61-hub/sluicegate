#!/usr/bin/env python3
"""用 keep-alive 连接发 N 个请求，用于统计「每请求系统调用数」。

不做性能测量（那需要核隔离与多轮采样），只把请求数固定下来，让 strace 的
系统调用总数可以除以 N 得到「每请求 open/stat 次数」——这个量在这种噪声
环境下比 req/s 稳定得多。

用法：python3 bench/abclient.py <port> <n> [conns] [path]

配合 strace 的用法（数稳态下每请求的文件类系统调用）：
  strace -f -c -e trace=newfstatat,openat,statx,lstat -o /tmp/t.txt \
    ./target/release/sluicegate -c bench/static-tryfiles-spa.yaml &
  python3 bench/abclient.py 19086 100 10 /deep/route   # warmup：捂热缓存
  python3 bench/abclient.py 19086 400 10 /deep/route   # 采样：这一段才计入
  pkill -TERM -x sluicegate; cat /tmp/t.txt
"""
import http.client
import sys

port = int(sys.argv[1])
n = int(sys.argv[2])
conns = int(sys.argv[3]) if len(sys.argv) > 3 else 10
path = sys.argv[4] if len(sys.argv) > 4 else "/hello.txt"

per = n // conns
for _ in range(conns):
    c = http.client.HTTPConnection("127.0.0.1", port)
    for _ in range(per):
        c.request("GET", path)
        r = c.getresponse()
        r.read()
        assert r.status < 500, r.status
    c.close()
print(f"done {per * conns} requests over {conns} connections")
