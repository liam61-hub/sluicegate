"""长连接并发验证：建立 N 条 keep-alive 空闲连接 → 全部复用发一次请求。

对应 PRD 的「10k 并发连接不崩溃 + 每连接额外内存 < 1KB」两项验收（后者早期实测
为 22.6KB/连接，未达标；优化后见 `bench/connmem.py` 的斜率结果）。

用法：
    python3 conn10k.py <port> [N] [path] [--pid <server_pid>]

退出码：0 全部 200，否则 1。
"""
import resource
import socket
import sys
import threading
import time

port = int(sys.argv[1]) if len(sys.argv) > 1 else 19100
N = int(sys.argv[2]) if len(sys.argv) > 2 else 10000
path = sys.argv[3] if len(sys.argv) > 3 and not sys.argv[3].startswith("--") else "/hello.txt"
pid = None
if "--pid" in sys.argv:
    pid = int(sys.argv[sys.argv.index("--pid") + 1])

# 客户端也要能开 N 个 fd：默认 1024 会把「客户端不够」误判成服务端瓶颈。
soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, N + 1024), hard))


def rss_kb():
    if pid is None:
        return -1
    with open(f"/proc/{pid}/status") as fh:
        for line in fh:
            if line.startswith("VmRSS"):
                return int(line.split()[1])
    return -1


base = rss_kb()
if base > 0:
    print(f"基线 RSS: {base / 1024:.1f} MB")

# 阶段 1：建立 N 条空闲 keep-alive 连接
socks = []
t0 = time.time()
failed = 0
for _ in range(N):
    try:
        s = socket.create_connection(("127.0.0.1", port), 10)
        s.settimeout(30)
        socks.append(s)
    except Exception as e:  # noqa: BLE001
        failed += 1
        if failed <= 3:
            print("  connect fail:", type(e).__name__, e)
        if failed > 50:
            break
conn_secs = time.time() - t0
time.sleep(2)
idle = rss_kb()
print(f"建立连接 {len(socks)}/{N}（失败 {failed}），耗时 {conn_secs:.2f}s")
if base > 0 and socks:
    print(
        f"空闲 RSS: {idle / 1024:.1f} MB；每连接 "
        f"{(idle - base) * 1024 / len(socks):.0f} B"
    )

# 阶段 2：全部复用，每连接发一个请求
codes = {}
lock = threading.Lock()
req = f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode()


def worker(chunk):
    for s in chunk:
        code = "EXC"
        try:
            s.sendall(req)
            buf = b""
            while b"\r\n\r\n" not in buf:
                data = s.recv(8192)
                if not data:
                    break
                buf += data
            code = buf.split(b" ")[1].decode() if buf.startswith(b"HTTP/") else "NONE"
        except Exception as e:  # noqa: BLE001
            code = type(e).__name__
        finally:
            with lock:
                codes[code] = codes.get(code, 0) + 1


t1 = time.time()
threads = []
CHUNK = 100
for i in range(0, len(socks), CHUNK):
    t = threading.Thread(target=worker, args=(socks[i:i + CHUNK],))
    t.start()
    threads.append(t)
for t in threads:
    t.join()
elapsed = time.time() - t1

total = sum(codes.values())
print(f"复用请求 {total} 个，耗时 {elapsed:.2f}s => {total / elapsed:.0f} req/s")
print("状态码分布:", dict(sorted(codes.items())))
peak = rss_kb()
if peak > 0:
    print(f"峰值 RSS: {peak / 1024:.1f} MB")

for s in socks:
    try:
        s.close()
    except Exception:  # noqa: BLE001
        pass
time.sleep(3)
if pid:
    print(f"连接关闭后 RSS: {rss_kb() / 1024:.1f} MB（Rust 不主动归还，属预期）")

ok = codes.get("200", 0)
sys.exit(0 if ok == len(socks) and ok > 0 else 1)
