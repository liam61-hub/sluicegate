"""每连接内存归因工具。

按连接数多点采样服务端 RSS，用相邻档斜率（边际成本）判定每连接开销，
避免两点法把 allocator 水位、tokio 任务表扩容等非线性开销摊到每连接头上。

用法：
    python3 bench/connmem.py [--bin target/release/sluicegate]
                             [--points 250,500,1000,2000,4000,8000]
                             [--label 说明]

退出码：0 正常，1 失败。
"""
import argparse
import os
import resource
import socket
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def rss_kb(pid):
    try:
        with open(f"/proc/{pid}/status") as fh:
            for line in fh:
                if line.startswith("VmRSS"):
                    return int(line.split()[1])
    except OSError:
        return -1
    return -1


def wait_http(port, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), 0.3)
            s.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            ok = s.recv(64).startswith(b"HTTP/1.1 200")
            s.close()
            if ok:
                return True
        except OSError:
            pass
        time.sleep(0.05)
    return False


CONF = """
worker_threads: 2
worker_connections: 65535
http:
  keepalive_timeout: 600s
servers:
  - listen: ["127.0.0.1:{port}"]
    locations:
      - path: /health
        return: {{ status: 200, body: "ok" }}
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=os.path.join(ROOT, "target/release/sluicegate"))
    ap.add_argument("--points", default="250,500,1000,2000,4000,8000")
    ap.add_argument("--port", type=int, default=19500)
    ap.add_argument("--label", default="")
    ap.add_argument(
        "--warm",
        action="store_true",
        help="每条连接先发一个请求（再进入空闲态），测「服务过请求的 keep-alive 连接」",
    )
    args = ap.parse_args()

    if not os.access(args.bin, os.X_OK):
        print(f"!! 缺少可执行文件 {args.bin}（先 cargo build --release）")
        return 1

    points = [int(x) for x in args.points.split(",") if x.strip()]
    need = max(points) + 1024
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard < need:
        print(f"!! 客户端 fd 硬上限 {hard} < {need}，无法建立 {max(points)} 条连接")
        return 1
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(hard, need), hard))

    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as fh:
        fh.write(CONF.format(port=args.port))
        conf = fh.name

    proc = subprocess.Popen(
        [args.bin, "-c", conf],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        if not wait_http(args.port):
            print("!! 服务未能就绪")
            return 1
        time.sleep(0.5)
        base = rss_kb(proc.pid)
        if base < 0:
            print("!! 读不到 RSS")
            return 1
        print(f"# {args.label or 'connmem'}  bin={os.path.basename(args.bin)}")
        print(f"基线 RSS（0 连接，含 runtime 与线程栈）: {base / 1024:.1f} MB")
        print()
        print("| 连接数 | 新增连接 | RSS | 本档每连接 | 累计每连接 |")
        print("|---|---|---|---|---|")

        socks = []
        prev_n, prev_rss = 0, base
        rows = []
        for n in points:
            while len(socks) < n:
                try:
                    s = socket.create_connection(("127.0.0.1", args.port), 5)
                    s.settimeout(10)
                    if args.warm:
                        # 发一个请求并读完响应头，让连接进入「服务过请求」的空闲态。
                        s.sendall(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n")
                        buf = b""
                        while b"\r\n\r\n" not in buf:
                            chunk = s.recv(4096)
                            if not chunk:
                                break
                            buf += chunk
                    socks.append(s)
                except OSError as e:
                    # 本环境 somaxconn=128，密集建连时 accept 队列会短暂溢出，
                    # 新 SYN 被 RST（表现为 ECONNREFUSED）。退让重试即可，
                    # 不能当成「服务挂了」。
                    if len(socks) and "refused" in str(e).lower():
                        time.sleep(0.05)
                        continue
                    print(f"!! 第 {len(socks) + 1} 条连接失败: {e}")
                    break
            # 等服务端跑完 accept + spawn 的收尾（每连接一个任务 + 一块 future）。
            time.sleep(1.5)
            cur = rss_kb(proc.pid)
            d_n = len(socks) - prev_n
            step = (cur - prev_rss) * 1024 / d_n if d_n else 0
            cum = (cur - base) * 1024 / len(socks) if socks else 0
            rows.append((len(socks), cur))
            print(
                f"| {len(socks)} | {d_n} | {cur / 1024:.1f} MB | "
                f"{step:.0f} B | {cum:.0f} B |"
            )
            prev_n, prev_rss = len(socks), cur

        if len(rows) >= 2:
            # 最小二乘：RSS = a + b*N，b 即边际每连接成本。
            ns = [r[0] for r in rows]
            rs = [r[1] * 1024 for r in rows]
            mn, mr = statistics.fmean(ns), statistics.fmean(rs)
            num = sum((n - mn) * (r - mr) for n, r in zip(ns, rs))
            den = sum((n - mn) ** 2 for n in ns)
            print()
            print(f"最小二乘斜率（边际每连接）: {num / den if den else 0:.0f} B")

        for s in socks:
            s.close()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        os.unlink(conf)
    return 0


if __name__ == "__main__":
    sys.exit(main())
