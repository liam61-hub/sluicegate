# 压测记录（2026-10-30，未完成）

> 状态：**测量方法尚未收敛，下面的数字不可作为门禁结论**。
> 目的：把已做过的测量与踩到的坑存档，明天重做。

## 环境

| 项 | 值 |
|---|---|
| 宿主 | Windows 10 + WSL2 (Ubuntu 22.04) |
| CPU | Intel i7-8550U，8 线程（WSL 可见 8 核） |
| 内存盘 | `/dev/shm` = tmpfs |
| 压测工具 | wrk debian/4.1.0-3build1 [epoll] |
| 被测 | `target/release/sluicegate`（`--release`，opt-level 默认） |

## 已测数据（全部为单次 5–6s 采样，噪声极大）

| 场景 | 并发 | Requests/sec | 备注 |
|---|---|---|---|
| Python 极简线程服务（对照组） | 10 | 17,513 | 说明机器本身能跑上万 QPS |
| Python 极简线程服务（对照组） | 50 | 14,983 | |
| sluicegate `return`（纯内存响应） | 50 | 22,190 ~ 25,722 | **框架本身没问题** |
| sluicegate `stub_status`（纯内存） | 50 | 25,722 | |
| sluicegate 静态 1KB（`/tmp`，wslfs） | 10 | 534 ~ 3,782 | 同一配置多次测量抖 7 倍 |
| sluicegate 静态 1KB（`/dev/shm`，tmpfs） | 10 | 5,650 ~ 5,676 | |
| sluicegate 静态 1KB（`/dev/shm`，tmpfs） | 50 | 1,757 ~ 6,284 | |
| sluicegate 静态 64KB（sendfile 路径） | 1 | 125 | |
| sluicegate 反向代理 1KB | 10 | **0 ~ 3**（大量 read/write error） | 反代在 wrk 下几乎不可用 |

## 关键发现

1. **框架核心没问题**：`return` / `stub_status` 能到 22k–25k req/s。
   瓶颈在**静态文件路径**（3k–6k）与**反向代理路径**（近乎不可用）。
2. **反代在 wrk 下大量报错**，但 `bench/probe.py`（手写 socket，逐请求收发）
   跑同一路径 3/3 全部 200。说明不是功能 bug，而是**并发 keep-alive 下的
   连接管理问题**（候选：到 upstream 的连接池 `Mutex` 争用、`reusable`
   判定错误导致连接被误复用/误关闭、或 pool 归还时机）。
3. **测量本身不可信**：同一配置 `c=10` 先后测得 3782 / 2308 / 1794 / 535。
   原因未查清（候选：多次启动的服务进程互相干扰、CPU 频率/热降频、
   `ulimit -n` 未生效、wrk 与 server 抢同一批核）。

## 已做的改动（未验证，需复核）

| 改动 | 位置 | 状态 |
|---|---|---|
| 补 `TCP_NODELAY` | `accept_loop` | **保留**。原先全项目没有 `set_nodelay`，响应头与 body 分两次写会被 Nagle 卡住，单请求延迟从 11ms 降到 0.55ms，明确正确 |
| 把 `metadata` + `read` 合并进一次 `spawn_blocking` | `static_file::load()` | **待复核**。理论上省一次 blocking-pool 往返，但改完测得反而更差（534 vs 3782），不确定是改动有害还是噪声 |
| 响应头 + 小 body 合并单次 `write` | `write_response` | **待复核**，同上 |
| `SO_REUSEADDR` | — | **经查非问题**：`TcpListener::bind` 在 Unix 上已由 std 设了 `SO_REUSEADDR`，不必自己加 |
| `ulimit -n` / `sysctl somaxconn` | 环境 | 已调，WSL 下 `/proc/sys/net/ipv4/*` 多数路径不存在，部分调不动 |

## 明天要做的事（按顺序）

1. **先修测量方法**，再谈优化：
   - 一次只跑一个 server 进程；跑完 `pkill -x sluicegate` 确认残留为 0
   - 每档并发先 warmup 3s 再采 10s，重复 3 次取**中位数**
   - `taskset` 把 server 与 wrk 绑到不相交的核上
   - 记录 `ulimit -n` 实际生效值（`prlimit --pid`）
2. **拿可信基线**：静态 1KB / 64KB，反代 1KB，计入改动前（`git stash`）与改动后对比。
3. **定位反代的并发错误**（最高优先级，属真 bug 而非性能问题）：
   - 先看 `bench/probe.py` 加并发后能否复现（当前是串行，未复现）
   - 若复现，打印 upstream 连接池的 `reusable` 与实际 socket 状态
4. 依据可信基线决定**保留还是回滚** `static_file::load()` 与 `write_response` 合并写。
5. 以上稳定后，再按 50k 静态 / 10k 反代的性能门禁目标评估差距。

## 现有脚本

| 文件 | 用途 |
|---|---|
| `bench/static.yaml` | 静态服务 :19080（`/tmp/ngrs-bench`） |
| `bench/static-tmpfs.yaml` | 静态服务 :19082（`/dev/shm`，排除磁盘抖动） |
| `bench/proxy.yaml` | 反代 :19081 → :19080 |
| `bench/noop.yaml` | `return` / `stub_status` :19083（测框架上限，排除 IO） |
| `bench/run.sh` | 一键跑静态+反代多并发档位 |
| `bench/stability.sh` | 同一进程重复测，观察抖动 |
| `bench/probe.py` | 手写 socket 逐请求收发（反代功能验证） |
| `bench/baseline.py` | Python 线程服务对照组（测环境上限） |
