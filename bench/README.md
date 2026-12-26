# Benchmarks and diagnostics / 压测与诊断

[中文指南](#中文指南) · [Project README](../README.md)

Run the benchmarks on Linux or WSL with Bash, Python 3, `curl`, `wrk`, and the Linux `taskset` and `prlimit` tools. Build with `cargo build --release --locked`. The scripts use `target/release/sluicegate` by default.

Use a dedicated test environment. The benchmark scripts can stop other `sluicegate` processes, and the examples write fixtures to shared temporary paths.

To measure the 1 KiB static-file scenario, prepare the file expected by `static-tmpfs.yaml` and run `case.sh` from the repository root.

```sh
mkdir -p /dev/shm/ngrs-bench
dd if=/dev/zero of=/dev/shm/ngrs-bench/hello.txt bs=1024 count=1
bash bench/case.sh bench/static-tmpfs.yaml http://127.0.0.1:19082/hello.txt static-1KiB 10 50
```

`bash bench/gate.sh all` creates fixtures and runs the static, in-memory, and proxy scenarios. Use separate CPU sets for the load generator and server, verify the file-descriptor limit, and compare medians from repeated runs. Use `ab-compare.sh` for interleaved A/B comparisons and `connmem.py` for the RSS slope per connection. Results from the [historical baseline](RESULTS-2026-11-01.md) describe that specific test environment.

For a functional smoke test on Linux, install `curl`, OpenSSL, Python 3, and its `h2` package (`h2>=3,<4`), then run `bash bench/ecs/run-smoke.sh`. Add `--conn 10000` to include the optional 10,000-connection check.

## 中文指南

> **前置**：使用 Linux 或 WSL，准备 Bash、Python 3、`curl`、`wrk`、`taskset` 和 `prlimit`。
> **先构建**：`cargo build --release --locked`（脚本默认用 `target/release/sluicegate`）。
> **运行环境**：使用独立测试环境。压测脚本可能结束机器上已有的 `sluicegate` 进程，示例会向固定临时路径写入测试文件。

## 一、目录

| 文件 | 用途 | 可信度 |
|---|---|---|
| `case.sh` | **单场景可信压测**：单进程 + 核隔离 + 预热 + 多轮采样取中位数，输出 markdown 表 | ✅ 推荐入口 |
| `gate.sh` | **门禁总跑**：静态 / 纯内存 / 反代 三类场景一次跑完（内部同样预热 + 取中位数） | ✅ |
| `stability.sh` | 同一进程下重复测量，观察抖动 | ✅ |
| `run.sh` | 早期版本，单次 5–6s 采样、无核隔离，**数字不可信** | ❌ 仅作历史参考 |
| `baseline.py` | 极简 socket 服务，测 loopback 环境上限（对照组） | ✅ |
| `probe.py` | 手写 keep-alive 客户端，逐请求核对响应（可指定连接数/请求数） | ✅ |
| `abclient.py` | 固定请求数的 keep-alive 客户端：让 `strace -c` 的计数能除以 N 得到「每请求系统调用数」 | ✅ |
| `ab-compare.sh` | **交错 A/B**：同一场景交替跑两个二进制，把时间漂移对两侧均摊后取中位数 | ✅ |
| `connmem.py` | **每连接内存归因**：按连接数多点采样 RSS，最小二乘斜率即每连接成本（`--warm` 测「服务过请求后」的空闲连接） | ✅ 必用 |
| `conc.py` | 并发 keep-alive 客户端，复现反代断连 | 诊断 |
| `diag.py` / `dumpresponse.py` / `rawdump.py` | 逐字节比对请求、dump 原始响应、dump wrk 实际发出的字节 | 诊断 |
| `eolcheck.py` | 检查工作区换行符分布（排查整文件 diff） | 诊断 |
| `ecs/` | **原生 Linux / 云主机功能冒烟**（只验功能、不产 QPS），见 §五 | ✅ |

一次性脚本（`_diag*.sh`、`_patch.py`、`patch_*.py`）已列入 `.gitignore`：它们或是已应用过的补丁，
或是临时探测，**不要重跑**。

## 二、配置

| 配置 | 监听 | 说明 |
|---|---|---|
| `noop.yaml` | `:19083` | `return` / `stub_status`，测框架上限（排除磁盘 IO） |
| `static.yaml` | `:19080` | 静态根 `/tmp/ngrs-bench`（wslfs） |
| `static-tmpfs.yaml` | `:19082` | 静态根 `/dev/shm/ngrs-bench`（tmpfs，排除磁盘抖动） |
| `static-ofc.yaml` | `:19084` | 同上 + `open_file_cache`（A/B 对照 N1） |
| `static-tryfiles.yaml` | `:19085` | 同上 + `try_files: ["$uri"]`（候选必命中，测探测的稳态开销） |
| `static-tryfiles-spa.yaml` | `:19086` | 同上 + `["$uri","$uri/","/index.html"]`，请求 `/deep/route`（两个候选必然落空，最坏情况） |
| `proxy.yaml` | `:19081` | 反代到 `:19080`（后端也是 sluicegate，避免后端成瓶颈） |
| `dbg-proxy.yaml` | `:19091` | 反代 + access/error log + `stub_status`，排查用 |

测试文件为 1 KiB。`gate.sh` 会自动生成文件，单跑 `case.sh` 时请先按示例准备。

## 三、用法

```sh
cargo build --release --locked

# 单场景（推荐）：并发 10 / 50 两档，每档预热 3s + 采 10s × 3 取中位数
mkdir -p /dev/shm/ngrs-bench
dd if=/dev/zero of=/dev/shm/ngrs-bench/hello.txt bs=1024 count=1
bash bench/case.sh bench/static-tmpfs.yaml http://127.0.0.1:19082/hello.txt 静态1KB 10 50

# 反代场景：先起后端，再测反代
mkdir -p /tmp/ngrs-bench
dd if=/dev/zero of=/tmp/ngrs-bench/hello.txt bs=1024 count=1
BACKEND=bench/static.yaml bash bench/case.sh bench/proxy.yaml http://127.0.0.1:19081/hello.txt 反代1KB 10 50

# 三类场景一次跑完
bash bench/gate.sh all
```

可调环境变量见 `case.sh` 头部（`REPEAT` / `DURATION` / `WARMUP` / `WRK_THREADS` / `SERVER_CPUS` / `WRK_CPUS`）。

## 四、测量纪律（务必遵守，否则数字不可用）

同一配置曾先后测得 3782 / 2308 / 1794 / 535 req/s，**抖 7 倍**。故：

1. 一次运行一个场景，确认该场景启动的进程已在结束后退出
2. 每档先 warmup 3s，再采 10s，重复 3 次取**中位数**
3. `taskset` 把 server 与 wrk 绑到**不相交**的核
4. 用 `prlimit --pid` / `/proc/<pid>/limits` 确认 `ulimit -n` 真的生效
5. 静态场景优先用 tmpfs（`/dev/shm`），否则磁盘与 Windows 侧 antivirus 会掺进来

> **2026-11-01 第十一次会话补充**：本机抖动的量级比上面记录的更严重——同一配置同一天
> 连测出 1,253 / 4,208 / 9,039 / 12,776 / 19,472 req/s（`c=10` 甚至掉到 1k）。
> 因此**判定性能改动请用 `ab-compare.sh` 交错采样**（每轮内随机先后，让漂移对两侧
> 均摊），并优先用确定性指标下结论：`strace -f -c` 数出的系统调用次数与负载无关，
> 比 req/s 可靠得多（用法见 `abclient.py` 头部注释）。

历史数据与结论见 [`RESULTS.md`](RESULTS.md)、
[`RESULTS-2026-11-01.md`](RESULTS-2026-11-01.md)（基线四场景与瓶颈定位）、
[`RESULTS-2026-11-01-try-files.md`](RESULTS-2026-11-01-try-files.md)（try_files 探测开销）。

## 五、原生 Linux / ECS 功能冒烟（`ecs/`）

性能脚本要求「server 与压测端绑到不相交的核」。**云主机的 vCPU 常常不是独立核**
（例如 2 vCPU 实为 1 物理核 × 2 超线程），这种机器上 `case.sh` 的数字不可判定。
`ecs/` 是另一套：**只验功能、不产 QPS**，用于在真机上一键回归。

| 文件 | 用途 |
|---|---|
| `ecs/run-smoke.sh` | **入口**：61 项功能冒烟（静态/条件请求/gzip/rewrite/指标/try_files/反代 H1+h2c/WS/cache/限流/413+431/h2 ALPN/SIGHUP+SIGUSR1+SIGTERM） |
| `ecs/smoke.yaml` | 冒烟配置，`__ROOT__` 占位由脚本替换（19100 主 server / 19101 TLS+h2 / 19102 SPA / 19103 后端） |
| `ecs/h2c_upstream.py` | 极简 h2c 上游，验证 `proxy.http_version: 2`（需 `pip3 install "h2>=3,<4"`） |
| `ecs/backends.py` | `ws` 模式 = WebSocket 隧道回显；`slow` 模式 = 慢后端，配合 `limit_conn` |
| `ecs/ws_client.py` | 101 握手 + 字节级隧道回显核对 |
| `ecs/conn10k.py` | N 条 keep-alive 连接建立 + 全部复用发请求，并测每连接内存（**两点法，只作冒烟用**；要归因请用 `connmem.py`） |

```sh
cargo build --release --locked
bash bench/ecs/run-smoke.sh                  # 基础 61 项
bash bench/ecs/run-smoke.sh --conn 10000     # 额外跑 10k 长连接
bash bench/ecs/run-smoke.sh --keep           # 保留 /tmp/ngrs-smoke 便于排查
```

退出码 0 = 全过。脚本内置端口预检（19100-19103 / 19200-19202），
残留进程会直接报错退出，不会静默「服务未能启动」。
