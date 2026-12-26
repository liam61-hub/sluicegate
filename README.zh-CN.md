# sluicegate

[English](README.md) · 简体中文

用 Rust 实现的、对标 nginx 的高性能反向代理与静态文件服务器，作为 nginx 的轻量替代品。

- **配置现代**：YAML 配置替代 `nginx.conf`，启动期完整校验、错误信息友好
- **高性能**：tokio 异步 + 非阻塞 I/O 全程，静态文件走 `sendfile` 零拷贝
- **运维能力**：支持 SIGHUP 优雅重载、TLS/SNI、健康检查和限流

## 特性一览

| 能力 | 说明 |
|---|---|
| 静态文件服务 | GET/HEAD、sendfile 零拷贝、目录索引、Range 断点、ETag/Last-Modified、MIME 映射、`expires` 缓存头、`disable_symlinks` 链接逃逸防护 |
| 文件句柄缓存 | `open_file_cache`（对标 nginx 指令组）：`max` / `valid` / `inactive` / `min_uses` / `errors`，`valid` 窗口内命中不做任何系统调用；缓存句柄同时服务 HEAD / Range / 304 |
| 反向代理 | HTTP/1.1 反代、到 upstream 的 keep-alive 连接复用（含死连接探测）、`X-Forwarded-*` 头改写（含 `Proto` 跟随连接协议） |
| 上游 HTTP/2 | `proxy.http_version: 2`：明文 h2c（prior knowledge）或**经 `proxy.ssl` 走 TLS+ALPN h2**；单连接多路复用、流控分批写请求体、连接池复用；WebSocket 升级在 h2 上游下明确 502；`verify` 缺省关闭（同 nginx `proxy_ssl_verify off`），开启须给 `trusted_certificate` |
| 代理韧性 | connect / read / write 三段超时、失败重试（仅幂等方法）、大响应溢写磁盘、`max_response_size` 硬上限 |
| HTTP/2 | TLS ALPN 协商 `h2`、多路复用（每 stream 独立路径）、逐跳头过滤、ALPN 回退 HTTP/1.1（明文不提供 h2c）；握手开启 RFC 8441 扩展 CONNECT |
| 客户端防护 | `client_header_timeout` / `client_body_timeout` / `send_timeout` / `client_header_size`（对标 nginx 同名指令）、`client_max_body_size` 请求体上限 |
| 优雅退出 | SIGTERM / SIGINT：停止接收 → 断开空闲 keep-alive → 排空在途请求（`shutdown_timeout` 上限） |
| 内存效率 | 一次 10k 空闲连接测量中，每连接额外开销为 743 B，进程 RSS 为 21.7 MB。测量脚本见 [connmem.py](bench/connmem.py) |
| proxy_cache | 磁盘缓存 + 内存索引（对标 nginx proxy_cache_path）：GET/HEAD 命中直返、cache_valid 有效期、inactive / max_size LRU 淘汰；默认不缓存带凭证的请求与私有响应 |
| WebSocket 升级 | `Upgrade: websocket` 自动透传握手（101 原样透传）+ 双向字节隧道，零配置（对标 nginx 1.3.13+） |
| WebSocket over HTTP/2 | RFC 8441 扩展 CONNECT（`CONNECT` + `:protocol: websocket`）：自动还原为上游 HTTP/1.1 握手、补齐 `Sec-WebSocket-Key`，h2 流控窗口按窗分批搬运 |
| 负载均衡 | round_robin / weighted / least_conn / ip_hash 四种策略 |
| 动态 DNS | `resolve_interval` 周期重解析域名后端并原子热更新（对标 nginx resolver），多 IP 全部纳入负载均衡 |
| 健康检查 | 被动（max_fails / fail_timeout）+ 主动（周期 TCP/HTTP 探测） |
| TLS 终止 | rustls、SNI 多证书、证书热加载 |
| gzip 压缩 | 按 MIME 类型 + 最小长度阈值，级别可调；不二次压缩已编码响应 |
| 重写 | rewrite / return 基础重写能力 |
| try_files | 按序探测候选（相对 `static.root`，支持 `$uri` 与 `$uri/`），命中即内部跳转；末项为兜底 `/path`、`@name`（命名 location，常用来兜底到反代）或 `=CODE`；命名 location 不参与 URI 路由、引用不存在的目标会在启动期被拒绝；内部跳转成环超 10 次回 500；探测复用 `open_file_cache`，命中路径稳态零系统调用 |
| 限流 | limit_req（令牌桶）、limit_conn（并发连接数限制），**均按客户端 IP 分桶** |
| 访问控制 | `allow` / `deny` CIDR（含 `all`），**按配置顺序首条匹配优先**，全不命中放行；命中回 403（与 404 区分），支持 IPv6 与 IPv4-mapped 对端；CIDR 非法在启动期被拒 |
| 错误页 | `error_page`（对标 nginx）：支持 `/path` 与 `@name` 目标，**缺省保留原始错误码**、`=CODE` 强制状态码、单独 `=` 沿用兜底响应状态码；受内部跳转上限约束（成环回 500），101/Upgrade 不在此列；`@name` 不存在时启动期报错 |
| 指标 | stub_status（活跃连接 / **accepts·handled·requests 三列各自独立计数** / Reading·Writing·Waiting / 状态码分布）；同一 location 加 `?format=prometheus`（或 Accept 协商）输出 Prometheus 指标（运行态 + 各 location `open_file_cache` 命中率） |
| 热重载 | SIGHUP 优雅重载，旧连接排空、新配置增量生效；配置错误保持旧配置继续服务 |
| 日志 | access.log / error.log，格式可配；SIGUSR1 重开日志（logrotate 友好）；控制字符转义防伪造 |
| 请求追踪 | `X-Request-ID`（客户端合法值保留，否则生成）贯穿上游请求头、客户端响应头与 access 日志（`$request_id`），三方日志可串联 |

## 与 nginx 的差异

迁移前请先看这一节。下表列出主要迁移差异。请验证部署依赖的配置和行为。

| 差异 | nginx 行为 | sluicegate 行为 | 影响 |
|---|---|---|---|
| 配置格式 | `nginx.conf` 文本指令 + `include` | 单文件 YAML，启动期字段级校验 | 无法直接复用 `nginx.conf`，需转换 |
| `index` 缺省值 | 缺省 `index index.html` | 缺省**空列表** | 只配了 `root` 时，`GET /dir/`（目录内有 `index.html`）nginx 回 200、sluicegate 回 403。**请显式配置 `index`** |
| 目录无 index 且 `autoindex: false` | 403 | 403（已对齐） | 无 |
| `stub_status` 输出 | 4 行（Active / 表头 / 计数 / Reading·Writing·Waiting） | 追加第 5 行 `Status: 2xx=… 3xx=… 4xx=… 5xx=…` | 解析器忽略未知行即无影响；`nginx-prometheus-exporter` 可正常读取前三行 |
| 明文连接的 HTTP/2 | 可配置明文 HTTP/2（prior knowledge） | 明文不提供 h2，仅 TLS ALPN 协商 `h2` | 客户端通过 TLS 监听端口使用 HTTP/2 |
| 上游 HTTP/2 over TLS | `proxy_http_version 2` + `proxy_ssl_*` | 支持：`proxy.ssl` + `http_version: 2`（ALPN h2）；`ssl` 不能配在 `http_version: 1` 上（H1 over TLS 未实现，启动期拒绝而非静默走明文） | 到上游的 HTTP/1.1 over TLS 暂不可用 |
| 上游证书信任锚 | `proxy_ssl_trusted_certificate` 指定 PEM CA 文件 | **不内置系统根证书库**：`verify: true` 必须显式给 `trusted_certificate`（PEM），否则启动期报错 | 校验证书时必须自备 CA 文件 |
| `autoindex` HTML | 固定 nginx 风格页面 | 自研页面（文件名 HTML 转义 + href URL 编码） | 结构与配色不同，脚本抓页面正文时需注意 |
| `try_files` 变量 | 候选路径支持 nginx 变量 | **仅 `$uri`** | 其它变量的候选在启动期被拒（无取值来源，静默当字面量等于配了没配） |
| `try_files` 目录候选 | `open()` 命中目录也算成功（`$uri` 可命中目录） | 无尾斜杠的候选**只认普通文件**，目录须显式写 `$uri/` | 配置 `try_files $uri $uri/ ...` 即可对上；只写 `$uri` 时目录会走兜底 |
| `allow` / `deny` 写法 | 两条独立指令，书写顺序即优先级 | 同语义，但写成 YAML 序列：`access: ["allow 10.1.2.0/24", "deny 10.0.0.0/8"]`（顺序同样即优先级） | 需要把成套的 `allow`/`deny` 指令行改写成序列项，顺序不能打乱 |
| `allow` / `deny` 作用域 | 可配在 `http` / `server` / `location` 三级 | **仅 `location` 级** | server/http 级规则需落到各个 location 上 |
| `error_page` 状态码 | 支持 `=CODE` / `=` 指定兜底响应状态 | 在 `location` 级配置，适用原始状态码 300–599；`@name` 目标须在同一 server 内定义 | 用 `=200 /path` 强制兜底为 200 |
| 未实现的指令 | `auth_basic` / `ssi` / `sub_filter` 等 | 均不支持 | 依赖这些指令的配置需改造 |

## 快速开始

使用 Linux 或 WSL，准备 Rust 1.85 或更新版本、C 编译工具链和 `curl`。在仓库根目录运行：

```sh
cargo build --release --locked
mkdir -p www
printf 'Hello from sluicegate\n' > www/index.html
cat > sluicegate.local.yaml <<'YAML'
servers:
  - listen: ["127.0.0.1:8080"]
    server_name: localhost
    locations:
      - path: /
        static:
          root: ./www
          index: [index.html]
      - path: /health
        return:
          status: 200
          body: "ok"
YAML
./target/release/sluicegate -c sluicegate.local.yaml
```

另开一个终端验证两个路由：

```sh
curl -fsS http://127.0.0.1:8080/
curl -fsS http://127.0.0.1:8080/health
```

两个请求分别应返回 `Hello from sluicegate` 和 `ok`。在服务终端按 Ctrl+C 停止。

## 用法

### 命令行

```sh
sluicegate [-c <配置文件>] [-v|--version] [-h|--help]
```

| 参数 | 说明 |
|---|---|
| `-c, --config <文件>` | 指定配置文件，缺省为当前目录下的 `sluicegate.yaml` |
| `-v, --version` | 打印版本后退出 |
| `-h, --help` | 打印用法后退出 |

### 配置

配置为单文件 YAML，承载全局、servers 与 upstreams。完整示例见 [`conf/sluicegate.yaml`](conf/sluicegate.yaml)：

```yaml
worker_threads: 4
worker_connections: 10240

log:
  access: /var/log/sluicegate/access.log
  error: /var/log/sluicegate/error.log
  format: '$request_id $remote_addr $request $status $request_time'

http:
  # 客户端超时与请求头上限
  keepalive_timeout: 65s        # keep-alive 空闲等待首字节，缺省 75s
  client_header_timeout: 30s    # 整段请求头读完，超时 408，缺省 60s
  client_body_timeout: 30s      # 单次读 body 无进展，缺省 60s
  send_timeout: 60s             # 单次写响应无进展，缺省 60s
  client_header_size: 32k       # 请求头累计上限，超限 431，缺省 32k
  shutdown_timeout: 10s         # SIGTERM 后等待排空的上限
  client_max_body_size: 8m      # 请求体上限，缺省 1m；0 表示不限制
  gzip:
    enabled: true
    min_length: 1024
    types: [text/html, text/css, application/json]

servers:
  - listen: ["0.0.0.0:8080"]
    server_name: example.com
    locations:
      - path: /                 # 前缀匹配 → 静态文件
        static:
          root: /var/www/html
          index: [index.html, index.htm]
          autoindex: true
          expires: 1h           # 输出 Cache-Control: public, max-age=3600
      - path: /api/              # 前缀匹配 → 反向代理
        proxy:
          upstream: backend_api
          connect_timeout: 5s    # 建连（`timeout` 为等价历史别名）
          read_timeout: 30s      # 单次读上游无进展
          send_timeout: 30s      # 单次写上游无进展
          retries: 1             # 失败重试（仅幂等方法 / 池化死连接）
          max_buffer_size: 1m    # 超过则溢写临时文件，防大响应打爆内存
          # max_response_size: 100m   # 响应体硬上限，缺省 0 不限制
      - path: /health            # return 直接响应
        return:
          status: 200
          body: "ok"

  # HTTP/2：server 级开关，经 TLS ALPN 协商（须同时配 tls）
  # - listen: ["0.0.0.0:8443"]
  #   server_name: secure.example.com
  #   http2: true
  #   tls: { cert: /etc/sluicegate/certs/server.crt, key: /etc/sluicegate/certs/server.key }
  #   locations:
  #     - path: /
  #       static: { root: /var/www/html, index: [index.html] }

upstreams:
  backend_api:
    strategy: least_conn         # round_robin | weighted | least_conn | ip_hash
    servers:
      - addr: 127.0.0.1:9000
        weight: 3
        max_fails: 3
        fail_timeout: 10s
      - addr: 127.0.0.1:9001
        weight: 1
```

请先在 `127.0.0.1:9000` 和 `127.0.0.1:9001` 启动后端，再请求 `/api/`。使用仓库附带的配置处理代理流量前，请调整 `backend_api`。默认示例中有一个上游地址与监听端口同为 8080。

TLS / SNI 多证书、限流、rewrite、proxy_cache 等用法参见示例配置文件中的注释段落。

### 信号

| 信号 | 行为 |
|---|---|
| `SIGHUP` | 重载配置：校验通过则原子替换并增删监听；**校验失败保持旧配置继续服务** |
| `SIGTERM` / `SIGINT` | 优雅退出：停止 accept → 断开空闲 keep-alive → 排空在途请求（上限 `http.shutdown_timeout`） |
| `SIGUSR1` | 重开 access / error 日志文件（配合 logrotate，不丢日志、不截断） |

```sh
kill -HUP  <pid>   # 热重载
kill -USR1 <pid>   # 重开日志
kill -TERM <pid>   # 优雅退出
```

## 部署

### 容器

在仓库根目录构建 Linux 镜像。按快速开始创建 `www/index.html`，也可以使用自己的静态文件。

```sh
docker build -t sluicegate:local .
docker run --rm -p 127.0.0.1:8080:8080 \
  -v "$PWD/www:/var/www/html:ro" sluicegate:local
```

容器以 `sluicegate` 用户读取 `/etc/sluicegate/sluicegate.yaml`。自定义配置可将完整 YAML 文件挂载到该路径。请确保容器用户能读取挂载文件，并在对外提供服务前限制示例中 `/status` 的访问来源。

### systemd 与 logrotate

先创建 `sluicegate` 系统用户和同名组。创建 `/var/log/sluicegate`、`/var/cache/sluicegate` 和静态根 `/var/www/html`。服务账号需能写入日志及缓存目录，并读取配置、静态内容和使用到的 TLS 证书及私钥。

```sh
sudo install -m 0755 target/release/sluicegate /usr/local/bin/sluicegate
sudo install -d -m 0755 /etc/sluicegate
sudo install -m 0644 conf/sluicegate.yaml /etc/sluicegate/sluicegate.yaml
sudo install -m 0644 deploy/sluicegate.service /etc/systemd/system/sluicegate.service
sudo install -m 0644 deploy/sluicegate.logrotate /etc/logrotate.d/sluicegate
```

启动前检查 `/etc/sluicegate/sluicegate.yaml` 中的监听地址、上游和访问规则。

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now sluicegate
```

修改配置后，运行 `sudo systemctl reload sluicegate`。[服务单元](deploy/sluicegate.service)配置了 `LimitNOFILE`。[日志轮转示例](deploy/sluicegate.logrotate)会在轮转后发出 `SIGUSR1`。

启动时会把 `RLIMIT_NOFILE` 抬到硬上限并打日志——长连接网关必须确认
这一行不是 `1024`（systemd 侧由 `LimitNOFILE` 兜底）。

## 目录结构

```
src/
├── main.rs              # 入口：解析参数 → 加载配置 → 提升 fd 上限 → 启动事件循环
├── lib.rs               # 库入口（便于集成测试驱动）
├── core/                # 内核：config / event / http / log / metrics
├── modules/             # 业务模块：static_file / proxy / upstream / cache / tls / gzip / rewrite / rate_limit / access / try_files
└── platform/            # 平台抽象：sendfile 零拷贝
conf/                    # 示例配置
deploy/                  # systemd unit + logrotate 示例
tests/                   # 集成测试（真实 HTTP 客户端）
bench/                   # 压测与诊断脚本（Linux/WSL + wrk）
```

## 开发

在 Linux 或 WSL 上使用 Rust 1.85 或更新版本，运行与 CI 一致的检查。

```sh
cargo fmt --all -- --check
cargo build --locked --all-targets
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

## 压测

依赖、测试文件准备、重复测量和功能冒烟步骤见[压测指南](bench/README.md)。[历史基线](bench/RESULTS-2026-11-01.md)记录了当时环境下的数据。

## 参与贡献

- [贡献指南](CONTRIBUTING.md) —— 开发环境、提交前门禁、代码约定
- [安全策略](SECURITY.md) —— 漏洞请走私密披露渠道，不要开公开 issue
- [行为准则](CODE_OF_CONDUCT.md)
- [变更日志](CHANGELOG.md)

## 许可

MIT，见 [LICENSE](LICENSE)。
