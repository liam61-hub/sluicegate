# Changelog / 变更日志

本文件记录对外可见的变更（新特性、行为变化、破坏性变更）。格式参考
[Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循语义化版本。

## [0.1.0] — Unreleased / 未发布

The initial version in the public source tree includes static file serving, HTTP/1.1 and HTTP/2 proxying, WebSocket forwarding, upstream load balancing and health checks, TLS termination, caching, access rules and rate limits, metrics, and graceful reload and shutdown. It also includes sample YAML, a Dockerfile, and systemd and logrotate examples.

See the [English README](README.md#differences-from-nginx) for migration limits, including upstream TLS support and differences in routing and access rules.

以下是首个公开源码版本的功能与限制。

### 新增

- **静态文件服务**：GET/HEAD、`sendfile` 零拷贝、目录索引、Range 断点、
  ETag/Last-Modified、MIME 映射、`expires`、`disable_symlinks`。
- **文件句柄缓存**：`open_file_cache`（`max` / `valid` / `inactive` / `min_uses` / `errors`），
  有效期窗口内命中不做系统调用。
- **反向代理**：HTTP/1.1 上游 keep-alive 复用（含死连接探测）、`X-Forwarded-*` 改写、
  三段超时、幂等失败重试、大响应溢写磁盘、`max_response_size` 硬上限。
- **上游 HTTP/2**：`proxy.http_version: 2`，明文 h2c 或经 `proxy.ssl` 走 TLS + ALPN h2；
  单连接多路复用、流控分批写请求体、连接池复用。
- **`proxy_cache`**：磁盘缓存 + 内存索引，`cache_valid` 有效期、`inactive` / `max_size` LRU 淘汰；
  缺省不缓存带凭证的请求。
- **HTTP/2（下行）**：TLS ALPN 协商 `h2`、多路复用、逐跳头过滤、ALPN 回退 HTTP/1.1。
- **WebSocket**：`Upgrade` 零配置透传（101 + 双向隧道），并支持 RFC 8441 的 h2 扩展 CONNECT。
- **负载均衡与健康检查**：`round_robin` / `weighted` / `least_conn` / `ip_hash`；
  被动（`max_fails` / `fail_timeout`）与主动（TCP / HTTP 探测）健康检查；域名后端周期重解析。
- **TLS 终止**：rustls、SNI 多证书、证书热加载。
- **gzip**：按 MIME 与最小长度压缩，不二次压缩已编码响应。
- **rewrite / return**，以及 `try_files`（含 `@name` 命名 location 兜底）。
- **错误页**：`error_page`（`/path` 与 `@name` 目标，`=CODE` / `=` 状态码口径）。
- **访问控制**：`allow` / `deny` CIDR，按书写顺序首条匹配优先。
- **限流**：`limit_req`（令牌桶）与 `limit_conn`，均按客户端 IP 分桶。
- **指标**：`stub_status` 文本（accepts / handled / requests 三列独立计数）
  与 Prometheus 格式（`?format=prometheus`）。
- **运维能力**：SIGHUP 热重载（旧连接排空）、SIGTERM 优雅退出、SIGUSR1 重开日志、
  `X-Request-ID` 贯穿上游/响应/访问日志。
- **示例与部署**：`conf/sluicegate.yaml` 全量注释示例、systemd unit、logrotate 配置、Dockerfile。

### 已知限制

- 每连接额外内存开销 743B（10k 空闲连接 RSS 21.7MB），尚未达到「每连接总计 < 1KB」的目标；
  剩余开销主要来自「每连接一个 tokio 任务」的运行时底线。
- 到上游的 **HTTP/1.1 over TLS** 未实现（仅 h2 over TLS）。
- `allow` / `deny` / `error_page` 只支持 **location 级**（nginx 支持 http/server 级）。
- 明文监听使用 HTTP/1.1，客户端通过 TLS ALPN 使用 HTTP/2。
- 未实现 `auth_basic`、`ssi`、`sub_filter`、`proxy_ssl_certificate`（mTLS）等指令。
