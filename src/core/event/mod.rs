//! 连接生命周期与监听循环。
//!
//! M3 阶段：按配置绑定监听地址，每个连接跑一个 keep-alive 读循环。
//! 处理管线：读请求 → return/rewrite 解析 → 路由 → 限流检查 → 服务
//! （静态 / 反代）→ gzip 后处理 → 写响应 → access 日志。

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use bytes::Bytes;
use h2::RecvStream;
use h2::server::SendResponse;
use regex::Regex;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tracing::{debug, error, info, warn};

use crate::core::config::{
    Config, ErrorPageStatus, ServerConfig, TlsConfig, parse_duration, parse_error_page_target,
};
use crate::core::http::{
    Body, BodyKind, Method, Request, Response, ServeOutcome, Upgrade, chunked, parser,
};
use crate::core::log::{AccessEntry, AccessLogger};
use crate::core::metrics::Metrics;
use crate::modules::access::AccessList;
use crate::modules::cache::CacheZone;
use crate::modules::gzip::Gzip;
use crate::modules::proxy::Proxy;
use crate::modules::rate_limit::{ConnLimiter, RateLimiter};
use crate::modules::rewrite::{RewriteRules, return_response};
use crate::modules::static_file::StaticFile;
use crate::modules::tls;
use crate::modules::try_files::{TryFiles, TryOutcome};
use crate::modules::upstream::Upstream;
use crate::platform;

/// 连接抽象：明文 TCP 或 TLS。
///
/// sendfile 零拷贝仅对明文连接可用（需要原始 socket fd）；TLS 连接在
/// 用户态加密，文件体改走 read+write 回退路径。
///
/// **TLS 分支为什么装箱**：`TlsStream<TcpStream>` 实测 1208 字节，不装箱时
/// `Conn` 就有 1216 字节。而 `Conn` 会内联在每条连接的 future 里——枚举按
/// 最大变体定尺寸，**空闲的明文连接也要为它付出这 1.2KB**。装箱后 `Conn`
/// 只剩一个指针大小，代价是 TLS 连接多一次间接寻址。
enum Conn {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Conn::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Conn::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_flush(cx),
            Conn::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Conn::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// 编译后的 server 运行时结构。
struct CompiledServer {
    locations: Vec<CompiledLocation>,
    gzip: Option<Gzip>,
    access_logger: Option<Arc<AccessLogger>>,
    /// keep-alive 空闲超时（新请求首字节前的等待上限），缺省 75s。
    keepalive_timeout: Duration,
    /// 请求头读取超时（首字节到达后整段头读完的上限），缺省 60s。
    header_timeout: Duration,
    /// 请求体单次读取超时，缺省 60s。
    body_timeout: Duration,
    /// 响应写出超时，缺省 60s。
    send_timeout: Duration,
    /// 请求头总大小上限（字节），缺省 32k。
    header_size: usize,
    /// 请求体上限（字节）；`None` 表示不限制。见 `http.client_max_body_size`。
    max_body: Option<usize>,
}

/// 单个监听地址与其所属编译后 server 的绑定。
#[derive(Clone)]
struct ListenerBinding {
    addr: String,
    server: Arc<CompiledServer>,
    /// TLS acceptor；`Some` 表示该监听走 HTTPS，`None` 走明文 HTTP。
    tls: Option<TlsAcceptor>,
    /// SNI 路由表：`server_name → 编译后 server`。
    ///
    /// 仅当多个 TLS server 共享同一 `listen` 地址（SNI 多证书）时非空；
    /// 命中 SNI 后据此选择连接实际使用的 server，未命中回退 [`Self::server`]。
    sni: Option<Arc<HashMap<String, Arc<CompiledServer>>>>,
}

/// 运行时共享状态：当前生效的全部绑定，可被 SIGHUP 原子替换。
///
/// 热重载语义：`ArcSwap` 保证「新连接读到新配置，旧连接继续持有旧 `Arc`
/// 自然排空」，全程无锁、0 丢连接。
///
struct SharedState {
    bindings: ArcSwap<Vec<ListenerBinding>>,
    /// 运行时指标（活跃连接计数与 stub_status 共用；`worker_connections` 限流
    /// 直接读该计数器，保证限流与展示是同一数据源）。
    metrics: Arc<Metrics>,
    /// 优雅退出信号，accept 循环与连接层共用。
    shutdown: Arc<Shutdown>,
    /// 最大并发连接数；0 表示不限制。
    worker_connections: AtomicUsize,
}

/// 优雅退出信号（SIGTERM / SIGINT）。
///
/// 置位后：accept 循环停止接收新连接；keep-alive 空闲连接立即断开；正在
/// 处理中的请求继续写完。上层按 `http.shutdown_timeout` 等待
/// `metrics.active()` 归零，到期强制退出。
struct Shutdown {
    flag: AtomicBool,
    notify: Notify,
}

impl Shutdown {
    fn new() -> Self {
        Self {
            flag: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }

    /// 请求退出：置位并唤醒全部等待者。
    fn request(&self) {
        self.flag.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn is_requested(&self) -> bool {
        self.flag.load(Ordering::SeqCst)
    }

    /// 等待退出请求；已置位则立即返回。
    async fn wait(&self) {
        loop {
            // 先登记等待再判定位，避免「置位恰好发生在判定与 await 之间」漏唤醒。
            let notified = self.notify.notified();
            if self.is_requested() {
                return;
            }
            notified.await;
        }
    }
}

/// 连接许可：持有时表示占用一个连接名额，`Drop` 时释放。
struct ConnectionPermit {
    metrics: std::sync::Weak<Metrics>,
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        if let Some(metrics) = self.metrics.upgrade() {
            metrics.release();
        }
    }
}

impl SharedState {
    /// 按监听地址查找当前生效的绑定。
    fn binding_for(&self, addr: &str) -> Option<ListenerBinding> {
        self.bindings
            .load()
            .iter()
            .find(|b| b.addr == addr)
            .cloned()
    }

    /// 尝试占用一个连接名额；超过 `worker_connections` 上限返回 `None`。
    fn acquire_connection(self: &Arc<Self>) -> Option<ConnectionPermit> {
        let limit = self.worker_connections.load(Ordering::Relaxed);
        if !self.metrics.try_acquire(limit) {
            return None;
        }
        Some(ConnectionPermit {
            metrics: Arc::downgrade(&self.metrics),
        })
    }
}

struct CompiledLocation {
    /// 匹配路径：前缀（或 `~ ` / `~* ` 正则）。
    path: String,
    /// 正则 location 的编译结果；`None` 表示前缀匹配。
    regex: Option<Regex>,
    handler: Option<LocationHandler>,
    rewrite: Option<RewriteRules>,
    rate_limiter: Option<Arc<RateLimiter>>,
    conn_limiter: Option<Arc<ConnLimiter>>,
    return_directive: Option<crate::core::config::ReturnConfig>,
    /// `stub_status`：命中时直接返回运行时指标文本，不走 handler。
    stub_status: bool,
    /// `try_files`：content 阶段前按序探测候选（未配置为 `None`）。
    try_files: Option<TryFiles>,
    /// `allow` / `deny`：content 阶段前求出 403（未配置为 `None`）。
    access: Option<Arc<AccessList>>,
    /// `error_page`：错误状态码 → 内部跳转目标（按状态码升序，未配置为空）。
    error_page: Vec<ErrorPageRule>,
}

/// 编译后的一条 `error_page` 规则。
struct ErrorPageRule {
    /// 触发的响应状态码。
    status: u16,
    /// 跳转后返回给客户端的状态码口径。
    status_mode: ErrorPageStatus,
    /// 跳转目标。
    jump: ErrorPageJump,
}

impl ErrorPageRule {
    /// 目标的可读形式（日志与跳转上限报错用）。
    fn target_label(&self) -> &str {
        match &self.jump {
            ErrorPageJump::Named(name) => name,
            ErrorPageJump::Uri(uri) => uri,
        }
    }
}

/// `error_page` 的跳转目标。
enum ErrorPageJump {
    /// `@name`：钉到命名 location（不参与 URI 路由）。
    Named(String),
    /// `/path`：改写 URI 后重新路由。
    Uri(String),
}

impl CompiledLocation {
    fn is_prefix(&self) -> bool {
        self.regex.is_none()
    }

    /// 命名 location（`@name`）：只能被内部跳转命中，不参与 URI 路由。
    fn is_named(&self) -> bool {
        self.path.starts_with('@')
    }

    fn matches(&self, uri: &str) -> bool {
        match &self.regex {
            Some(re) => re.is_match(uri),
            None => {
                // 前缀匹配须按路径段边界对齐，避免 `/app` 误配 `/apple`。
                uri.starts_with(&self.path)
                    && (self.path.ends_with('/')
                        || uri.len() == self.path.len()
                        || uri.as_bytes().get(self.path.len()) == Some(&b'/'))
            }
        }
    }
}

/// location 的具体处理器：静态文件或反向代理。
enum LocationHandler {
    Static(StaticFile),
    Proxy(Arc<Proxy>),
}

impl LocationHandler {
    async fn serve(&self, req: &Request, body: &[u8], peer: SocketAddr) -> ServeOutcome {
        match self {
            LocationHandler::Static(s) => ServeOutcome::Response(s.serve(req).await),
            LocationHandler::Proxy(p) => p.serve(req, body, peer.ip()).await,
        }
    }
}

/// 从 location 路径编译正则；`~ ` 前缀为大小写敏感，`~* ` 为不敏感。
fn compile_location_regex(path: &str) -> Option<Regex> {
    let (pattern, case_insensitive) = if let Some(p) = path.strip_prefix("~* ") {
        (p, true)
    } else {
        // 只认 `~* ` / `~ ` 两种前缀，其余一律按字面路径处理。
        (path.strip_prefix("~ ")?, false)
    };
    let builder = Regex::new(pattern).map_err(
        |e| warn!(pattern = %pattern, error = %e, "location 正则非法，按前缀字面匹配处理"),
    );
    builder.ok().map(|re| {
        if case_insensitive {
            // 大小写不敏感：用内联标志 `(?i)` 重建。
            Regex::new(&format!("(?i:{pattern})")).unwrap_or(re)
        } else {
            re
        }
    })
}

/// 将配置编译为 location 运行时结构。
fn compile_locations(
    server: &ServerConfig,
    upstreams: &HashMap<String, Arc<Upstream>>,
    cache_zones: &HashMap<String, Arc<CacheZone>>,
) -> Vec<CompiledLocation> {
    server
        .locations
        .iter()
        .map(|loc| {
            // 静态处理器与 try_files 共用同一个 `open_file_cache` 句柄池：
            // 探测命中的句柄会被紧随其后的 serve 直接复用，若各自建池，
            // 探测这一趟就等于白做（缓存省下的系统调用又还回去）。
            let mut static_cache = None;
            let handler = if let Some(sc) = &loc.static_config {
                // root 不存在时只是启动期告警（与 nginx 一致：不因静态根缺失
                // 而拒绝启动），但要在日志里明确指出来。
                if !Path::new(&sc.root).is_dir() {
                    warn!(root = %sc.root, "static.root 不存在或不是目录，该 location 将全部 404");
                }
                let static_file = StaticFile::from_config(sc);
                static_cache = static_file.open_cache_handle();
                Some(LocationHandler::Static(static_file))
            } else if let Some(pc) = &loc.proxy {
                let upstream = upstreams
                    .get(&pc.upstream)
                    .expect("validate 已保证 upstream 存在")
                    .clone();
                // proxy_cache：编译 cache_valid（状态码 → 时长秒）。
                let cache = pc.cache.as_ref().map(|name| {
                    cache_zones
                        .get(name)
                        .expect("validate 已保证 zone 存在")
                        .clone()
                });
                let cache_valid = pc
                    .cache_valid
                    .iter()
                    .flatten()
                    .filter_map(|(code, dur)| {
                        Some((
                            code.parse::<u16>().ok()?,
                            parse_duration(dur).unwrap_or(Duration::from_secs(0)),
                        ))
                    })
                    .collect();
                Some(LocationHandler::Proxy(Arc::new(Proxy::new(
                    upstream,
                    pc,
                    cache,
                    cache_valid,
                ))))
            } else {
                None
            };
            CompiledLocation {
                path: loc.path.clone(),
                regex: compile_location_regex(&loc.path),
                handler,
                rewrite: RewriteRules::from_config(&loc.rewrite),
                rate_limiter: loc
                    .limit_req
                    .as_ref()
                    .map(|c| Arc::new(RateLimiter::from_config(c))),
                conn_limiter: loc
                    .limit_conn
                    .as_ref()
                    .map(|c| Arc::new(ConnLimiter::new(*c))),
                return_directive: loc.return_directive.clone(),
                stub_status: loc.stub_status,
                // 路径候选要靠 `static.root` 拼路径；只有 `@name` / `=CODE`
                // 兜底的 location 可以没有 static，此时 root 传 `None`，
                // 路径候选一律判未命中（不会退化成拿默认根去 stat）。
                try_files: TryFiles::from_config(
                    &loc.try_files,
                    loc.static_config.as_ref().map(|sc| Path::new(&sc.root)),
                    static_cache,
                ),
                access: (!loc.access.is_empty())
                    .then(|| Arc::new(AccessList::from_config(&loc.access))),
                // BTreeMap 按状态码升序迭代，规则表天然有序。
                error_page: loc
                    .error_page
                    .iter()
                    .map(|(code, raw)| {
                        // 启动期已校验可解析、`@name` 存在，故这里 expect。
                        let parsed =
                            parse_error_page_target(raw).expect("validate 已保证 error_page 合法");
                        let jump = match parsed.target.strip_prefix('@') {
                            Some(name) => ErrorPageJump::Named(name.to_string()),
                            None => ErrorPageJump::Uri(parsed.target.clone()),
                        };
                        ErrorPageRule {
                            status: *code,
                            status_mode: parsed.status,
                            jump,
                        }
                    })
                    .collect(),
            }
        })
        .collect()
}

/// 依据 URI 匹配 location（nginx 语义：正则优先于最长前缀）。
///
/// 规则：先在所有前缀 location 中取最长匹配；再按配置顺序检查正则
/// location，命中第一个即胜出；正则全未命中才回退到最长前缀匹配。
/// 命名 location（`@name`）不参与匹配——只能由内部跳转命中。
fn route<'a>(server: &'a CompiledServer, uri: &str) -> Option<&'a CompiledLocation> {
    let path_only = uri.split('?').next().unwrap_or(uri);

    let mut best_prefix: Option<&CompiledLocation> = None;
    for loc in &server.locations {
        if !loc.is_prefix() || loc.is_named() {
            continue;
        }
        if loc.matches(path_only) {
            let is_longer = best_prefix
                .map(|b| loc.path.len() > b.path.len())
                .unwrap_or(true);
            if is_longer {
                best_prefix = Some(loc);
            }
        }
    }

    // 正则 location 按配置顺序优先。
    for loc in &server.locations {
        if loc.is_prefix() || loc.is_named() {
            continue;
        }
        if loc.matches(path_only) {
            return Some(loc);
        }
    }

    best_prefix
}

/// 按名字查找命名 location（`@name`，名字不含 `@`）。
///
/// 只在 `try_files` 兜底时走一次，location 数量是个位数，线性扫描足够；
/// 不为它额外维护索引（索引会多一份需与 `locations` 保持同步的状态）。
fn named_location<'a>(server: &'a CompiledServer, name: &str) -> Option<&'a CompiledLocation> {
    server
        .locations
        .iter()
        .find(|loc| loc.path.strip_prefix('@') == Some(name))
}

/// 解析 return / rewrite，返回 `(最终 URI, 可能的直接响应)`。
///
/// 阶段模型对齐 nginx：rewrite 阶段先于 access/content 阶段，故在此处
/// 独立处理 `return` 与 `rewrite`，内部重写最多 10 次防死循环。
fn resolve_rewrite(server: &CompiledServer, uri: &str) -> (String, Option<Response>) {
    let mut current = uri.to_string();
    let mut count = 0;
    while count <= 10 {
        let Some(loc) = route(server, &current) else {
            break;
        };
        if let Some(rc) = &loc.return_directive {
            return (current, Some(return_response(rc)));
        }
        if let Some(rules) = &loc.rewrite {
            if let Some((new_uri, redirect)) = rules.apply(&current) {
                if redirect {
                    return (
                        current,
                        Some(Response::new(302).header("Location", new_uri.as_str())),
                    );
                }
                current = new_uri;
                count += 1;
                continue;
            }
        }
        break;
    }
    (current, None)
}

/// 启动全部监听并运行事件循环（不启用 SIGHUP 热重载）。
///
/// 保留此入口以便集成测试直接驱动；生产入口见 [`run_with_reload`]。
pub async fn run(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    run_impl(config, None).await
}

/// 启动全部监听并启用 SIGHUP 热重载。
///
/// 收到 SIGHUP 后重新加载 `config_path`：配置校验通过则原子替换运行时
/// 状态并增删监听地址；校验失败则保持旧配置继续运行。
pub async fn run_with_reload(
    config: Config,
    config_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    run_impl(config, Some(config_path)).await
}

/// 事件循环主体：编译绑定 → 绑定监听 →（可选）SIGHUP 重载循环。
async fn run_impl(
    config: Config,
    config_path: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    let upstreams = compile_upstreams(&config);
    let cache_zones = compile_cache_zones(&config)?;
    let bindings = compile_bindings(&config, &upstreams, &cache_zones)?;
    let shared = Arc::new(SharedState {
        bindings: ArcSwap::from(Arc::new(bindings)),
        metrics: Arc::new(Metrics::default()),
        shutdown: Arc::new(Shutdown::new()),
        worker_connections: AtomicUsize::new(config.worker_connections.unwrap_or(0)),
    });
    let shutdown_timeout = config.shutdown_timeout();

    let mut listeners: HashMap<String, JoinHandle<()>> = HashMap::new();
    let initial_addrs: Vec<String> = shared
        .bindings
        .load()
        .iter()
        .map(|b| b.addr.clone())
        .collect();
    for addr in initial_addrs {
        bind_listener(&shared, &addr, &mut listeners).await?;
    }

    // 主动健康检查周期任务（与是否启用 SIGHUP 无关）。
    let mut health_tasks: HashMap<String, JoinHandle<()>> = HashMap::new();
    spawn_health_checks(&upstreams, &mut health_tasks);

    // 动态 DNS 刷新周期任务（配置了 `resolve_interval` 的 upstream）。
    let mut dns_tasks: HashMap<String, JoinHandle<()>> = HashMap::new();
    spawn_dns_refreshes(&upstreams, &mut dns_tasks);

    // 未提供配置路径则仅阻塞等待监听退出（保持原有行为）。
    let Some(path) = config_path else {
        for handle in listeners.into_values() {
            if let Err(e) = handle.await {
                error!(error = %e, "监听循环异常退出");
            }
        }
        return Ok(());
    };

    let mut sighup =
        signal(SignalKind::hangup()).map_err(|e| format!("注册 SIGHUP 处理器失败: {e}"))?;
    let mut sigterm =
        signal(SignalKind::terminate()).map_err(|e| format!("注册 SIGTERM 处理器失败: {e}"))?;
    let mut sigint =
        signal(SignalKind::interrupt()).map_err(|e| format!("注册 SIGINT 处理器失败: {e}"))?;
    // SIGUSR1：只重开日志文件（logrotate 依赖），不重载配置。
    let mut sigusr1 =
        signal(SignalKind::user_defined1()).map_err(|e| format!("注册 SIGUSR1 处理器失败: {e}"))?;

    loop {
        tokio::select! {
            biased;
            // SIGTERM / SIGINT：优雅退出（先停止接收，再排空在途连接）。
            _ = sigterm.recv() => {
                info!("收到 SIGTERM，开始优雅退出");
                break;
            }
            _ = sigint.recv() => {
                info!("收到 SIGINT，开始优雅退出");
                break;
            }
            _ = sigusr1.recv() => {
                reopen_logs(&shared);
            }
            _ = sighup.recv() => {
                match reload(
                    &shared,
                    &path,
                    &mut listeners,
                    &mut health_tasks,
                    &mut dns_tasks,
                )
                .await
                {
                    Ok(()) => info!("配置已热重载"),
                    Err(e) => error!(error = %e, "配置重载失败，保持旧配置运行"),
                }
            }
        }
    }

    graceful_shutdown(
        &shared,
        &mut listeners,
        &mut health_tasks,
        &mut dns_tasks,
        shutdown_timeout,
    )
    .await;
    Ok(())
}

/// 重开日志文件（`SIGUSR1`），配合 logrotate 轮转。
///
/// access 日志按 server 各自持有，按指针去重后只重开一次；error 日志是全局
/// tracing subscriber 的写入器，单独重开。
fn reopen_logs(shared: &Arc<SharedState>) {
    if let Some(result) = crate::core::log::reopen_error_log() {
        match result {
            Ok(()) => info!("error 日志已重新打开"),
            Err(e) => error!(error = %e, "重开 error 日志失败"),
        }
    }
    let mut seen: HashSet<*const AccessLogger> = HashSet::new();
    for binding in shared.bindings.load().iter() {
        if let Some(logger) = &binding.server.access_logger {
            if seen.insert(Arc::as_ptr(logger)) {
                match logger.reopen() {
                    Ok(()) => info!("access 日志已重新打开"),
                    Err(e) => error!(error = %e, "重开 access 日志失败"),
                }
            }
        }
    }
}

/// 优雅退出：停止接收新连接 → 断开空闲 keep-alive → 等待在途请求写完。
///
/// 等待上限由 `http.shutdown_timeout` 决定；到期仍有连接未结束则强制退出
/// （由 `main` 返回后进程退出，内核回收剩余连接）。
async fn graceful_shutdown(
    shared: &Arc<SharedState>,
    listeners: &mut HashMap<String, JoinHandle<()>>,
    health_tasks: &mut HashMap<String, JoinHandle<()>>,
    dns_tasks: &mut HashMap<String, JoinHandle<()>>,
    timeout: Duration,
) {
    // 1. 停止接收新连接（同时置位退出标志：连接层据此不再复用 keep-alive）。
    shared.shutdown.request();
    for (addr, handle) in listeners.drain() {
        handle.abort();
        info!(%addr, "已停止接受新连接");
    }

    // 2. 周期任务同步停止。
    for (_, handle) in health_tasks.drain() {
        handle.abort();
    }
    for (_, handle) in dns_tasks.drain() {
        handle.abort();
    }

    // 3. 等待在途连接排空，最长 `timeout`。
    let deadline = Instant::now() + timeout;
    let mut ticker = tokio::time::interval(Duration::from_millis(20));
    loop {
        let active = shared.metrics.active();
        if active == 0 {
            info!("在途连接已排空，退出完成");
            return;
        }
        if Instant::now() >= deadline {
            warn!(active, "优雅退出超时，强制退出");
            return;
        }
        ticker.tick().await;
    }
}

/// 由配置编译全部上游服务池（`Arc` 共享，供 proxy 与健康检查任务持有）。
fn compile_upstreams(config: &Config) -> HashMap<String, Arc<Upstream>> {
    config
        .upstreams
        .iter()
        .map(|(name, uc)| (name.clone(), Arc::new(Upstream::from_config(name, uc))))
        .collect()
}

/// 由配置编译全部 proxy_cache 缓存区（打开目录 + 重建内存索引）。
fn compile_cache_zones(config: &Config) -> Result<HashMap<String, Arc<CacheZone>>, String> {
    let zones = config
        .http
        .as_ref()
        .map(|h| h.proxy_cache.iter())
        .into_iter()
        .flatten();
    let mut out = HashMap::new();
    for zone_cfg in zones {
        let zone = CacheZone::open(zone_cfg).map_err(|e| {
            format!(
                "打开缓存区 `{}`（{}）失败: {e}",
                zone_cfg.name, zone_cfg.path
            )
        })?;
        info!(
            zone = %zone_cfg.name,
            path = %zone_cfg.path,
            "proxy_cache 缓存区已就绪（{} 条历史条目）",
            zone.entry_count()
        );
        out.insert(zone_cfg.name.clone(), zone);
    }
    Ok(out)
}

/// 由配置编译监听绑定时的上下文（upstream + 缓存区）。
fn compile_bindings(
    config: &Config,
    upstreams: &HashMap<String, Arc<Upstream>>,
    cache_zones: &HashMap<String, Arc<CacheZone>>,
) -> Result<Vec<ListenerBinding>, String> {
    // 全局 gzip 与 access 日志（跨 server 共享）。
    let gzip = config
        .http
        .as_ref()
        .and_then(|h| h.gzip.as_ref())
        .and_then(|c| Gzip::new(Some(c)));

    let access_logger = build_access_logger(config);

    // 请求体上限（对标 nginx client_max_body_size，缺省 1m，`0` 表示不限制）。
    let max_body = config.client_max_body_limit();

    // 客户端侧超时与请求头大小上限（对标 nginx client_header_timeout /
    // client_body_timeout / send_timeout / large_client_header_buffers）。
    let keepalive_timeout = config.keepalive_timeout();
    let header_timeout = config.client_header_timeout();
    let body_timeout = config.client_body_timeout();
    let send_timeout = config.send_timeout();
    let header_size = config.client_header_size();

    // 先逐 server 编译（共享多 listen 地址时避免重复编译）。
    let compiled: Vec<Arc<CompiledServer>> = config
        .servers
        .iter()
        .map(|server| {
            Arc::new(CompiledServer {
                locations: compile_locations(server, upstreams, cache_zones),
                gzip: gzip.clone(),
                access_logger: access_logger.clone(),
                keepalive_timeout,
                header_timeout,
                body_timeout,
                send_timeout,
                header_size,
                max_body,
            })
        })
        .collect();

    // 按 listen 地址分组 server 下标；单 server 内重复 listen 直接报错。
    let mut addr_to_servers: HashMap<&str, Vec<usize>> = HashMap::new();
    for (i, server) in config.servers.iter().enumerate() {
        let mut server_addrs: HashSet<&str> = HashSet::new();
        for addr in &server.listen {
            if !server_addrs.insert(addr.as_str()) {
                return Err(format!("servers[{i}] 重复声明 listen 地址 `{addr}`"));
            }
            addr_to_servers.entry(addr.as_str()).or_default().push(i);
        }
    }

    let mut bindings = Vec::new();
    for (addr, indices) in &addr_to_servers {
        bindings.push(compile_binding_for_addr(addr, indices, config, &compiled)?);
    }
    Ok(bindings)
}

/// 编译单个监听地址的绑定；多个 server 共享时走 SNI 多证书路径。
fn compile_binding_for_addr(
    addr: &str,
    indices: &[usize],
    config: &Config,
    compiled: &[Arc<CompiledServer>],
) -> Result<ListenerBinding, String> {
    // 单 server：沿用单证书 / 明文路径。
    if indices.len() == 1 {
        let i = indices[0];
        let server = &config.servers[i];
        let tls = match &server.tls {
            Some(tc) => Some(tls::build_acceptor(tc, server.http2)?),
            None => None,
        };
        return Ok(ListenerBinding {
            addr: addr.to_string(),
            server: Arc::clone(&compiled[i]),
            tls,
            sni: None,
        });
    }

    // 多 server 共享同一 listen 地址：SNI 多证书。
    // 第 0 个 server 作为默认（无 SNI / 未命中时回退）。
    let mut named: Vec<(String, TlsConfig)> = Vec::new();
    let mut default: Option<TlsConfig> = None;
    let mut sni_map: HashMap<String, Arc<CompiledServer>> = HashMap::new();
    let mut seen_names: HashSet<String> = HashSet::new();
    // ALPN 是监听级配置（与 SNI 无关），共享同一 listen 的 server 须一致。
    let mut http2: Option<bool> = None;

    for (pos, &i) in indices.iter().enumerate() {
        let server = &config.servers[i];
        let tls_cfg = server.tls.as_ref().ok_or_else(|| {
            format!(
                "listen 地址 `{addr}` 被多个 server 共享，但 servers[{i}] 未配置 `tls`（明文与 SNI 多证书不可混用）"
            )
        })?;
        let name = server
            .server_name
            .as_deref()
            .map(|n| n.trim())
            .filter(|n| !n.is_empty())
            .ok_or_else(|| {
                format!(
                    "listen 地址 `{addr}` 被多个 server 共享，但 servers[{i}] 缺少 `server_name`（SNI 选证书需按 server_name 区分）"
                )
            })?;
        if !seen_names.insert(name.to_string()) {
            return Err(format!("listen 地址 `{addr}` 下 server_name `{name}` 重复"));
        }
        // ALPN 是监听级配置，共享同一 listen 地址的 server 的 http2 开关须一致。
        match http2 {
            Some(prev) if prev != server.http2 => {
                return Err(format!(
                    "listen 地址 `{addr}` 被多个 server 共享，但它们的 `http2` 开关不一致（ALPN 为监听级配置）"
                ));
            }
            _ => http2 = Some(server.http2),
        }
        if pos == 0 {
            default = Some(tls_cfg.clone());
        } else {
            named.push((name.to_string(), tls_cfg.clone()));
        }
        sni_map.insert(name.to_string(), Arc::clone(&compiled[i]));
    }

    let default_cfg = default.expect("indices 非空，第 0 项必存在");
    let acceptor = tls::build_sni_acceptor(&default_cfg, &named, http2.unwrap_or(false))?;

    Ok(ListenerBinding {
        addr: addr.to_string(),
        server: Arc::clone(&compiled[indices[0]]),
        tls: Some(acceptor),
        sni: Some(Arc::new(sni_map)),
    })
}

/// 构建全局 access 日志写入器（打开失败仅告警，不阻断启动）。
fn build_access_logger(config: &Config) -> Option<Arc<AccessLogger>> {
    config
        .log
        .as_ref()
        .and_then(|l| l.access.as_deref())
        .and_then(|path| {
            let format = config
                .log
                .as_ref()
                .and_then(|l| l.format.as_deref())
                .unwrap_or("$remote_addr $request $status $request_time");
            match AccessLogger::new(path, format) {
                Ok(logger) => {
                    info!(%path, "access 日志已开启");
                    Some(Arc::new(logger))
                }
                Err(e) => {
                    error!(%path, error = %e, "打开 access 日志失败");
                    None
                }
            }
        })
}

/// 绑定单个监听地址并启动 accept 循环。
async fn bind_listener(
    shared: &Arc<SharedState>,
    addr: &str,
    listeners: &mut HashMap<String, JoinHandle<()>>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = bind_dual_stack(addr)
        .await
        .map_err(|e| format!("绑定监听地址 {addr} 失败: {e}"))?;
    info!(%addr, "监听已启动");
    let handle = tokio::spawn(accept_loop(listener, Arc::clone(shared), addr.to_string()));
    listeners.insert(addr.to_string(), handle);
    Ok(())
}

/// 绑定监听地址；IPv6 地址显式打开 `IPV6_V6ONLY`。
///
/// **为什么必须设置**：Linux 上 IPv6 socket 缺省 `V6ONLY=off`，`[::]:8080` 会在
/// 内核里同时占用 IPv4 的同端口。于是「`0.0.0.0:8080` + `[::]:8080`」这种最常见的
/// 双栈写法，第二次 bind 直接 `EADDRINUSE`——默认配置因此起不来（这条是 2026-12-09
/// 用 Docker 冒烟默认配置时抓到的）。nginx 在 Linux 上同样是缺省 `ipv6only=on`，
/// 这里对齐：要 IPv4 就显式写 `0.0.0.0`，两条 listen 各自独立。
async fn bind_dual_stack(addr: &str) -> std::io::Result<TcpListener> {
    let Ok(sa) = addr.parse::<std::net::SocketAddr>() else {
        // 解析不出来就交给 tokio 自己报错（可能是域名形式，由它给出更准确的错误）。
        return TcpListener::bind(addr).await;
    };
    if !sa.is_ipv6() {
        return TcpListener::bind(sa).await;
    }
    let socket = socket2::Socket::new(
        socket2::Domain::IPV6,
        socket2::Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    socket.set_only_v6(true)?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&sa.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
}

/// 处理一次 SIGHUP：加载新配置，原子替换运行时状态，增删监听地址与周期任务。
async fn reload(
    shared: &Arc<SharedState>,
    path: &Path,
    listeners: &mut HashMap<String, JoinHandle<()>>,
    health_tasks: &mut HashMap<String, JoinHandle<()>>,
    dns_tasks: &mut HashMap<String, JoinHandle<()>>,
) -> Result<(), String> {
    let new_config = Config::load(path).map_err(|e| e.to_string())?;
    let new_upstreams = compile_upstreams(&new_config);
    let new_cache_zones = compile_cache_zones(&new_config)?;
    let new_bindings = compile_bindings(&new_config, &new_upstreams, &new_cache_zones)?;
    let new_addrs: HashSet<String> = new_bindings.iter().map(|b| b.addr.clone()).collect();

    // 1. 先绑定新增地址；任一失败则整体放弃（旧配置与旧 listener 不变）。
    let mut to_spawn: Vec<(String, TcpListener)> = Vec::new();
    for addr in &new_addrs {
        if !listeners.contains_key(addr) {
            match bind_dual_stack(addr).await {
                Ok(l) => to_spawn.push((addr.clone(), l)),
                Err(e) => return Err(format!("绑定新增监听地址 {addr} 失败: {e}")),
            }
        }
    }

    // 2. 原子生效新配置：新连接走新 server，旧连接持有旧 Arc 自然排空。
    shared.bindings.store(Arc::new(new_bindings));

    // 3. 关闭被移除的监听地址。
    let old_addrs: Vec<String> = listeners.keys().cloned().collect();
    for addr in old_addrs {
        if !new_addrs.contains(&addr) {
            if let Some(handle) = listeners.remove(&addr) {
                handle.abort();
                info!(%addr, "监听地址已移除");
            }
        }
    }

    // 4. 启动新增监听地址。
    for (addr, listener) in to_spawn {
        info!(%addr, "监听已启动");
        let handle = tokio::spawn(accept_loop(listener, Arc::clone(shared), addr.clone()));
        listeners.insert(addr, handle);
    }

    // 5. 重建主动健康检查任务（配置可能增删 upstream 或调整探测参数）。
    reconcile_health_checks(&new_upstreams, health_tasks);

    // 6. 重建动态 DNS 刷新任务（`resolve_interval` 可能增删或调整）。
    reconcile_dns_refreshes(&new_upstreams, dns_tasks);

    Ok(())
}

/// 为配置中启用 `health_check` 的 upstream 启动周期探测任务。
fn spawn_health_checks(
    upstreams: &HashMap<String, Arc<Upstream>>,
    tasks: &mut HashMap<String, JoinHandle<()>>,
) {
    for (name, upstream) in upstreams {
        if upstream.health_check().is_some() {
            tasks.insert(name.clone(), spawn_health_check(Arc::clone(upstream)));
        }
    }
}

/// reload 后重建健康检查任务：中止全部旧任务，为新配置重新启动。
///
/// 探测是幂等的，全量重建（而非精细 diff）即可正确反映 upstream 的
/// 增删与探测参数调整，实现简单且无状态残留。
fn reconcile_health_checks(
    upstreams: &HashMap<String, Arc<Upstream>>,
    tasks: &mut HashMap<String, JoinHandle<()>>,
) {
    for (name, handle) in tasks.drain() {
        handle.abort();
        debug!(upstream = %name, "已中止旧的主动健康检查任务");
    }
    spawn_health_checks(upstreams, tasks);
}

/// 启动单个 upstream 的主动健康检查任务：按 `interval` 周期探测被摘除的后端。
fn spawn_health_check(upstream: Arc<Upstream>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let Some(hc) = upstream.health_check() else {
            return;
        };
        let Some(interval) = parse_duration(&hc.interval) else {
            warn!(
                upstream = %upstream.name(),
                interval = %hc.interval,
                "health_check.interval 非法，跳过主动健康检查"
            );
            return;
        };

        let mut ticker = tokio::time::interval(interval);
        // 跳过第一个立即触发的 tick，先等一个周期再探测。
        ticker.tick().await;
        loop {
            ticker.tick().await;
            upstream.probe_down_backends().await;
        }
    })
}

/// 为配置了 `resolve_interval` 的 upstream 启动动态 DNS 刷新任务。
fn spawn_dns_refreshes(
    upstreams: &HashMap<String, Arc<Upstream>>,
    tasks: &mut HashMap<String, JoinHandle<()>>,
) {
    for (name, upstream) in upstreams {
        if upstream.needs_dns_refresh() {
            tasks.insert(name.clone(), spawn_dns_refresh(Arc::clone(upstream)));
        }
    }
}

/// reload 后重建 DNS 刷新任务：中止全部旧任务，为新配置重新启动。
///
/// 刷新幂等（域名解析失败整体放弃、同地址后端保留状态），全量重建即可，
/// 与健康检查任务采用同一策略。
fn reconcile_dns_refreshes(
    upstreams: &HashMap<String, Arc<Upstream>>,
    tasks: &mut HashMap<String, JoinHandle<()>>,
) {
    for (name, handle) in tasks.drain() {
        handle.abort();
        debug!(upstream = %name, "已中止旧的动态 DNS 刷新任务");
    }
    spawn_dns_refreshes(upstreams, tasks);
}

/// 启动单个 upstream 的动态 DNS 刷新任务：按 `resolve_interval` 周期
/// 重新解析域名后端并原子替换运行时列表。
///
/// 首个 tick 立即触发：启动即把域名展开为具体 IP 列表（多 A 记录一并
/// 纳入负载均衡），之后按间隔周期刷新。
fn spawn_dns_refresh(upstream: Arc<Upstream>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let Some(interval) = upstream.resolve_interval() else {
            return;
        };
        let mut ticker = tokio::time::interval(interval);
        loop {
            // 首个 tick 立即完成：启动即刷新一次，此后按周期刷新。
            ticker.tick().await;
            upstream.refresh_dns().await;
        }
    })
}

/// 单监听地址的 accept 循环。
async fn accept_loop(listener: TcpListener, shared: Arc<SharedState>, addr: String) {
    loop {
        match listener.accept().await {
            Ok((mut stream, peer)) => {
                debug!(%peer, "新连接");
                // 关闭 Nagle：响应头与 body 分两次写出，开启 Nagle 会等首段的
                // ACK 才发第二段，叠加对端延迟确认后单请求可拖到毫秒级
                // （对标 nginx 缺省的 tcp_nodelay on）。
                let _ = stream.set_nodelay(true);
                shared.metrics.accept();
                // 优雅退出中：不再接收新连接（listen fd 可能尚未关闭）。
                if shared.shutdown.is_requested() {
                    let _ = stream.shutdown().await;
                    continue;
                }
                // worker_connections 并发上限：超限直接关闭连接，不进入处理。
                let Some(permit) = shared.acquire_connection() else {
                    warn!(%peer, "活跃连接数已达上限，拒绝新连接");
                    let _ = stream.shutdown().await;
                    continue;
                };
                // 拿到名额才算「已处理连接」（stub_status 第二列）。
                shared.metrics.handle_conn();
                let metrics = Arc::clone(&shared.metrics);
                let shutdown = Arc::clone(&shared.shutdown);
                match shared.binding_for(&addr) {
                    Some(binding) => {
                        let default_server = Arc::clone(&binding.server);
                        let acceptor = binding.tls.clone();
                        let sni = binding.sni.clone();
                        tokio::spawn(async move {
                            // 明文连接直接把 `stream` 交给 `handle_connection`；
                            // HTTPS 走单独的函数。
                            //
                            // 两条分支的 future 都 `Box::pin`：否则这个 spawn
                            // 的任务状态要按「最大分支」定尺寸——TLS 分支里持有
                            // 一个 1208 字节的 `TlsStream`，会让**每条明文连接**
                            // 的任务分配也多付 1.2KB。
                            if let Some(acceptor) = acceptor {
                                Box::pin(handle_tls_connection(
                                    acceptor,
                                    stream,
                                    peer,
                                    default_server,
                                    sni,
                                    permit,
                                    metrics,
                                    shutdown,
                                ))
                                .await;
                            } else {
                                Box::pin(handle_connection(
                                    Conn::Plain(stream),
                                    peer,
                                    default_server,
                                    permit,
                                    metrics,
                                    shutdown,
                                ))
                                .await;
                            }
                        });
                    }
                    None => {
                        warn!(%addr, "连接命中已移除的监听地址，直接关闭");
                        let _ = stream.shutdown().await;
                        // permit 随作用域结束释放连接名额。
                    }
                }
            }
            Err(e) => {
                error!(error = %e, "accept 失败");
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
    }
}

/// HTTPS 连接：TLS 握手 → SNI 选 server → 按 ALPN 分流到 h2 或 HTTP/1.1。
///
/// 单独成函数（并由调用处 `Box::pin`）的动机是内存：本函数的状态机里要放
/// 下 1208 字节的 `TlsStream` 和 rustls 握手状态，若内联在 accept 循环的
/// spawn 里，**每条明文连接**的任务分配也会按这个尺寸一起膨胀。
#[allow(clippy::too_many_arguments)]
async fn handle_tls_connection(
    acceptor: TlsAcceptor,
    stream: TcpStream,
    peer: SocketAddr,
    default_server: Arc<CompiledServer>,
    sni: Option<Arc<HashMap<String, Arc<CompiledServer>>>>,
    permit: ConnectionPermit,
    metrics: Arc<Metrics>,
    shutdown: Arc<Shutdown>,
) {
    let tls_stream = match acceptor.accept(stream).await {
        Ok(s) => s,
        Err(e) => {
            debug!(%peer, error = %e, "TLS 握手失败");
            // permit 随作用域结束释放连接名额。
            return;
        }
    };
    // SNI 命中则路由到对应 server，否则回退默认。
    let server = pick_server(&tls_stream, &default_server, &sni);
    // ALPN 协商为 h2：走 HTTP/2 多路复用管线。
    let is_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
    if is_h2 {
        handle_h2(tls_stream, peer, server, permit, metrics, shutdown).await;
        return;
    }
    handle_connection(
        Conn::Tls(Box::new(tls_stream)),
        peer,
        server,
        permit,
        metrics,
        shutdown,
    )
    .await;
}

/// 依据 TLS 握手协商出的 SNI 选择连接实际使用的 server。
///
/// `sni` 路由表为空（单证书 / 明文）时直接返回默认 server；命中失败
/// （无 SNI 或 server_name 未知）也回退默认 server。
fn pick_server(
    stream: &TlsStream<TcpStream>,
    default: &Arc<CompiledServer>,
    sni: &Option<Arc<HashMap<String, Arc<CompiledServer>>>>,
) -> Arc<CompiledServer> {
    match sni {
        Some(map) => stream
            .get_ref()
            .1
            .server_name()
            .and_then(|name| map.get(name))
            .cloned()
            .unwrap_or_else(|| Arc::clone(default)),
        None => Arc::clone(default),
    }
}

/// 请求处理管线结果：rewrite → 路由 → 限流 → 服务 → gzip 后处理的产物。
struct RequestOutcome {
    /// gzip 后处理后的普通响应；`None` 表示 WebSocket 升级。
    response: Option<Response>,
    /// WebSocket 升级通道；`Some` 表示连接层需进入双向隧道。
    upgrade: Option<Upgrade>,
    /// 响应状态码（metrics 与 access 日志共用）。
    status: u16,
}

/// 抓取端是否要求 Prometheus 格式（查询参数或 `Accept` 协商）。
fn wants_prometheus(req: &Request) -> bool {
    if req
        .uri
        .split_once('?')
        .map(|(_, q)| {
            q.split('&')
                .any(|kv| kv.eq_ignore_ascii_case("format=prometheus"))
        })
        .unwrap_or(false)
    {
        return true;
    }
    req.header("accept")
        .map(|a| {
            let a = a.to_ascii_lowercase();
            a.contains("openmetrics") || a.contains("version=0.0.4")
        })
        .unwrap_or(false)
}

/// 静态 location 的 `open_file_cache` 指标三元组：指标名 / HELP 文本 / 取值器。
type CacheMetricFamily = (
    &'static str,
    &'static str,
    fn(&crate::modules::static_file::StatsSnapshot) -> u64,
);

/// 渲染 Prometheus 指标：进程级 + 各静态 location 的 `open_file_cache` 命中率。
fn render_prometheus(server: &CompiledServer, metrics: &Metrics) -> String {
    let mut out = metrics.render_prometheus();
    let caches: Vec<(&str, crate::modules::static_file::StatsSnapshot)> = server
        .locations
        .iter()
        .filter_map(|loc| match &loc.handler {
            Some(LocationHandler::Static(s)) => {
                s.open_cache_stats().map(|stats| (loc.path.as_str(), stats))
            }
            _ => None,
        })
        .collect();
    if caches.is_empty() {
        return out;
    }

    // 按 location 打标签：同一条指标下多行 series。
    let families: [CacheMetricFamily; 5] = [
        (
            "sluicegate_open_file_cache_hits_total",
            "valid 窗口内直接命中（零系统调用）",
            |s| s.hits,
        ),
        (
            "sluicegate_open_file_cache_revalidated_total",
            "过期后 stat 校验通过并续期",
            |s| s.revalidated,
        ),
        (
            "sluicegate_open_file_cache_misses_total",
            "未命中（执行了 open）",
            |s| s.misses,
        ),
        (
            "sluicegate_open_file_cache_negative_hits_total",
            "负缓存命中（打开失败结果被复用）",
            |s| s.negative_hits,
        ),
        (
            "sluicegate_open_file_cache_evictions_total",
            "淘汰条目数",
            |s| s.evictions,
        ),
    ];
    for (name, help, get) in families {
        out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} counter\n"));
        for (path, stats) in &caches {
            out.push_str(&format!(
                "{name}{{location=\"{}\"}} {}\n",
                escape_label(path),
                get(stats)
            ));
        }
    }
    out
}

/// Prometheus 标签值转义（`\` / `"` / 换行）。
fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// 请求 ID 的进程内单调序号（时间戳在同一纳秒内也不重复）。
static REQUEST_ID_SEQ: AtomicU64 = AtomicU64::new(1);

/// 确保请求带 `X-Request-ID`：客户端提供的合法值原样保留，否则生成。
///
/// 合法值限定为 ASCII 字母数字与 `- _ .`（最长 128），避免日志伪造与
/// 头注入；生成值为「纳秒时间戳-序号」的十六进制串。
fn ensure_request_id(req: &mut Request) {
    if let Some(id) = req.header("x-request-id") {
        let id = id.trim().to_string();
        if !id.is_empty()
            && id.len() <= 128
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            req.set_header("x-request-id", &id);
            return;
        }
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = REQUEST_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    req.set_header("x-request-id", &format!("{nanos:x}-{seq:x}"));
}

/// 内部跳转（rewrite / try_files / error_page）的次数上限。
///
/// 与 nginx 同口径（`uri changes` 上限 10）：既防配置写出死循环，也不会
/// 误杀正常的多级跳转；超限回 500。
const MAX_INTERNAL_REDIRECTS: usize = 10;

/// 内部跳转次数超限时给出 500（`None` 表示未超限）。
///
/// 三种跳转（URI 跳转 / 命名 location / 命名 location 内 rewrite）共用同一
/// 计数器，故共用同一处判定，避免三条分支各自维护一份阈值逻辑。
fn redirect_limit_hit(count: usize, uri: &str, target: &str, what: &str) -> Option<Response> {
    if count <= MAX_INTERNAL_REDIRECTS {
        return None;
    }
    warn!(
        uri = %uri,
        target = %target,
        "{what} 内部跳转超过 {MAX_INTERNAL_REDIRECTS} 次，回 500（疑似配置成环）"
    );
    Some(Response::new(500).body("Internal Server Error\n"))
}

/// 执行请求处理管线：rewrite → 路由 → try_files → 限流 → 服务 → gzip 后处理。
///
/// 供 HTTP/1.1 与 HTTP/2 连接层共用；返回处理结果与需由调用方在响应
/// 写出后释放的 `limit_conn` 名额。
async fn process_request(
    server: &CompiledServer,
    request: &Request,
    body: &[u8],
    peer: SocketAddr,
    metrics: &Metrics,
) -> (RequestOutcome, Option<(Arc<ConnLimiter>, std::net::IpAddr)>) {
    let mut conn_limiter: Option<(Arc<ConnLimiter>, std::net::IpAddr)> = None;
    let mut served_request = request.clone();
    let client_ip = peer.ip();
    let mut internal_redirects = 0usize;
    // `try_files ... @name` 跳到命名 location 后，后续轮次不再走
    // rewrite / route：直接把该 location 钉住。命名 location 没有 URI 语义，
    // 若再按 URI 路由一次，等于把「@backend」当路径去匹配，跳转就丢了。
    let mut pinned: Option<&CompiledLocation> = None;
    // `error_page` 命中后要回给客户端的状态码（`None` 表示沿用兜底页自己的）。
    let mut error_page_status: Option<u16> = None;

    // 1..2. 「rewrite 阶段 → 路由 → try_files」可能产生内部跳转，跳转后
    //       从 rewrite 阶段重来（对齐 nginx 的阶段模型）；最后一轮才真正
    //       进入限流与服务。
    let outcome = loop {
        let loc = match pinned {
            // 已钉在命名 location 上：只应用**它自己**的 `return` / `rewrite`。
            // 命名 location 没有 URI 语义，再按 URI 路由一次等于把 `@name`
            // 当路径去匹配，跳转就丢了；但它自己的 `return 200` 这种写法
            // （`location @fallback { return 200; }`）必须生效。
            Some(loc) => {
                if let Some(rc) = &loc.return_directive {
                    break ServeOutcome::Response(return_response(rc));
                }
                match loc
                    .rewrite
                    .as_ref()
                    .and_then(|r| r.apply(&served_request.uri))
                {
                    Some((new_uri, redirect)) => {
                        internal_redirects += 1;
                        if let Some(resp) = redirect_limit_hit(
                            internal_redirects,
                            &served_request.uri,
                            &new_uri,
                            "命名 location 的 rewrite",
                        ) {
                            // 跳转成环：之前记下的 error_page 状态码口径作废，
                            // 直接回 500，不能再被 with_status 覆盖回原错误码。
                            error_page_status = None;
                            break ServeOutcome::Response(resp);
                        }
                        if redirect {
                            break ServeOutcome::Response(
                                Response::new(302).header("Location", new_uri.as_str()),
                            );
                        }
                        // 重写后 URI 变了，命名 location 的语义到此结束，回到
                        // 正常路由（对齐 nginx：rewrite 会重新走 find-config）。
                        debug!(from = %served_request.uri, to = %new_uri, "命名 location 内 rewrite");
                        served_request.uri = new_uri;
                        pinned = None;
                        continue;
                    }
                    None => loc,
                }
            }
            None => {
                // 1. return / rewrite 解析（rewrite 阶段）。
                let (final_uri, immediate) = resolve_rewrite(server, &served_request.uri);
                served_request.uri = final_uri;
                if let Some(resp) = immediate {
                    break ServeOutcome::Response(resp);
                }

                match route(server, &served_request.uri) {
                    Some(loc) => loc,
                    None => break ServeOutcome::Response(Response::new(404).body("Not Found\n")),
                }
            }
        };

        // 2. try_files（content 阶段前的候选探测）。
        if let Some(tf) = &loc.try_files {
            match tf.resolve(&served_request.uri).await {
                TryOutcome::Pass => {}
                TryOutcome::Status(code) => {
                    break ServeOutcome::Response(Response::new(code));
                }
                TryOutcome::Named(name) => {
                    internal_redirects += 1;
                    if let Some(resp) = redirect_limit_hit(
                        internal_redirects,
                        &served_request.uri,
                        &name,
                        "try_files",
                    ) {
                        error_page_status = None;
                        break ServeOutcome::Response(resp);
                    }
                    // 启动期校验保证目标存在。
                    let Some(target) = named_location(server, &name) else {
                        warn!(target = %name, "命名 location 未找到，回 500");
                        break ServeOutcome::Response(
                            Response::new(500).body("Internal Server Error\n"),
                        );
                    };
                    debug!(from = %served_request.uri, target = %name, "try_files 跳到命名 location");
                    pinned = Some(target);
                    continue;
                }
                TryOutcome::Redirect(target) => {
                    internal_redirects += 1;
                    if let Some(resp) = redirect_limit_hit(
                        internal_redirects,
                        &served_request.uri,
                        &target,
                        "try_files",
                    ) {
                        error_page_status = None;
                        break ServeOutcome::Response(resp);
                    }
                    debug!(from = %served_request.uri, to = %target, "try_files 内部跳转");
                    served_request.uri = target;
                    // 跳到新 URI 后要回到正常路由：若当前是命名 location 的
                    // 路径兜底，继续钉在原 location 上会忽略新 URI 的匹配。
                    pinned = None;
                    continue;
                }
            }
        }

        // 3. access 阶段：`allow` / `deny` 首条匹配优先，命中拒绝即 403。
        //    放在 stub_status / 限流之前——对齐 nginx 的 access 阶段顺序，
        //    也避免被拒的客户端还能消耗限流令牌或读到运行时指标。
        let denied = loc.access.as_ref().is_some_and(|a| !a.allows(client_ip));

        // 4. stub_status / 限流 / 服务（content 阶段）。
        let outcome = if denied {
            debug!(uri = %served_request.uri, ip = %client_ip, "access 规则拒绝，回 403");
            ServeOutcome::Response(Response::new(403).body("Forbidden\n"))
        } else if loc.stub_status {
            // stub_status：直接返回运行时指标，不走 handler。
            // 抓取端（Prometheus）可通过 `?format=prometheus` 或
            // `Accept: ...version=0.0.4` 拿到同名指标的结构化格式。
            if wants_prometheus(request) {
                ServeOutcome::Response(
                    Response::new(200)
                        .header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
                        .body(render_prometheus(server, metrics)),
                )
            } else {
                ServeOutcome::Response(Response::new(200).body(metrics.render()))
            }
        } else {
            // limit_conn：按客户端 IP 计数，超限直接 503
            // （对标 nginx limit_conn_zone $binary_remote_addr）。
            let allowed = match &loc.conn_limiter {
                Some(cl) => {
                    if cl.try_acquire(client_ip) {
                        conn_limiter = Some((cl.clone(), client_ip));
                        true
                    } else {
                        false
                    }
                }
                None => true,
            };
            if !allowed {
                ServeOutcome::Response(Response::new(503).body("Service Unavailable\n"))
            } else if let Some(rl) = &loc.rate_limiter {
                // limit_req：按客户端 IP 分桶，避免一人打满全站被封。
                if !rl.acquire(client_ip) {
                    ServeOutcome::Response(Response::new(503).body("Service Unavailable\n"))
                } else {
                    serve(loc, &served_request, body, peer).await
                }
            } else {
                serve(loc, &served_request, body, peer).await
            }
        };

        // 5. error_page：拿到错误响应后按本 location 的映射做一次内部跳转。
        //    101/Upgrade 不在映射之列——它是 `ServeOutcome::Upgrade` 而非响应，
        //    这里仍显式排除 101，防止将来有人把升级响应改走 Response 路径。
        if let ServeOutcome::Response(resp) = &outcome {
            let status = resp.status();
            if status != 101 {
                if let Some(rule) = loc.error_page.iter().find(|r| r.status == status) {
                    internal_redirects += 1;
                    if let Some(r) = redirect_limit_hit(
                        internal_redirects,
                        &served_request.uri,
                        rule.target_label(),
                        "error_page",
                    ) {
                        error_page_status = None;
                        break ServeOutcome::Response(r);
                    }
                    // 状态码口径：缺省保留原始错误码（nginx 行为），`=CODE`
                    // 强制指定，单独 `=` 沿用跳转后请求实际产出的状态码。
                    error_page_status = match rule.status_mode {
                        ErrorPageStatus::Keep => Some(status),
                        ErrorPageStatus::Force(code) => Some(code),
                        ErrorPageStatus::Follow => None,
                    };
                    match &rule.jump {
                        ErrorPageJump::Named(name) => {
                            // 启动期校验保证目标存在。
                            let Some(target) = named_location(server, name) else {
                                warn!(target = %name, "error_page 的命名 location 未找到，回 500");
                                error_page_status = None;
                                break ServeOutcome::Response(
                                    Response::new(500).body("Internal Server Error\n"),
                                );
                            };
                            debug!(
                                from = %served_request.uri,
                                target = %name,
                                status,
                                "error_page 跳到命名 location"
                            );
                            pinned = Some(target);
                        }
                        ErrorPageJump::Uri(uri) => {
                            debug!(
                                from = %served_request.uri,
                                to = %uri,
                                status,
                                "error_page 内部跳转"
                            );
                            served_request.uri = uri.clone();
                            pinned = None;
                        }
                    }
                    continue;
                }
            }
        }
        break outcome;
    };

    // error_page 的「保留原始状态码」口径在这里落地：兜底页内容已经拿到，
    // 只把状态码改回客户端应当看到的那一个（body / 头部保持兜底页的）。
    let outcome = match (error_page_status, outcome) {
        (Some(code), ServeOutcome::Response(resp)) => {
            ServeOutcome::Response(resp.with_status(code))
        }
        (_, other) => other,
    };

    // 3. 归一化结果并做 gzip 后处理。
    let result = match outcome {
        ServeOutcome::Response(response) => {
            let response = match &server.gzip {
                Some(gz) => gz.apply(&served_request, response),
                None => response,
            };
            // 回写请求 ID，便于客户端/上游日志与 access 日志三方对齐。
            let response = match served_request.header("x-request-id") {
                Some(id) if !id.is_empty() => response.header("X-Request-ID", id),
                _ => response,
            };
            let status = response.status();
            RequestOutcome {
                response: Some(response),
                upgrade: None,
                status,
            }
        }
        ServeOutcome::Upgrade(upgrade) => RequestOutcome {
            response: None,
            upgrade: Some(upgrade),
            status: 101,
        },
    };

    (result, conn_limiter)
}

/// 单连接处理：keep-alive 读循环 + 阶段管线。
///
/// `_permit` 持有到连接结束，`Drop` 时释放 `worker_connections` 名额。
///
/// **内存纪律**：连接在空闲 keep-alive 期间必须尽量小（PRD 要求每连接
/// 额外开销 < 1KB）。因此这里刻意不保留任何固定大小的读缓冲：
/// - 读操作直接从 `buf` 的空闲容量落数据（`read_buf`），不用栈上中转数组
///   —— 中转数组会常驻 future 状态机，空闲连接也照占不误（历史实现是 8KB）；
/// - `buf` 惰性分配，且每个请求处理完把容量收回到 [`IDLE_BUF_CAP`]，
///   避免一个大 body 请求把 8KB+ 的缓冲永久留在连接上。
async fn handle_connection(
    mut stream: Conn,
    peer: SocketAddr,
    server: Arc<CompiledServer>,
    _permit: ConnectionPermit,
    metrics: Arc<Metrics>,
    shutdown: Arc<Shutdown>,
) {
    // 惰性分配：首个请求读头时才扩容，空闲连接不预占。
    let mut buf: Vec<u8> = Vec::new();
    // 连接层是 TLS 还是明文，决定 `X-Forwarded-Proto`（请求模型里的 scheme）。
    let scheme = match &stream {
        Conn::Tls(_) => "https",
        Conn::Plain(_) => "http",
    };

    loop {
        // 1. 读入并解析一个完整请求（头）；空闲超过 keepalive_timeout 则断开，
        //    头读取超过 client_header_timeout 回 408，超过上限回 431。
        //
        // 同样 `Box::pin`：读头循环里内联了 `parser::parse` 的返回值和
        // `ReadHeader`（内含完整 `Request`），把它从连接状态机里挪出去，
        // 空闲连接的状态才只剩「等待可读」这一小块。
        let (mut request, header_end) = match Box::pin(read_request_header(
            &mut stream,
            &server,
            peer,
            &mut buf,
            &metrics,
            &shutdown,
        ))
        .await
        {
            ReadHeader::Complete(req, offset) => (req, offset),
            ReadHeader::Closed => return,
            // 读头失败：回对应状态码后关闭连接。
            //
            // 这里刻意 `Box::pin` 而不是把 `write_response` 内联——实测这三个
            // 分支内联会让连接状态机从 352B 涨到 936B（+584B），而这些分支
            // 在正常连接上**一次都不会走**，不该为它们付常驻内存。
            ReadHeader::Timeout => {
                // 请求头读到一半超时：明确回 408 再关闭（对齐 nginx）。
                let _ = Box::pin(write_response(
                    &mut stream,
                    &Response::new(408).body("Request Timeout\n"),
                    false,
                    false,
                ))
                .await;
                return;
            }
            ReadHeader::TooLarge => {
                let _ = Box::pin(write_response(
                    &mut stream,
                    &Response::new(431).body("Request Header Fields Too Large\n"),
                    false,
                    false,
                ))
                .await;
                return;
            }
            ReadHeader::BadRequest => {
                let _ = Box::pin(write_response(
                    &mut stream,
                    &Response::new(400).body("Bad Request\n"),
                    false,
                    false,
                ))
                .await;
                return;
            }
        };

        // 记录该请求到达时的协议（反代据此填 `X-Forwarded-Proto`）。
        request.set_scheme(scheme);

        // 2~9. 单个请求的完整处理（body → 管线 → 写响应 → 日志 → 清理）。
        //
        // **必须 Box::pin**：这段管线的状态机实测约 9KB（内联了 process_request
        // → proxy/static → write_response 的全部分支）。内联进本函数的话，
        // 每条 keep-alive 连接的任务分配都会吃掉这 9KB——**即使连接完全空闲**。
        // 装箱后该状态下只占一个指针，空闲连接的 future 缩到百字节级；
        // 真正处理请求时才有一次 9KB 的堆分配（且请求结束即释放）。
        match Box::pin(serve_request(
            &mut stream,
            &mut buf,
            request,
            header_end,
            &server,
            peer,
            &metrics,
            &shutdown,
        ))
        .await
        {
            ConnNext::Continue => {}
            ConnNext::Close => return,
        }
    }
}

/// 单个请求处理完之后，连接的去向。
enum ConnNext {
    /// 可以继续读下一个请求（keep-alive）。
    Continue,
    /// 关闭连接（对端关闭 / 出错 / 不再复用）。
    Close,
}

/// 一个请求的完整处理：读 body → 管线 → 写响应 → 记日志 → 清理连接级状态。
///
/// 单独成函数是为了用 `Box::pin` 把它从连接 future 里挪到堆上（见调用处注释）。
//
// 8 个入参分属「连接级可变状态」（stream / buf）与「单次请求」（request /
// header_end）以及连接级共享只读引用（server / peer / metrics / shutdown）。
// 聚合成结构体只是把字段换个地方放，而本函数在 N11 的内存热路径上——任何结构性
// 调整都要配 `bench/connmem.py` 复测每连接斜率（macOS 无 `/proc`，只能在 Linux 跑），
// 故不在 lint 清理里做。
#[allow(clippy::too_many_arguments)]
async fn serve_request(
    stream: &mut Conn,
    buf: &mut Vec<u8>,
    request: Request,
    header_end: usize,
    server: &CompiledServer,
    peer: SocketAddr,
    metrics: &Metrics,
    shutdown: &Shutdown,
) -> ConnNext {
    // 2. 读齐并解码 body（Content-Length / chunked），处理 100-continue。
    //    先按 `http.client_max_body_size` 预检：声明长度超限直接 413 并关连接
    //    （对齐 nginx——body 未读，连接不可复用）。
    if let BodyKind::Fixed(len) = request.body_kind() {
        if server.max_body.is_some_and(|max| len > max) {
            metrics.record_request();
            metrics.record_status(413);
            let _ = write_response(
                stream,
                &Response::new(413).body("Payload Too Large\n"),
                false,
                false,
            )
            .await;
            return ConnNext::Close;
        }
    }

    let body: std::borrow::Cow<'_, [u8]>;
    let consumed = match request.body_kind() {
        BodyKind::Fixed(len) => {
            // Expect: 100-continue：先发临时响应，客户端随后才会发送 body。
            if len > 0
                && request.expects_continue()
                && stream
                    .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                    .await
                    .is_err()
            {
                return ConnNext::Close;
            }
            let consumed = header_end + len;
            while buf.len() < consumed {
                // client_body_timeout：单次读无进展即断开（慢速 body 打不动）。
                if read_into_buf(stream, buf, server.body_timeout)
                    .await
                    .is_none()
                {
                    return ConnNext::Close;
                }
            }
            body = std::borrow::Cow::Borrowed(&buf[header_end..consumed]);
            consumed
        }
        BodyKind::Chunked => {
            if request.expects_continue()
                && stream
                    .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                    .await
                    .is_err()
            {
                return ConnNext::Close;
            }
            let (decoded, consumed) = loop {
                match chunked::decode_chunked(&buf[header_end..]) {
                    chunked::Decoded::Complete { consumed, body } => {
                        break (body, header_end + consumed);
                    }
                    chunked::Decoded::Partial => {
                        // 分块编码含块长行与 CRLF 框架开销（原始字节 ≥ 解码后长度），
                        // 故按上限 2 倍 + 8KB 松弛兜底，避免缓冲无界增长。
                        if let Some(max) = server.max_body {
                            let limit = max.saturating_mul(2).saturating_add(8192);
                            if buf.len() - header_end > limit {
                                metrics.record_request();
                                metrics.record_status(413);
                                let _ = write_response(
                                    stream,
                                    &Response::new(413).body("Payload Too Large\n"),
                                    false,
                                    false,
                                )
                                .await;
                                return ConnNext::Close;
                            }
                        }
                        if read_into_buf(stream, buf, server.body_timeout)
                            .await
                            .is_none()
                        {
                            return ConnNext::Close;
                        }
                    }
                    chunked::Decoded::Error(_) => {
                        let _ = write_response(
                            stream,
                            &Response::new(400).body("Bad Request\n"),
                            false,
                            false,
                        )
                        .await;
                        return ConnNext::Close;
                    }
                }
            };
            // 解码后按精确长度复查上限（chunked 无法提前从头部判断）。
            if let Some(max) = server.max_body {
                if decoded.len() > max {
                    metrics.record_request();
                    metrics.record_status(413);
                    let _ = write_response(
                        stream,
                        &Response::new(413).body("Payload Too Large\n"),
                        false,
                        false,
                    )
                    .await;
                    return ConnNext::Close;
                }
            }
            body = std::borrow::Cow::Owned(decoded);
            consumed
        }
    };

    let start = std::time::Instant::now();
    let keep_alive = request.keep_alive();

    // 3~4. 请求处理管线（rewrite → 路由 → 限流 → 服务 → gzip）。
    let (outcome, conn_limiter) =
        process_request(server, &request, body.as_ref(), peer, metrics).await;

    // 5. 写响应 / 建立升级隧道，并记录请求与状态码计数。
    let (status, maybe_tunnel): (u16, Option<Upgrade>) = if let Some(response) = outcome.response {
        metrics.begin_write();
        // send_timeout：客户端迟迟不读导致写阻塞时，超时即断开，
        // 避免一条慢连接长期占住 worker（对标 nginx send_timeout）。
        let write_result = match tokio::time::timeout(
            server.send_timeout,
            write_response(stream, &response, request.is_head(), keep_alive),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => {
                metrics.end_write();
                debug!(%peer, "写响应超时，关闭连接");
                return ConnNext::Close;
            }
        };
        metrics.end_write();
        metrics.record_request();
        metrics.record_status(outcome.status);
        if write_result.is_err() {
            return ConnNext::Close;
        }
        (outcome.status, None)
    } else if let Some(upgrade) = outcome.upgrade {
        // WebSocket 升级：透传上游 101 头（含预读的首帧候选）。
        metrics.begin_write();
        let write_ok = write_upgrade_head(stream, &upgrade).await;
        metrics.end_write();
        metrics.record_request();
        metrics.record_status(101);
        (101, write_ok.then_some(upgrade))
    } else {
        // process_request 必返回 response 或 upgrade 之一。
        unreachable!("process_request 结果缺少 response 与 upgrade");
    };

    // 6. 释放 limit_conn。
    if let Some((cl, ip)) = conn_limiter {
        cl.release(ip);
    }

    // 7. access 日志。
    if let Some(logger) = &server.access_logger {
        logger.log(&AccessEntry {
            remote_addr: peer.ip().to_string(),
            request: format!(
                "{} {} HTTP/1.{}",
                method_str(&request.method),
                request.uri,
                request.version_minor
            ),
            status: status.to_string(),
            request_time: format!("{:.3}", start.elapsed().as_secs_f64()),
            request_id: request
                .header("x-request-id")
                .unwrap_or_default()
                .to_string(),
        });
    }

    // 8. 升级：进入双向字节隧道；隧道结束连接即结束（不再 keep-alive）。
    if let Some(upgrade) = maybe_tunnel {
        let _ = tunnel_upgrade(stream, upgrade).await;
        return ConnNext::Close;
    }

    // 9. 消费已处理的请求字节，准备下一个请求。
    buf.drain(..consumed);
    // 请求间收缩：大 body 请求会把容量涨到 MB 级，不收回就会永久留在
    // 空闲 keep-alive 连接上（每连接开销失控的主因之一）。
    if buf.capacity() > IDLE_BUF_CAP {
        buf.shrink_to(IDLE_BUF_CAP);
    }

    // 10. 优雅退出中：本次请求已完整写完，不再复用连接（让排空尽快收敛）。
    if shutdown.is_requested() {
        let _ = stream.shutdown().await;
        return ConnNext::Close;
    }

    if !keep_alive {
        let _ = stream.shutdown().await;
        return ConnNext::Close;
    }

    ConnNext::Continue
}

/// HTTP/2 连接处理：TLS 握手中 ALPN 协商为 `h2` 时进入多路复用管线。
///
/// 每个 stream 独立 spawn 处理（与 HTTP/1.x 相同的 rewrite → 路由 → 限流 →
/// 服务 → gzip 管线）；连接级连接数指标由 `permit` 管理。
///
/// 握手时开启 RFC 8441 扩展 CONNECT（`SETTINGS_ENABLE_CONNECT_PROTOCOL`），
/// WebSocket 才能以 `CONNECT` + `:protocol: websocket` 的形式跑在 h2 上。
async fn handle_h2(
    stream: TlsStream<TcpStream>,
    peer: SocketAddr,
    server: Arc<CompiledServer>,
    _permit: ConnectionPermit,
    metrics: Arc<Metrics>,
    shutdown: Arc<Shutdown>,
) {
    let mut builder = h2::server::Builder::new();
    builder.enable_connect_protocol();
    let mut conn = match builder.handshake(stream).await {
        Ok(c) => c,
        Err(e) => {
            debug!(%peer, error = %e, "HTTP/2 握手失败");
            return;
        }
    };

    loop {
        let accepted = tokio::select! {
            biased;
            // 优雅退出：不再接收新 stream，已建立的 stream 自然写完。
            _ = shutdown.wait() => {
                conn.graceful_shutdown();
                debug!(%peer, "HTTP/2 连接进入优雅关闭");
                break;
            }
            accepted = conn.accept() => accepted,
        };
        match accepted {
            // h2 0.4 的 accept() 返回 `Option<Result<..>>`（外层 None = 对端关闭）。
            Some(Ok((request, respond))) => {
                let server = Arc::clone(&server);
                let metrics = Arc::clone(&metrics);
                tokio::spawn(async move {
                    handle_h2_stream(request, respond, server, peer, metrics).await;
                });
            }
            None => break, // 对端关闭。
            Some(Err(e)) => {
                debug!(%peer, error = %e, "HTTP/2 连接异常");
                break;
            }
        }
    }

    // 排空窗口：给已 spawn 的 stream 一点时间把响应写完（受上层 shutdown_timeout 约束）。
    if shutdown.is_requested() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// 单个 HTTP/2 stream 的完整处理（与 HTTP/1.x 连接管线语义一致）。
async fn handle_h2_stream(
    request: http::Request<RecvStream>,
    mut respond: SendResponse<Bytes>,
    server: Arc<CompiledServer>,
    peer: SocketAddr,
    metrics: Arc<Metrics>,
) {
    let start = std::time::Instant::now();

    let (parts, mut body) = request.into_parts();

    // 0. RFC 8441 扩展 CONNECT（`CONNECT` + `:protocol: websocket`）：
    //    stream 自身就是隧道，绝不能先把 body 读空再处理。
    if parts.method == http::Method::CONNECT {
        let protocol = parts
            .extensions
            .get::<h2::ext::Protocol>()
            .map(|p| p.as_str().to_string());
        match protocol.as_deref() {
            Some(p) if p.eq_ignore_ascii_case("websocket") => {
                handle_h2_ws_stream(parts, body, respond, server, peer, metrics, start).await;
            }
            other => {
                let msg = format!(
                    "Not Implemented: extended CONNECT protocol {}\n",
                    other.unwrap_or("(none)")
                );
                let _ = write_h2_response(&mut respond, &Response::new(501).body(msg), false).await;
                metrics.record_request();
                metrics.record_status(501);
            }
        }
        return;
    }

    // 1. 收集请求体（h2 为流式帧，整体读入内存以复用同步 handler 接口）；
    //    超过 `http.client_max_body_size` 回 413 并结束该 stream。
    let max_body = server.max_body;
    // 声明长度（content-length）已超限时无需读 body，快速失败。
    if let Some(max) = max_body {
        let declared = parts
            .headers
            .get(http::header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0);
        if declared > max {
            metrics.record_request();
            metrics.record_status(413);
            let _ = write_h2_response(
                &mut respond,
                &Response::new(413).body("Payload Too Large\n"),
                false,
            )
            .await;
            return;
        }
    }
    let mut body_bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = match chunk {
            Ok(c) => c,
            Err(_) => return, // 流中断：无响应可写，直接结束 stream。
        };
        if max_body.is_some_and(|max| body_bytes.len() + chunk.len() > max) {
            metrics.record_request();
            metrics.record_status(413);
            let _ = write_h2_response(
                &mut respond,
                &Response::new(413).body("Payload Too Large\n"),
                false,
            )
            .await;
            return;
        }
        body_bytes.extend_from_slice(&chunk);
        let _ = body.flow_control().release_capacity(chunk.len());
    }

    // 2. 伪头 → 内部 Request（`:method` / `:path` 取语义，其余头透传）。
    let method = match parts.method.as_str() {
        "GET" => Method::Get,
        "HEAD" => Method::Head,
        other => Method::Other(other.to_string()),
    };
    let uri = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());
    let mut headers = Vec::new();
    for (name, value) in parts.headers.iter() {
        // 伪头（`:` 前缀）不进内部模型；值非可见 ASCII 时置空。
        if name.as_str().starts_with(':') {
            continue;
        }
        headers.push((
            name.as_str().to_string(),
            value.to_str().unwrap_or("").to_string(),
        ));
    }
    let mut req = Request::new(method, uri, 1, headers);
    // HTTP/2 只在本实现里经 TLS ALPN 提供，故协议固定为 https。
    req.set_scheme("https");
    ensure_request_id(&mut req);

    // 3~4. 请求处理管线（rewrite → 路由 → 限流 → 服务 → gzip）：与 HTTP/1.x
    //      共用 `process_request`，两条连接层不再各自维护一份逻辑。
    let (outcome, conn_limiter) = process_request(&server, &req, &body_bytes, peer, &metrics).await;

    // 5. 写响应（h2 逐跳头过滤 + 文件体分段发送）。
    let status = match outcome.response {
        Some(response) => {
            let status = response.status();
            metrics.begin_write();
            let ok = write_h2_response(&mut respond, &response, req.is_head()).await;
            metrics.end_write();
            metrics.record_request();
            metrics.record_status(status);
            if !ok {
                return; // 写失败：stream 已复位。
            }
            status
        }
        // h2 下无 WebSocket 升级（RFC 8441 extended CONNECT 未实现）：回 501。
        None => {
            metrics.begin_write();
            let _ = write_h2_response(
                &mut respond,
                &Response::new(501).body("Not Implemented: HTTP/2 WebSocket\n"),
                false,
            )
            .await;
            metrics.end_write();
            metrics.record_request();
            metrics.record_status(501);
            501
        }
    };

    // 6. 释放 limit_conn。
    if let Some((cl, ip)) = conn_limiter {
        cl.release(ip);
    }

    // 7. access 日志。
    if let Some(logger) = &server.access_logger {
        logger.log(&AccessEntry {
            remote_addr: peer.ip().to_string(),
            request: format!("{} {} HTTP/2.0", method_str(&req.method), req.uri),
            status: status.to_string(),
            request_time: format!("{:.3}", start.elapsed().as_secs_f64()),
            request_id: req.header("x-request-id").unwrap_or_default().to_string(),
        });
    }
}

/// RFC 8441 扩展 CONNECT 的 WebSocket 隧道（h2 客户端 ↔ HTTP/1.1 上游）。
///
/// h2 侧没有 HTTP/1.1 握手的 `Sec-WebSocket-Key` 概念，而上游仍按 HTTP/1.1
/// 握手，故先把扩展 CONNECT 还原成一次标准升级请求（`GET` + `Upgrade:
/// websocket`），缺失的握手头在此补齐；上游回 `101` 后向客户端回 `200`
/// （RFC 8441 的成功语义），随后双向搬运字节。
async fn handle_h2_ws_stream(
    parts: http::request::Parts,
    body: RecvStream,
    mut respond: SendResponse<Bytes>,
    server: Arc<CompiledServer>,
    peer: SocketAddr,
    metrics: Arc<Metrics>,
    start: std::time::Instant,
) {
    // 1. 扩展 CONNECT → 等价的 HTTP/1.1 升级请求。
    let uri = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| "/".to_string());

    let mut headers: Vec<(String, String)> = Vec::new();
    let mut has_key = false;
    let mut has_version = false;
    for (name, value) in parts.headers.iter() {
        if name.as_str().starts_with(':') {
            continue;
        }
        let lower = name.as_str().to_ascii_lowercase();
        if lower == "sec-websocket-key" {
            has_key = true;
        } else if lower == "sec-websocket-version" {
            has_version = true;
        }
        headers.push((
            name.as_str().to_string(),
            value.to_str().unwrap_or("").to_string(),
        ));
    }
    // `Upgrade` / `Connection` 是 HTTP/1.1 升级的必要头，h2 的扩展 CONNECT
    // 用 `:protocol` 表达同一语义，这里补回给上游。
    headers.push(("upgrade".to_string(), "websocket".to_string()));
    headers.push(("connection".to_string(), "Upgrade".to_string()));
    if !has_version {
        headers.push(("sec-websocket-version".to_string(), "13".to_string()));
    }
    if !has_key {
        headers.push(("sec-websocket-key".to_string(), synthesize_ws_key()));
    }

    // 上游看到的是标准 WebSocket 握手，故用 GET。
    let mut req = Request::new(Method::Get, uri, 1, headers);
    // 扩展 CONNECT 走 h2，即经 TLS 到达本网关。
    req.set_scheme("https");
    ensure_request_id(&mut req);

    // 2. 走同一份请求管线（rewrite → 路由 → 限流 → 反代升级）。
    let (outcome, conn_limiter) = process_request(&server, &req, &[], peer, &metrics).await;

    // 3. 上游未同意升级：按普通响应回，天然降级（502 / 上游错误页）。
    let upgrade = match outcome.upgrade {
        Some(u) => u,
        None => {
            if let Some(response) = outcome.response {
                let status = response.status();
                metrics.begin_write();
                let _ = write_h2_response(&mut respond, &response, false).await;
                metrics.end_write();
                metrics.record_request();
                metrics.record_status(status);
                if let Some(logger) = &server.access_logger {
                    logger.log(&AccessEntry {
                        remote_addr: peer.ip().to_string(),
                        request: format!("{} {} HTTP/2.0", method_str(&req.method), req.uri),
                        status: status.to_string(),
                        request_time: format!("{:.3}", start.elapsed().as_secs_f64()),
                        request_id: req.header("x-request-id").unwrap_or_default().to_string(),
                    });
                }
            }
            if let Some((cl, ip)) = conn_limiter {
                cl.release(ip);
            }
            return;
        }
    };

    // 4. 回 200：扩展 CONNECT 成功即 200，且不带 body 定界头（隧道自行分帧）。
    let head = match http::Response::builder().status(200).body(()) {
        Ok(r) => r,
        Err(_) => {
            if let Some((cl, ip)) = conn_limiter {
                cl.release(ip);
            }
            return;
        }
    };
    let mut send = match respond.send_response(head, false) {
        Ok(s) => s,
        Err(_) => {
            if let Some((cl, ip)) = conn_limiter {
                cl.release(ip);
            }
            return;
        }
    };

    metrics.record_request();
    metrics.record_status(200);
    if let Some(logger) = &server.access_logger {
        logger.log(&AccessEntry {
            remote_addr: peer.ip().to_string(),
            request: format!("{} {} HTTP/2.0", method_str(&req.method), req.uri),
            status: "200".to_string(),
            request_time: format!("{:.3}", start.elapsed().as_secs_f64()),
            request_id: req.header("x-request-id").unwrap_or_default().to_string(),
        });
    }

    // 5. 双向隧道直到任一端关闭。
    tunnel_h2_upgrade(body, &mut send, upgrade).await;

    if let Some((cl, ip)) = conn_limiter {
        cl.release(ip);
    }
}

/// 生成 RFC 6455 握手用的 `Sec-WebSocket-Key`（16 字节随机数的 base64）。
///
/// RFC 8441 的扩展 CONNECT 不带该头，但还原成 HTTP/1.1 握手时必须提供
/// （上游据此计算 `Sec-WebSocket-Accept`）。此处用 xorshift 生成，仅作握手
/// 占位，不承载安全语义。
fn synthesize_ws_key() -> String {
    use base64::Engine as _;

    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut seed = nanos
        ^ ((std::process::id() as u64) << 32)
        ^ SEQ.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);

    let mut bytes = [0u8; 16];
    for chunk in bytes.chunks_mut(8) {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let raw = seed.to_le_bytes();
        chunk.copy_from_slice(&raw[..chunk.len()]);
    }
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// h2 扩展 CONNECT ↔ 上游 TCP 的双向字节搬运。
///
/// 任一方向结束（对端关闭 / 出错）即终止隧道，与 HTTP/1.x 的
/// `copy_bidirectional` 语义一致（WebSocket 不做半关闭）。
async fn tunnel_h2_upgrade(body: RecvStream, send: &mut h2::SendStream<Bytes>, upgrade: Upgrade) {
    let (mut up_read, mut up_write) = upgrade.upstream.into_split();

    // 上游读完 101 头后已预读的字节（可能是首个帧）：先补发给客户端。
    if !upgrade.buffered.is_empty()
        && h2_send_bytes(send, Bytes::from(upgrade.buffered))
            .await
            .is_err()
    {
        return;
    }

    let mut body = body;
    let client_to_upstream = async {
        while let Some(item) = body.data().await {
            match item {
                Ok(chunk) => {
                    let _ = body.flow_control().release_capacity(chunk.len());
                    if up_write.write_all(&chunk).await.is_err() {
                        return;
                    }
                }
                Err(_) => return,
            }
        }
        // 客户端结束发送：半关上游写端，等上游自然收尾。
        let _ = up_write.shutdown().await;
    };

    let upstream_to_client = async {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            match up_read.read(&mut buf).await {
                Ok(0) | Err(_) => {
                    let _ = send.send_data(Bytes::new(), true);
                    return;
                }
                Ok(n) => {
                    if h2_send_bytes(send, Bytes::copy_from_slice(&buf[..n]))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        }
    };

    tokio::select! {
        _ = client_to_upstream => {}
        _ = upstream_to_client => {}
    }
}

/// 按可用流控窗口把一段字节写入 h2 stream。
///
/// `send_data` 在没有窗口时会无界缓冲，长连接隧道必须显式
/// `reserve_capacity` + `poll_capacity`，按实际窗口分批发送。
async fn h2_send_bytes(send: &mut h2::SendStream<Bytes>, mut data: Bytes) -> Result<(), h2::Error> {
    while !data.is_empty() {
        send.reserve_capacity(data.len());
        let available = match std::future::poll_fn(|cx| send.poll_capacity(cx)).await {
            Some(Ok(n)) => n,
            Some(Err(e)) => return Err(e),
            None => return Ok(()), // 对端已关闭 stream
        };
        let n = available.min(data.len());
        if n == 0 {
            continue;
        }
        send.send_data(data.split_to(n), false)?;
    }
    Ok(())
}

/// 写出 HTTP/2 响应：过滤逐跳头（h2 协议禁止携带）后经 `send_response` /
/// 写出 HTTP/2 响应：过滤逐跳头（h2 协议禁止携带）后经 `send_response` /
/// `send_data` 发送；`Body::File` 流式读取分块发送（h2 无 sendfile 零拷贝，
/// 与 TLS 连接同走用户态路径）。返回是否成功。
async fn write_h2_response(
    respond: &mut SendResponse<Bytes>,
    response: &Response,
    head_only: bool,
) -> bool {
    let mut builder = http::Response::builder().status(response.status());
    for (name, value) in response.headers() {
        if is_h2_hop_by_hop(name) {
            continue;
        }
        builder = builder.header(name, value);
    }

    let body = response.body_ref();
    // 补齐 Content-Length：HTTP/1.x 的 head_bytes() 序列化时自动输出，
    // h2 路径需手动对齐（HEAD 也带，语义与 GET 一致）。
    if !response
        .headers()
        .iter()
        .any(|(n, _)| n.eq_ignore_ascii_case("content-length"))
    {
        builder = builder.header("content-length", response.declared_length().to_string());
    }

    let end_stream = head_only || body.is_empty();
    let Ok(http_response) = builder.body(()) else {
        return false;
    };
    let Ok(mut send) = respond.send_response(http_response, end_stream) else {
        return false;
    };
    if end_stream {
        // HEAD / 空 body：临时文件同样要清掉，避免泄漏。
        if let Body::TempFile { path, .. } = body {
            let _ = std::fs::remove_file(path);
        }
        return true;
    }

    let result = match body {
        // h2 0.4 的 send_data 是同步返回 Result（非 Future），无需 await。
        // File 分支失败时按 io::Error 处理（is_ok 只关心成败）。
        Body::Bytes(bytes) => send.send_data(Bytes::from(bytes.clone()), true),
        Body::File {
            file,
            offset,
            length,
        } => {
            if let Err(e) = send_file_h2(&mut send, file, *offset, *length).await {
                debug!(error = %e, "HTTP/2 发送文件失败");
                return false;
            }
            return true;
        }
        Body::TempFile {
            path,
            offset,
            length,
        } => {
            // 临时文件是「发完即删」的一次性产物，按路径打开即可。
            let opened = std::fs::File::open(path);
            let sent = match &opened {
                Ok(file) => send_file_h2(&mut send, file, *offset, *length).await,
                Err(e) => Err(std::io::Error::new(e.kind(), e.to_string())),
            };
            // 临时文件只服务本次响应，发完（无论成败）即删。
            let _ = std::fs::remove_file(path);
            if let Err(e) = sent {
                debug!(error = %e, "HTTP/2 发送临时文件失败");
                return false;
            }
            return true;
        }
    };
    result.is_ok()
}

/// h2 协议禁止的逐跳头：发送响应时须剔除，否则对端按协议错误处理。
fn is_h2_hop_by_hop(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" | "te"
    )
}

/// 流式发送文件区间：从 `offset` 起读 `length` 字节，分块 `send_data`。
///
/// h2 没有 sendfile 零拷贝（数据要经 TLS 加密），用 `dup` 派生独立游标后
/// 读取，避免影响共享句柄。
async fn send_file_h2(
    send: &mut h2::SendStream<Bytes>,
    file: &std::fs::File,
    offset: u64,
    mut length: u64,
) -> std::io::Result<()> {
    let mut file = tokio::fs::File::from_std(file.try_clone()?);
    file.seek(std::io::SeekFrom::Start(offset)).await?;

    let mut buf = vec![0u8; 8192];
    while length > 0 {
        let to_read = length.min(buf.len() as u64) as usize;
        let n = file.read(&mut buf[..to_read]).await?;
        if n == 0 {
            // 文件提前结束：以空块收尾，避免 stream 悬挂。
            send.send_data(Bytes::new(), true)
                .map_err(|e| std::io::Error::other(e.to_string()))?;
            return Ok(());
        }
        let is_last = n as u64 >= length;
        send.send_data(Bytes::copy_from_slice(&buf[..n]), is_last)
            .map_err(|e| std::io::Error::other(e.to_string()))?;
        length -= n as u64;
    }
    Ok(())
}

/// 透传上游 `101 Switching Protocols` 响应头到客户端（含读完头后预读的
/// 剩余字节——可能是上游立即发出的首个 WebSocket 帧）；成功返回 `true`。
async fn write_upgrade_head(stream: &mut Conn, upgrade: &Upgrade) -> bool {
    if stream.write_all(&upgrade.head).await.is_err() {
        return false;
    }
    if !upgrade.buffered.is_empty() && stream.write_all(&upgrade.buffered).await.is_err() {
        return false;
    }
    true
}

/// WebSocket 升级后的双向隧道：`copy_bidirectional` 在客户端与上游之间
/// 转发原始字节（不再解析 HTTP），直到任一端关闭或出错。
async fn tunnel_upgrade(stream: &mut Conn, mut upgrade: Upgrade) -> std::io::Result<()> {
    tokio::io::copy_bidirectional(stream, &mut upgrade.upstream)
        .await
        .map(|_| ())
}

/// 读请求头的结果。
enum ReadHeader {
    /// 解析出完整请求头，`usize` 为请求在缓冲区中的结束偏移。
    Complete(Request, usize),
    /// 连接关闭 / 空闲超时 / 读失败：应静默断开。
    Closed,
    /// 请求头读到一半超过 `client_header_timeout`：应回 408。
    Timeout,
    /// 请求头超过 `client_header_size`：应回 431。
    TooLarge,
    /// 请求头解析失败：应回 400。
    BadRequest,
}

/// 单次读的窗口上限（body 用）：控制 `buf` 一次扩容多少，避免大 body 一次性 reserve 过量。
const READ_CHUNK: usize = 8192;

/// 读请求头时的扩容窗口。
///
/// 请求头典型只有几百字节，按 [`READ_CHUNK`] 一次性 reserve 8KB 会让每个
/// keep-alive 请求都经历一次「64B → 8KB → 收缩」的大幅重分配。按 1KB 递进
/// 后典型请求只需 1~2 次扩容，系统调用次数基本不变，分配成本大幅下降。
const HEADER_CHUNK: usize = 1024;

/// 空闲连接等待首字节时的读窗口。
///
/// 刻意只留很小一块：`read_buf` 需要容量才能落数据，若在空闲等待前就
/// `reserve(READ_CHUNK)`，**每条空闲连接都会立刻吃掉 8KB 堆内存**（实测
/// 这正是每连接开销的主要来源之一）。首个读到的数据只是请求行开头，
/// 64B 足够触发「头开始计时」，其后立刻放宽到 [`HEADER_CHUNK`]。
const IDLE_BUF_CAP: usize = 64;

/// 从 `stream` 读一次并**直接**追加到 `buf`，不经过栈上中转数组。
///
/// 早期实现用 `let mut tmp = [0u8; 8192]` 中转，该数组会常驻
/// `handle_connection` 的 future 状态机（连接空闲 keep-alive 时也照占），
/// 是每连接 8KB 固定开销的来源之一。改成 `read_buf` 后中转完全消失。
///
/// 返回 `None` 表示超时、对端关闭或读失败（调用方应结束连接）。
async fn read_into_buf(stream: &mut Conn, buf: &mut Vec<u8>, timeout: Duration) -> Option<usize> {
    buf.reserve(READ_CHUNK);
    match tokio::time::timeout(timeout, stream.read_buf(buf)).await {
        Ok(Ok(0)) | Ok(Err(_)) | Err(_) => None,
        Ok(Ok(n)) => Some(n),
    }
}

/// 读入并解析一个完整请求头；期间计入 `Reading` 指标（`waiting` 即
/// keep-alive 空闲连接，故请求头读取完成前该连接不算等待）。
///
/// 三道闸（对标 nginx）：
/// 1. 首字节前的空闲等待受 `keepalive_timeout` 限制（超时静默断开）；
/// 2. 首字节到达后整段头必须在 `client_header_timeout` 内读完（超时 408）——
///    用固定 deadline 而非「每次读重新计时」，否则慢速慢头（slowloris）
///    每 59s 发一个字节就能永久占住连接；
/// 3. 累计字节不得超过 `client_header_size`（超限 431）。
async fn read_request_header(
    stream: &mut Conn,
    server: &CompiledServer,
    peer: SocketAddr,
    buf: &mut Vec<u8>,
    metrics: &Metrics,
    shutdown: &Shutdown,
) -> ReadHeader {
    metrics.begin_read();
    // 已有残留字节（管线化请求）→ 立刻进入「头读取」阶段。
    let mut header_deadline: Option<tokio::time::Instant> =
        (!buf.is_empty()).then(|| tokio::time::Instant::now() + server.header_timeout);
    let result = loop {
        match parser::parse(buf) {
            parser::ParseResult::Complete(mut req, offset) => {
                // 头恰好被一次读齐时不会走 Partial 分支，故此处按「头结束偏移」
                // 复查一次上限（offset 即请求头本身的字节数，不被后续 body 干扰）。
                if offset > server.header_size {
                    debug!(%peer, len = offset, limit = server.header_size, "请求头超过大小上限");
                    break ReadHeader::TooLarge;
                }
                // 在进入处理管线前定好请求 ID：后续代理转发、access 日志、
                // 响应头都读同一个值。
                ensure_request_id(&mut req);
                break ReadHeader::Complete(req, offset);
            }
            parser::ParseResult::Partial => {
                if buf.len() > server.header_size {
                    debug!(%peer, len = buf.len(), limit = server.header_size, "请求头超过大小上限");
                    break ReadHeader::TooLarge;
                }
                // 直接读进 `buf` 的空闲容量，不经过栈上中转数组。
                // 空闲等待阶段只留很小的窗口（见 `IDLE_BUF_CAP`）；一旦开始
                // 收请求头就放宽到 `HEADER_CHUNK`，减少系统调用次数。
                let want = if header_deadline.is_none() {
                    IDLE_BUF_CAP
                } else {
                    HEADER_CHUNK
                };
                if buf.capacity() - buf.len() < want {
                    buf.reserve(want);
                }
                // 空闲等待：先等第一个字节，同时响应优雅退出信号。
                let read_result = match header_deadline {
                    None => {
                        tokio::select! {
                            biased;
                            _ = shutdown.wait() => break ReadHeader::Closed,
                            r = tokio::time::timeout(server.keepalive_timeout, stream.read_buf(buf)) => {
                                match r {
                                    Ok(r) => r,
                                    Err(_) => {
                                        debug!(%peer, "keep-alive 空闲超时，关闭连接");
                                        break ReadHeader::Closed;
                                    }
                                }
                            }
                        }
                    }
                    Some(deadline) => {
                        if tokio::time::Instant::now() >= deadline {
                            debug!(%peer, "请求头读取超时");
                            break ReadHeader::Timeout;
                        }
                        match tokio::time::timeout_at(deadline, stream.read_buf(buf)).await {
                            Ok(r) => r,
                            Err(_) => {
                                debug!(%peer, "请求头读取超时");
                                break ReadHeader::Timeout;
                            }
                        }
                    }
                };
                match read_result {
                    Ok(0) => {
                        debug!(%peer, "连接在请求完成前关闭");
                        break ReadHeader::Closed;
                    }
                    Ok(n) => {
                        // 数据已由 `read_buf` 直接落在 `buf` 尾部，无需再拷贝。
                        debug_assert!(n > 0);
                        // 首字节到达：开始为整段头计时。
                        header_deadline.get_or_insert_with(|| {
                            tokio::time::Instant::now() + server.header_timeout
                        });
                    }
                    Err(e) => {
                        debug!(%peer, error = %e, "读请求失败");
                        break ReadHeader::Closed;
                    }
                }
            }
            parser::ParseResult::Error(_) => break ReadHeader::BadRequest,
        }
    };
    metrics.end_read();
    result
}

/// 服务分发辅助（避免闭包借用问题）。
async fn serve(
    loc: &CompiledLocation,
    req: &Request,
    body: &[u8],
    peer: SocketAddr,
) -> ServeOutcome {
    match &loc.handler {
        Some(h) => h.serve(req, body, peer).await,
        None => ServeOutcome::Response(Response::new(404).body("Not Found\n")),
    }
}

fn method_str(m: &Method) -> &str {
    match m {
        Method::Get => "GET",
        Method::Head => "HEAD",
        Method::Other(s) => s.as_str(),
    }
}

/// 序列化并写响应；`head_only`（HEAD 请求）省略 body。
///
/// `Connection` 头由连接层统一注入，避免响应构造处重复处理。
async fn write_response(
    stream: &mut Conn,
    response: &Response,
    head_only: bool,
    keep_alive: bool,
) -> std::io::Result<()> {
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let head = response.head_with_connection(conn);

    // 小响应体与响应头合并成一次 write：省掉一次 syscall 与一次 poll 往返
    // （对 1KB 级别的小文件，这点开销占比很高）。大 body 仍分开写，
    // 避免为拼接而多拷一份大缓冲。
    const COALESCE_LIMIT: usize = 64 * 1024;
    if !head_only {
        if let Body::Bytes(bytes) = response.body_ref() {
            if bytes.len() <= COALESCE_LIMIT {
                let mut buf = Vec::with_capacity(head.len() + bytes.len());
                buf.extend_from_slice(&head);
                buf.extend_from_slice(bytes);
                stream.write_all(&buf).await?;
                return stream.flush().await;
            }
        }
    }

    stream.write_all(&head).await?;
    if !head_only {
        match response.body_ref() {
            Body::Bytes(bytes) => stream.write_all(bytes).await?,
            Body::File {
                file,
                offset,
                length,
            } => {
                send_file(stream, file, *offset, *length).await?;
            }
            Body::TempFile {
                path,
                offset,
                length,
            } => {
                // 临时文件是「发完即删」的一次性产物，按路径打开即可。
                let sent = match std::fs::File::open(path) {
                    Ok(file) => send_file(stream, &Arc::new(file), *offset, *length).await,
                    Err(e) => Err(e),
                };
                // 临时文件只服务本次响应，发完（无论成败）即删。
                let _ = std::fs::remove_file(path);
                sent?;
            }
        }
    }
    stream.flush().await
}

/// 发送文件区间：明文走 sendfile 零拷贝，TLS 走 read+write 回退。
///
/// `file` 是调用方已打开的句柄（静态文件路径通常来自 `open_file_cache`），
/// 此处不再 `open()`；TLS / 非 sendfile 平台用 `dup`（`try_clone`）派生一个
/// 独立游标的句柄，成本远低于重新打开路径。
async fn send_file(
    stream: &mut Conn,
    file: &Arc<std::fs::File>,
    offset: u64,
    remaining: u64,
) -> std::io::Result<()> {
    match stream {
        // TLS 连接在用户态加密，无法 sendfile 零拷贝，直接走回退路径。
        Conn::Tls(_) => fallback_send_file(stream, file, offset, remaining).await,
        Conn::Plain(tcp) => send_file_plain(tcp, file, offset, remaining).await,
    }
}

/// 零拷贝发送文件区间到明文 socket；非 Linux/macOS 平台回退到 read+write。
async fn send_file_plain(
    stream: &mut TcpStream,
    file: &std::fs::File,
    mut offset: u64,
    mut remaining: u64,
) -> std::io::Result<()> {
    let in_fd = file.as_raw_fd();
    let out_fd = stream.as_raw_fd();

    while remaining > 0 {
        match platform::sendfile(out_fd, in_fd, offset, remaining as usize) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "sendfile 传输 0 字节",
                ));
            }
            Ok(n) => {
                offset += n as u64;
                remaining -= n as u64;
            }
            // 非阻塞 socket 缓冲区满：等待可写后重试同一区间。
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                stream.writable().await?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            // 平台不支持 sendfile：回退到读文件 + 写 socket。
            Err(e) if e.kind() == std::io::ErrorKind::Unsupported => {
                return fallback_send_file(stream, file, offset, remaining).await;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// 非零拷贝回退：从 `offset` 起读 `length` 字节并写到连接。
///
/// 用 `try_clone`（`dup`）得到独立文件游标，避免改动共享句柄的游标。
async fn fallback_send_file<W: AsyncWrite + Unpin>(
    stream: &mut W,
    file: &std::fs::File,
    offset: u64,
    mut length: u64,
) -> std::io::Result<()> {
    let mut file = tokio::fs::File::from_std(file.try_clone()?);
    file.seek(std::io::SeekFrom::Start(offset)).await?;

    let mut buf = vec![0u8; 8192];
    while length > 0 {
        let to_read = length.min(buf.len() as u64) as usize;
        let n = file.read(&mut buf[..to_read]).await?;
        if n == 0 {
            break;
        }
        stream.write_all(&buf[..n]).await?;
        length -= n as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 测量 `handle_connection` future 的体积：这个值决定了每条连接在堆上
    /// 的那块任务分配有多大，是「每连接内存」的主要固定成本。
    #[test]
    fn handle_connection_future_size() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("构建 runtime");
        rt.block_on(async {
            let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
            let addr = l.local_addr().expect("addr");
            let c = std::net::TcpStream::connect(addr).expect("connect");
            c.set_nonblocking(true).ok();
            let _accepted = l.accept();

            let server = Arc::new(CompiledServer {
                locations: Vec::new(),
                gzip: None,
                access_logger: None,
                keepalive_timeout: Duration::from_secs(75),
                header_timeout: Duration::from_secs(60),
                body_timeout: Duration::from_secs(60),
                send_timeout: Duration::from_secs(60),
                header_size: 32 * 1024,
                max_body: None,
            });
            let fut = handle_connection(
                Conn::Plain(TcpStream::from_std(c).expect("转为 tokio TcpStream")),
                "127.0.0.1:1".parse().expect("addr"),
                server,
                ConnectionPermit {
                    metrics: std::sync::Weak::new(),
                },
                Arc::new(Metrics::default()),
                Arc::new(Shutdown::new()),
            );
            let sz = std::mem::size_of_val(&fut);
            println!("handle_connection future = {sz} B");
            drop(fut);
            assert!(sz > 0);
        });
    }

    fn config_from_yaml(yaml: &str) -> Config {
        serde_yaml::from_str(yaml).expect("YAML 应可解析")
    }

    /// 运行 compile_bindings 并提取错误串（不要求 `ListenerBinding: Debug`）。
    fn compile_err(cfg: &Config) -> String {
        match compile_bindings(cfg, &HashMap::new(), &HashMap::new()) {
            Ok(_) => panic!("预期 compile_bindings 报错"),
            Err(e) => e,
        }
    }

    #[test]
    fn shared_listen_requires_tls() {
        let cfg = config_from_yaml(
            r#"
servers:
  - listen: ["0.0.0.0:8080"]
    locations: [{ path: "/", static: { root: /tmp } }]
  - listen: ["0.0.0.0:8080"]
    locations: [{ path: "/", static: { root: /tmp } }]
"#,
        );
        let err = compile_err(&cfg);
        assert!(err.contains("tls"), "err: {err}");
    }

    #[test]
    fn shared_listen_requires_server_name() {
        let cfg = config_from_yaml(
            r#"
servers:
  - listen: ["0.0.0.0:8080"]
    server_name: a.test
    tls: { cert: /tmp/a.crt, key: /tmp/a.key }
    locations: [{ path: "/", static: { root: /tmp } }]
  - listen: ["0.0.0.0:8080"]
    tls: { cert: /tmp/b.crt, key: /tmp/b.key }
    locations: [{ path: "/", static: { root: /tmp } }]
"#,
        );
        let err = compile_err(&cfg);
        assert!(err.contains("server_name"), "err: {err}");
    }

    #[test]
    fn shared_listen_rejects_duplicate_server_name() {
        let cfg = config_from_yaml(
            r#"
servers:
  - listen: ["0.0.0.0:8080"]
    server_name: a.test
    tls: { cert: /tmp/a.crt, key: /tmp/a.key }
    locations: [{ path: "/", static: { root: /tmp } }]
  - listen: ["0.0.0.0:8080"]
    server_name: a.test
    tls: { cert: /tmp/b.crt, key: /tmp/b.key }
    locations: [{ path: "/", static: { root: /tmp } }]
"#,
        );
        let err = compile_err(&cfg);
        assert!(err.contains("重复"), "err: {err}");
    }
}
