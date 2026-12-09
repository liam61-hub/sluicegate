//! 反向代理模块。
//!
//! 职责：把请求转发到上游服务池中的后端，改写 X-Forwarded-* 头，
//! 复用到后端的 keep-alive 连接，解析后端响应（Content-Length / chunked）
//! 并回填为 [`Response`]。被动健康检查由 `upstream` 模块承载，本模块在
//! 连接建立 / 读写成功失败时调用 `mark_success` / `mark_failure`。
//!
//! M4 起支持 `proxy_cache`（对标 nginx `ngx_http_proxy_cache_module`）：
//! GET/HEAD 请求按 `Host + URI` 计算缓存键，命中直接回磁盘缓存
//! （读文件，不经上游），未命中回源并写入缓存（仅 GET）。

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use h2::client::SendRequest;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;
use tracing::debug;

use crate::core::config::{ProxyConfig, ProxyTlsConfig, parse_duration, parse_size};
use crate::core::http::{Method, Request, Response, ServeOutcome, Upgrade};
use crate::modules::cache::CacheZone;
use crate::modules::upstream::{Backend, Upstream};

/// 到每个后端 keep-alive 空闲连接池的最大长度。
const MAX_IDLE_PER_BACKEND: usize = 32;

/// 建连 / 读写上游的缺省超时（与 nginx `proxy_connect_timeout` /
/// `proxy_read_timeout` / `proxy_send_timeout` 的缺省 60s 一致）。
const DEFAULT_PROXY_TIMEOUT: Duration = Duration::from_secs(60);
/// 缺省重试次数（0 表示不重试）。
const DEFAULT_PROXY_RETRIES: u32 = 1;
/// 响应体内存缓冲缺省上限（1m）；超过后溢写临时文件。
const DEFAULT_MAX_BUFFER_SIZE: u64 = 1024 * 1024;

/// 反向代理运行时载体。
pub struct Proxy {
    upstream: Arc<Upstream>,
    connect_timeout: Duration,
    /// 单次读上游操作无进展的超时（非整段响应总时长）。
    read_timeout: Duration,
    /// 单次写上游操作无进展的超时。
    write_timeout: Duration,
    /// 失败重试次数（0 = 不重试）。
    retries: u32,
    /// 响应体内存缓冲上限；超过后溢写临时文件。
    max_buffer_size: u64,
    /// 响应体硬上限；`None` 表示不限制。
    max_response_size: Option<u64>,
    pool: Mutex<HashMap<String, VecDeque<TcpStream>>>,
    /// 到上游的 HTTP 版本：`1`（HTTP/1.1 keep-alive）或 `2`（h2c 多路复用）。
    http_version: u8,
    /// h2c 连接池：每条连接可承载任意多个并发 stream。
    h2_pool: Mutex<HashMap<String, VecDeque<SendRequest<Bytes>>>>,
    /// 缓存区；`None` 表示该 location 未启用 proxy_cache。
    cache: Option<Arc<CacheZone>>,
    /// 状态码 → 有效期（`cache_valid`）；空 map 表示用 nginx 默认
    /// （缓存 200/301/302，永久有效）。
    cache_valid: HashMap<u16, Duration>,
    /// 是否允许缓存带 `Cookie` / `Authorization` 的请求（缺省禁止）。
    cache_credentials: bool,
    /// 到上游的 TLS 配置；`None` 表示明文（`http_version` 决定 h1 还是 h2c）。
    tls: Option<UpstreamTls>,
}

/// 到上游的 TLS 运行时载体：连接器 + SNI 主机名。
struct UpstreamTls {
    connector: TlsConnector,
    /// `proxy.ssl.server_name` 的覆盖值；`None` 时取 upstream 地址里的 host。
    server_name: Option<String>,
}

impl UpstreamTls {
    fn from_config(cfg: &ProxyTlsConfig) -> Self {
        // 信任锚：启动期校验已确认文件可读、至少含一张 PEM 证书。
        let mut roots = rustls::RootCertStore::empty();
        if let Some(path) = &cfg.trusted_certificate {
            let pem = std::fs::read(path).expect("启动期校验已确认 CA 文件可读");
            let mut rd = std::io::BufReader::new(&pem[..]);
            for cert in rustls_pemfile::certs(&mut rd) {
                let cert = cert.expect("启动期校验已确认 PEM 可解析");
                // 重复证书（add 报错）不算错误：配置里同一张 CA 写两遍不该起不来。
                let _ = roots.add(cert);
            }
        }
        let builder = rustls::ClientConfig::builder();
        let mut config = if cfg.verify {
            builder.with_root_certificates(roots).with_no_client_auth()
        } else {
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
                .with_no_client_auth()
        };
        // ALPN 必须声明 h2：rustls 只在协商到 h2 后才允许 h2 帧层使用该连接；
        // 上游若只支持 http/1.1，协商会失败而不是静默降级。
        config.alpn_protocols = vec![b"h2".to_vec()];
        Self {
            connector: TlsConnector::from(Arc::new(config)),
            server_name: cfg.server_name.clone(),
        }
    }

    /// 该后端连接的 SNI（也是开启校验时的证书主机名）。
    fn server_name_for(&self, backend: &Backend) -> io::Result<ServerName<'static>> {
        let host = match &self.server_name {
            Some(name) => name.clone(),
            None => host_of(&backend.addr),
        };
        ServerName::try_from(host.clone()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("上游 `{host}` 不是合法的 TLS 主机名（可用 proxy.ssl.server_name 指定）"),
            )
        })
    }
}

/// 从 `host:port` 取出 host（兼容 `[::1]:8080`）。
fn host_of(addr: &str) -> String {
    match addr.rsplit_once(':') {
        Some((host, _port)) if !host.is_empty() => host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string(),
        _ => addr.to_string(),
    }
}

/// 不做证书校验的验证器（`proxy.ssl.verify: false`）。
///
/// 内网上游普遍是自签证书，nginx 的 `proxy_ssl_verify` 缺省同样是 off。
/// 这里只跳过「证书链 + 主机名」校验，TLS 握手自身的完整性仍由协议保证；
/// 生产环境请在 `trusted_certificate` 给出信任锚并打开 `verify`。
#[derive(Debug)]
struct SkipServerVerification;

impl ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// 在任意 `AsyncRead + AsyncWrite` 上完成 h2 客户端握手，并把连接 driver
/// 交给独立任务持续 poll。
///
/// 抽成泛型是为了让明文 h2c 与 mTLS/h2 两条路径共用同一段握手与驱动逻辑：
/// `SendRequest` 与传输层无关，池化与 `forward_h2` 都不必区分是否 TLS。
async fn handshake_h2<S>(stream: S, connect_timeout: Duration) -> io::Result<SendRequest<Bytes>>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (send, connection) = match timeout(connect_timeout, h2::client::handshake(stream)).await {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => return Err(io::Error::other(e)),
        Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "上游 h2 握手超时")),
    };
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            debug!(error = %e, "上游 h2 连接结束");
        }
    });
    Ok(send)
}

impl Proxy {
    /// 从 upstream、代理配置（超时/重试）与缓存配置构造代理。
    ///
    /// `cache_valid` 为状态码 → 时长秒映射（解析后），空表示默认缓存规则。
    pub fn new(
        upstream: Arc<Upstream>,
        cfg: &ProxyConfig,
        cache: Option<Arc<CacheZone>>,
        cache_valid: HashMap<u16, Duration>,
    ) -> Self {
        // `connect_timeout` 是新字段；`timeout` 为历史别名，前者优先。
        let dur = |s: Option<&str>| s.and_then(parse_duration).unwrap_or(DEFAULT_PROXY_TIMEOUT);
        Self {
            upstream,
            connect_timeout: dur(cfg.connect_timeout.as_deref().or(cfg.timeout.as_deref())),
            read_timeout: dur(cfg.read_timeout.as_deref()),
            write_timeout: dur(cfg.send_timeout.as_deref()),
            retries: cfg.retries.unwrap_or(DEFAULT_PROXY_RETRIES),
            max_buffer_size: cfg
                .max_buffer_size
                .as_deref()
                .and_then(parse_size)
                .filter(|b| *b > 0)
                .unwrap_or(DEFAULT_MAX_BUFFER_SIZE),
            // `0` 或缺省 = 不限制。
            max_response_size: cfg
                .max_response_size
                .as_deref()
                .and_then(parse_size)
                .filter(|b| *b > 0),
            http_version: cfg.http_version.unwrap_or(1),
            pool: Mutex::new(HashMap::new()),
            h2_pool: Mutex::new(HashMap::new()),
            cache,
            cache_valid,
            cache_credentials: cfg.cache_credentials.unwrap_or(false),
            // 启动期校验已保证：配了 `ssl` 就一定是 `http_version: 2`，
            // 且 `verify: true` 时信任锚可读可解析。
            tls: cfg.ssl.as_ref().map(UpstreamTls::from_config),
        }
    }

    /// 处理一个代理请求。
    ///
    /// 请求带 `Upgrade: websocket` 时尝试 WebSocket 升级（对标 nginx
    /// 1.3.13+ 默认行为）：透传升级头给上游，上游回 `101` 则返回
    /// [`ServeOutcome::Upgrade`] 交由连接层建立双向隧道；上游拒绝（非 101）
    /// 则按普通响应回传，天然降级。
    ///
    /// 启用 proxy_cache 时 GET/HEAD 优先查缓存，未命中回源并写缓存
    /// （仅 GET 写；升级请求不缓存）。
    pub async fn serve(&self, req: &Request, body: &[u8], client_ip: IpAddr) -> ServeOutcome {
        // 0. proxy_cache：GET/HEAD 且非升级 → 查缓存。
        //
        // 缓存 key 只有 `scheme://Host+URI`，不含凭证，故带 `Cookie` /
        // `Authorization` 的请求默认不进缓存（否则 A 用户的私有响应会被
        // B 用户命中）；显式 `cache_credentials: true` 才放行。
        // 客户端显式 `Cache-Control: no-cache` / `Pragma: no-cache` 也不查缓存。
        let has_credentials =
            req.header("authorization").is_some() || req.header("cookie").is_some();
        let cacheable = self.cache.is_some()
            && !req.is_upgrade()
            && matches!(req.method, Method::Get | Method::Head)
            && (!has_credentials || self.cache_credentials)
            && !request_bypasses_cache(req);
        let cache_key = cacheable.then(|| cache_key_of(req));
        if let Some(key) = &cache_key {
            let zone = self.cache.as_ref().expect("cacheable 已保证 Some");
            let now = SystemTime::now();
            if let Some(hit) = zone.lookup(key, now) {
                // 命中：读磁盘直接回（HEAD 无 body，由连接层按 is_head 省略）。
                if let Ok(file) = zone.load_file(&hit) {
                    return ServeOutcome::Response(
                        Response::new(file.status)
                            .extend_headers(file.headers)
                            .body(file.body),
                    );
                }
                // 文件损坏/被删：视为 miss，回源覆盖。
            }
        }

        // 1. 带重试的转发（对标 nginx `proxy_next_upstream`）。
        //
        // 两类失败要区分开：
        // - 复用的池化连接已失效（上游 keepalive 比我们短）：换新连接重试；
        // - 新连接上失败：只有幂等方法才重试，否则 POST 可能被重复提交。
        let idempotent = matches!(req.method, Method::Get | Method::Head)
            || req.method == Method::Other("OPTIONS".to_string());
        let max_tries = self.retries.saturating_add(1).max(1);

        let mut attempt: u32 = 0;
        loop {
            attempt += 1;

            // 1a. 选后端。
            let Some(backend) = self.upstream.select(Some(client_ip)) else {
                return ServeOutcome::Response(
                    Response::new(502).body("Bad Gateway: no available upstream\n"),
                );
            };

            // 1b. 取（或建）到后端的连接。
            let (reused, conn) = match self.acquire(&backend).await {
                Ok(v) => v,
                Err(e) => {
                    backend.mark_failure();
                    self.upstream.release(&backend);
                    if attempt < max_tries {
                        debug!(addr = %backend.addr, error = %e, attempt, "连上游失败，重试");
                        continue;
                    }
                    // 超时语义上归 504（对齐 nginx），其余连接错误归 502。
                    let status = if e.kind() == io::ErrorKind::TimedOut {
                        504
                    } else {
                        502
                    };
                    return ServeOutcome::Response(
                        Response::new(status).body(format!("Bad Gateway: connect failed ({e})\n")),
                    );
                }
            };

            // 1c. 转发。
            match self
                .forward(
                    &backend,
                    conn,
                    req,
                    body,
                    client_ip,
                    cacheable,
                    cache_key.as_ref(),
                )
                .await
            {
                Ok(outcome) => return outcome,
                Err((stage, e)) => {
                    backend.mark_failure();
                    self.upstream.release(&backend);
                    // 池化连接失效必重试；新连接上只对幂等方法重试。
                    if attempt < max_tries && (reused || idempotent) {
                        debug!(
                            addr = %backend.addr,
                            stage,
                            error = %e,
                            reused,
                            attempt,
                            "上游交互失败，重试"
                        );
                        continue;
                    }
                    return {
                        // 读/写超时归 504 Gateway Timeout（对齐 nginx），
                        // 其余（连接被重置、协议错乱）归 502。
                        let status = if e.kind() == io::ErrorKind::TimedOut {
                            504
                        } else {
                            502
                        };
                        ServeOutcome::Response(
                            Response::new(status)
                                .body(format!("Bad Gateway: {stage} failed ({e})\n")),
                        )
                    };
                }
            }
        }
    }

    /// 单次转发：写请求 → 读响应 → 处理缓存与连接归池。
    ///
    /// 失败时返回 `(阶段, 错误)`，连接直接丢弃（不入池）。
    //
    // 7 个入参是 h1/h2 两条路径共用的协议要素（上游、连接、请求、body、客户端 IP、
    // 可缓存性、缓存键），拆结构体只会把同一组字段搬到调用点，还破坏与
    // `forward_h2` 的同构对照；故显式放行。
    #[allow(clippy::too_many_arguments)]
    async fn forward(
        &self,
        backend: &Backend,
        conn: UpstreamConn,
        req: &Request,
        body: &[u8],
        client_ip: IpAddr,
        cacheable: bool,
        cache_key: Option<&String>,
    ) -> Result<ServeOutcome, (&'static str, io::Error)> {
        let mut conn = match conn {
            UpstreamConn::H1(conn) => conn,
            UpstreamConn::H2(send) => {
                return self
                    .forward_h2(backend, send, req, body, client_ip, cacheable, cache_key)
                    .await;
            }
        };
        let upgrade = req.is_upgrade();

        // 2. 写请求（升级时透传 Upgrade/Sec-WebSocket-* 头）。
        write_request(
            &mut conn,
            req,
            body,
            client_ip,
            backend,
            upgrade,
            self.write_timeout,
        )
        .await
        .map_err(|e| ("write", e))?;

        // 3. 读响应。HEAD 请求的上游响应不带 body，须提前告知，否则会
        //    按 Content-Length 等正文等到超时。
        let head_only = matches!(req.method, Method::Head);
        match read_response(
            &mut conn,
            head_only,
            self.read_timeout,
            self.max_buffer_size,
            self.max_response_size,
        )
        .await
        .map_err(|e| ("read", e))?
        {
            // 3a. 101：升级成功，连接交还连接层做双向隧道（绝不复用、不缓存）。
            RawResponse::Upgrade { head, buffered } => {
                backend.mark_success();
                self.upstream.release(backend);
                Ok(ServeOutcome::Upgrade(Upgrade {
                    head,
                    upstream: conn,
                    buffered,
                }))
            }
            // 3b. 普通响应。
            RawResponse::Normal {
                status,
                headers,
                body: resp_body,
                reusable,
                declared_length,
            } => {
                backend.mark_success();
                if reusable {
                    self.release_conn(backend, conn);
                }
                self.upstream.release(backend);
                Ok(self.finish_normal(
                    req,
                    status,
                    headers,
                    resp_body,
                    declared_length,
                    head_only,
                    cacheable,
                    cache_key,
                ))
            }
        }
    }

    /// 普通响应的统一收尾：写缓存 → 构造回给客户端的响应。
    ///
    /// HTTP/1.1 与 h2 两条转发路径共用，避免缓存规则与 HEAD 语义漂移。
    #[allow(clippy::too_many_arguments)]
    fn finish_normal(
        &self,
        req: &Request,
        status: u16,
        headers: Vec<(String, String)>,
        resp_body: BodyBuf,
        declared_length: Option<u64>,
        head_only: bool,
        cacheable: bool,
        cache_key: Option<&String>,
    ) -> ServeOutcome {
        // 写缓存：GET + 状态码命中 cache_valid（或默认规则）+ 响应本身允许缓存。
        // 溢写到磁盘的大响应不进缓存（缓存本身也是整份读进内存）。
        if cacheable && matches!(req.method, Method::Get) && response_cacheable(&headers) {
            if let (Some(key), Some(zone), BodyBuf::Bytes(bytes)) =
                (cache_key, &self.cache, &resp_body)
            {
                if let Some(valid) = self.valid_for(status) {
                    let _ = zone.store(
                        key,
                        status,
                        &headers,
                        bytes,
                        valid.as_secs(),
                        SystemTime::now(),
                    );
                }
            }
        }
        let mut response = match resp_body {
            BodyBuf::Bytes(bytes) => Response::new(status).extend_headers(headers).body(bytes),
            BodyBuf::Temp(path, len) => Response::new(status)
                .extend_headers(headers)
                .body_temp_file(path, 0, len),
        };
        if head_only {
            // HEAD 不发 body，但 Content-Length 必须与 GET 一致。
            if let Some(len) = declared_length {
                response = response.content_length(len);
            }
        }
        ServeOutcome::Response(response)
    }

    /// 按配置的 `http_version` 取连接。
    async fn acquire(&self, backend: &Backend) -> io::Result<(bool, UpstreamConn)> {
        if self.http_version == 2 {
            let (reused, send) = self.acquire_h2(backend).await?;
            return Ok((reused, UpstreamConn::H2(send)));
        }
        let (reused, conn) = self.acquire_conn(backend).await?;
        Ok((reused, UpstreamConn::H1(conn)))
    }

    /// 取（或建立）到后端的 h2c 连接。
    ///
    /// h2 连接可多路复用，故池里存的是 `SendRequest` 句柄；复用前用
    /// `ready()` 零等待探测（连接被 GOAWAY / 关闭会立即返回错误）。
    async fn acquire_h2(&self, backend: &Backend) -> io::Result<(bool, SendRequest<Bytes>)> {
        // 池里只保留一条连接，但每个请求拿走的是 `SendRequest` 的**克隆**：
        // h2 允许同一连接上并发开 stream，这正是多路复用的价值。
        let pooled = self
            .h2_pool
            .lock()
            .unwrap()
            .get(&backend.addr)
            .and_then(|q| q.front().cloned());
        if let Some(send) = pooled {
            match timeout(self.connect_timeout, send.clone().ready()).await {
                Ok(Ok(_)) => return Ok((true, send)),
                Ok(Err(e)) => {
                    debug!(addr = %backend.addr, error = %e, "池化 h2 连接已失效");
                    self.h2_pool.lock().unwrap().remove(&backend.addr);
                }
                Err(_) => {
                    debug!(addr = %backend.addr, "池化 h2 连接就绪超时");
                    self.h2_pool.lock().unwrap().remove(&backend.addr);
                }
            }
        }

        let tcp = match timeout(self.connect_timeout, TcpStream::connect(&backend.addr)).await {
            Ok(Ok(conn)) => conn,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "连接上游超时")),
        };
        // 与 HTTP/1.1 路径一致：小响应不等 Nagle。
        let _ = tcp.set_nodelay(true);
        // 明文 h2c 与「TLS + ALPN h2」两条路径在这里分叉，但握手之后拿到的
        // 都是同一个 `SendRequest`，池化与转发逻辑完全共用。
        let send = match &self.tls {
            None => handshake_h2(tcp, self.connect_timeout).await?,
            Some(tls) => {
                let name = tls.server_name_for(backend)?;
                let stream = match timeout(self.connect_timeout, tls.connector.connect(name, tcp))
                    .await
                {
                    Ok(Ok(stream)) => stream,
                    Ok(Err(e)) => return Err(io::Error::other(e)),
                    Err(_) => {
                        return Err(io::Error::new(io::ErrorKind::TimedOut, "上游 TLS 握手超时"));
                    }
                };
                handshake_h2(stream, self.connect_timeout).await?
            }
        };
        Ok((false, send))
    }

    /// 把 h2 连接句柄放回池；每个后端只保留一条（连接本身多路复用）。
    ///
    /// 已有句柄时直接丢弃本次的克隆，避免同一后端堆积多条连接。
    fn release_h2(&self, backend: &Backend, send: SendRequest<Bytes>) {
        let mut pool = self.h2_pool.lock().unwrap();
        let q = pool.entry(backend.addr.clone()).or_default();
        if q.is_empty() {
            q.push_back(send);
        }
    }

    /// h2c 转发：一条连接可承载并发 stream，天然多路复用。
    ///
    /// 不支持 WebSocket 升级（RFC 8441 需要上游配合，当前直接回 502）；
    /// 请求体已在网关侧读完，按 `content-length` 分块写入并 `END_STREAM`。
    //
    // 入参及放行理由同 `forward`（两条路径保持同构，便于对照阅读）。
    #[allow(clippy::too_many_arguments)]
    async fn forward_h2(
        &self,
        backend: &Backend,
        send: SendRequest<Bytes>,
        req: &Request,
        body: &[u8],
        client_ip: IpAddr,
        cacheable: bool,
        cache_key: Option<&String>,
    ) -> Result<ServeOutcome, (&'static str, io::Error)> {
        if req.is_upgrade() {
            return Err((
                "connect",
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "上游 HTTP/2 不支持 WebSocket 升级",
                ),
            ));
        }
        let mut send = send
            .ready()
            .await
            .map_err(|e| ("connect", io::Error::other(e)))?;

        let request = build_h2_request(req, client_ip, backend, self.tls.is_some())
            .map_err(|e| ("write", e))?;
        let end_of_stream = body.is_empty();
        let (response, mut stream) = send
            .send_request(request, end_of_stream)
            .map_err(|e| ("write", io::Error::other(e)))?;
        if !body.is_empty() {
            send_h2_body(&mut stream, body, self.write_timeout)
                .await
                .map_err(|e| ("write", e))?;
        }

        let response = match timeout(self.read_timeout, response).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(e)) => return Err(("read", io::Error::other(e))),
            Err(_) => {
                return Err((
                    "read",
                    io::Error::new(io::ErrorKind::TimedOut, "读上游响应超时"),
                ));
            }
        };
        // h2 没有 101；出现即上游行为异常。
        if response.status() == 101 {
            return Err((
                "read",
                io::Error::other("上游 HTTP/2 连接返回 101 Switching Protocols"),
            ));
        }

        let status = response.status().as_u16();
        let mut declared_length = None;
        let mut headers = Vec::new();
        for (name, value) in response.headers() {
            let lower = name.as_str();
            if lower == "content-length" {
                declared_length = value.to_str().ok().and_then(|v| v.trim().parse().ok());
            }
            if is_hop_by_hop(lower) || lower == "transfer-encoding" {
                continue;
            }
            if let Ok(v) = value.to_str() {
                headers.push((lower.to_string(), v.to_string()));
            }
        }

        let mut recv = response.into_body();
        let mut sink = BodySink::new(self.max_buffer_size, self.max_response_size);
        loop {
            match timeout(self.read_timeout, recv.data()).await {
                Ok(Some(Ok(chunk))) => {
                    sink.push(&chunk).map_err(|e| ("read", e))?;
                    let _ = recv.flow_control().release_capacity(chunk.len());
                }
                Ok(Some(Err(e))) => return Err(("read", io::Error::other(e))),
                Ok(None) => break,
                Err(_) => {
                    return Err((
                        "read",
                        io::Error::new(io::ErrorKind::TimedOut, "读上游响应超时"),
                    ));
                }
            }
        }
        let resp_body = sink.finish().map_err(|e| ("read", e))?;

        backend.mark_success();
        self.upstream.release(backend);
        self.release_h2(backend, send);
        Ok(self.finish_normal(
            req,
            status,
            headers,
            resp_body,
            declared_length,
            matches!(req.method, Method::Head),
            cacheable,
            cache_key,
        ))
    }

    /// 状态码是否可缓存及有效期；未配置 `cache_valid` 时采用 nginx 默认
    /// （200/301/302 缓存、永久有效，靠 inactive/max_size 淘汰）。
    fn valid_for(&self, status: u16) -> Option<Duration> {
        if self.cache_valid.is_empty() {
            match status {
                200 | 301 | 302 => Some(Duration::from_secs(0)),
                _ => None,
            }
        } else {
            self.cache_valid.get(&status).copied()
        }
    }

    /// 从空闲池取连接，池空则新建（带连接超时）。
    ///
    /// 返回值第一项表示该连接是否来自池（决定失败后是否可以无条件重试）。
    /// 池里的连接可能已被对端关掉（上游 `keepalive_timeout` 短于本网关的
    /// 池保留时间），故取出后先做一次零开销活性探测。
    async fn acquire_conn(&self, backend: &Backend) -> io::Result<(bool, TcpStream)> {
        let pooled = self
            .pool
            .lock()
            .unwrap()
            .get_mut(&backend.addr)
            .and_then(|q| q.pop_front());
        if let Some(conn) = pooled {
            if is_alive(&conn) {
                return Ok((true, conn));
            }
            debug!(addr = %backend.addr, "池化连接已失效，丢弃后新建");
        }

        match timeout(self.connect_timeout, TcpStream::connect(&backend.addr)).await {
            Ok(Ok(conn)) => Ok((false, conn)),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "连接上游超时")),
        }
    }

    /// 把空闲连接放回池；超过上限则直接关闭。
    fn release_conn(&self, backend: &Backend, conn: TcpStream) {
        let mut pool = self.pool.lock().unwrap();
        let q = pool.entry(backend.addr.clone()).or_default();
        if q.len() < MAX_IDLE_PER_BACKEND {
            q.push_back(conn);
        }
        // 超出上限：conn 在此 drop，连接关闭。
    }
}

/// 池化连接活性探测：零等待地判断这条连接还能不能用。
///
/// 用 `recv(MSG_PEEK | MSG_DONTWAIT)` 而非 `peek().await`：后者在空闲连接上
/// 会一直 Pending，只能靠定时器兜底，等于给每个代理请求平白加一次超时往返。
///
/// 判定：
/// - 读回 0：对端已关闭 → 不可用；
/// - 读回 > 0：socket 上还有残留字节（上一次响应没读干净）→ 不可用，
///   否则这些字节会被当成下一次响应，污染整个连接；
/// - `EAGAIN`：健康空闲 → 可用。
fn is_alive(conn: &TcpStream) -> bool {
    use std::os::fd::AsRawFd;

    let mut probe = [0u8; 1];
    // SAFETY: fd 取自存活的 `TcpStream`；缓冲区为长度 1 的本地数组。
    let n = unsafe {
        libc::recv(
            conn.as_raw_fd(),
            probe.as_mut_ptr().cast::<libc::c_void>(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
        )
    };
    n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::WouldBlock
}

/// 解析后的后端原始响应。
enum RawResponse {
    /// 普通响应（body 已读齐，头已过滤逐跳头）。
    Normal {
        status: u16,
        headers: Vec<(String, String)>,
        body: BodyBuf,
        reusable: bool,
        /// 上游声明的 `Content-Length`（HEAD 响应需要原样回填给客户端）。
        declared_length: Option<u64>,
    },
    /// `101 Switching Protocols`（WebSocket 升级成功）。
    ///
    /// `head` 为原始响应头字节（含 `Upgrade` / `Sec-WebSocket-Accept` 等
    /// 逐跳头，必须原样透传）；`buffered` 为读完头后预读的剩余字节。
    Upgrade { head: Vec<u8>, buffered: Vec<u8> },
}

/// 到上游的连接：HTTP/1.1 裸 TCP 或 h2c 多路复用句柄。
enum UpstreamConn {
    H1(TcpStream),
    H2(SendRequest<Bytes>),
}

/// 构造 h2 请求：URI 同时承载 `:scheme` / `:authority` / `:path`，
/// 其余端到端头逐条透传（逐跳头与定界头由 h2 帧层负责）。
fn build_h2_request(
    req: &Request,
    client_ip: IpAddr,
    backend: &Backend,
    tls: bool,
) -> io::Result<http::Request<()>> {
    let host = req
        .header("host")
        .map(str::to_string)
        .unwrap_or_else(|| backend.addr.clone());
    let scheme = if tls { "https" } else { "http" };
    // `:scheme` 必须与实际传输一致：到上游走 TLS 时即使客户端用绝对形式
    // `http://` 请求，也要改写成 `https://`，否则上游会按明文语义处理。
    let absolute = req.uri.starts_with("http://") || req.uri.starts_with("https://");
    let uri = if absolute {
        if tls {
            req.uri.replacen("http://", "https://", 1)
        } else {
            req.uri.replacen("https://", "http://", 1)
        }
    } else {
        format!("{scheme}://{host}{}", req.uri)
    };
    let uri: http::Uri = uri
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("非法上游 URI: {e}")))?;
    let method = http::Method::from_bytes(method_str(&req.method).as_bytes())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("非法请求方法: {e}")))?;
    let mut out = http::Request::builder()
        .method(method)
        .uri(uri)
        .version(http::Version::HTTP_2)
        .body(())
        .map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("构造 h2 请求失败: {e}"),
            )
        })?;

    let mut existing_xff: Option<String> = None;
    for (name, value) in req.headers() {
        let lower = name.to_ascii_lowercase();
        // h2 禁止 `Host`（由 `:authority` 承载）与连接专用头；
        // `Content-Length` 由帧层定界，`Expect` 同样无意义。
        if is_hop_by_hop(name)
            || lower == "host"
            || lower == "content-length"
            || lower == "expect"
            || lower.starts_with("x-forwarded-")
            || lower == "x-real-ip"
        {
            if lower == "x-forwarded-for" {
                existing_xff = Some(value.clone());
            }
            continue;
        }
        if let (Ok(n), Ok(v)) = (
            http::HeaderName::from_bytes(name.as_bytes()),
            http::HeaderValue::from_str(value),
        ) {
            out.headers_mut().append(n, v);
        }
    }

    let forwarded_for = match existing_xff {
        Some(xff) => format!("{xff}, {client_ip}"),
        None => client_ip.to_string(),
    };
    for (name, value) in [
        ("x-real-ip", client_ip.to_string()),
        ("x-forwarded-for", forwarded_for),
        ("x-forwarded-proto", req.scheme().to_string()),
    ] {
        if let Ok(v) = http::HeaderValue::from_str(&value) {
            out.headers_mut().insert(name, v);
        }
    }
    Ok(out)
}

/// 按 h2 流控窗口分批写入请求体，最后一次携带 `END_STREAM`。
async fn send_h2_body(
    stream: &mut h2::SendStream<Bytes>,
    body: &[u8],
    send_timeout: Duration,
) -> io::Result<()> {
    stream.reserve_capacity(body.len());
    let mut offset = 0;
    while offset < body.len() {
        let capacity = match timeout(
            send_timeout,
            std::future::poll_fn(|cx| stream.poll_capacity(cx)),
        )
        .await
        {
            Ok(Some(Ok(cap))) if cap > 0 => cap,
            Ok(Some(Ok(_))) => continue,
            Ok(Some(Err(e))) => return Err(io::Error::other(e)),
            Ok(None) => {
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "上游 h2 流已关闭",
                ));
            }
            Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "写上游超时")),
        };
        let end = (offset + capacity).min(body.len());
        let chunk = Bytes::copy_from_slice(&body[offset..end]);
        let last = end == body.len();
        stream.send_data(chunk, last).map_err(io::Error::other)?;
        offset = end;
    }
    Ok(())
}

/// 需要跳过透传的逐跳（hop-by-hop）头。
const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
];

fn is_hop_by_hop(name: &str) -> bool {
    HOP_BY_HOP.iter().any(|h| name.eq_ignore_ascii_case(h))
}

fn method_str(m: &Method) -> &str {
    match m {
        Method::Get => "GET",
        Method::Head => "HEAD",
        Method::Other(s) => s.as_str(),
    }
}

/// 缓存键：`scheme://Host + URI`（含 query string，对齐 nginx 默认
/// `proxy_cache_key $scheme$host$request_uri`）。
///
/// 带上 scheme 是必要的：同一域名下 http 与 https 可能回不同内容，
/// 共用 key 会让 HTTPS 页面命中 HTTP 的缓存。
fn cache_key_of(req: &Request) -> String {
    let host = req.header("host").unwrap_or("").trim();
    format!("{}://{host}{}", req.scheme(), req.uri)
}

/// 客户端是否显式要求绕过缓存（`Cache-Control: no-cache` / `max-age=0` /
/// `Pragma: no-cache`）。
fn request_bypasses_cache(req: &Request) -> bool {
    if let Some(cc) = req.header("cache-control") {
        let cc = cc.to_ascii_lowercase();
        if cc.contains("no-cache") || cc.contains("no-store") || cc.contains("max-age=0") {
            return true;
        }
    }
    req.header("pragma")
        .map(|p| p.to_ascii_lowercase().contains("no-cache"))
        .unwrap_or(false)
}

/// 响应是否允许写入共享缓存。
///
/// 共享缓存的 key 里没有凭证维度，故只要响应带会话态或个人化标记，就整条
/// 不缓存：
/// - `Set-Cookie`：登录态 / 会话数据；
/// - `Cache-Control: no-store | private | no-cache`：上游明确禁止；
/// - `Vary: *`（不可缓存）或 `Vary` 含 `cookie` / `authorization`（按凭证变化）。
fn response_cacheable(headers: &[(String, String)]) -> bool {
    if header_value(headers, "set-cookie").is_some() {
        return false;
    }
    if let Some(cc) = header_value(headers, "cache-control") {
        let cc = cc.to_ascii_lowercase();
        if cc.contains("no-store") || cc.contains("private") || cc.contains("no-cache") {
            return false;
        }
    }
    if let Some(vary) = header_value(headers, "vary") {
        let vary = vary.to_ascii_lowercase();
        if vary.contains('*') || vary.contains("cookie") || vary.contains("authorization") {
            return false;
        }
    }
    true
}

/// 构造并写出转发请求：请求行 + 改写后的头 + body。
///
/// `upgrade` 为 WebSocket 升级请求（`Upgrade: websocket`）：透传
/// `Upgrade` / `Sec-WebSocket-*` 头，并把 `Connection` 统一改写为 `Upgrade`
/// （对齐 nginx 的 `proxy_set_header Upgrade $http_upgrade; Connection "upgrade"`）。
async fn write_request(
    conn: &mut TcpStream,
    req: &Request,
    body: &[u8],
    client_ip: IpAddr,
    backend: &Backend,
    upgrade: bool,
    send_timeout: Duration,
) -> io::Result<()> {
    let mut out = format!("{} {} HTTP/1.1\r\n", method_str(&req.method), req.uri).into_bytes();

    let mut has_host = false;
    let mut existing_xff: Option<String> = None;
    for (name, value) in req.headers() {
        let lower = name.to_ascii_lowercase();
        // 升级请求：`Upgrade` 与 `Sec-WebSocket-*` 必须透传（属升级握手专用）；
        // 其余逐跳头与 X-Forwarded-* 不转发；Content-Length 由连接层解码后的
        // body 统一重写（chunked 请求体已解码为原始字节）。
        //
        // `Expect` 一并丢弃：body 已在网关侧读完，仍向上游宣告
        // `100-continue` 会让上游等一个永远不会到来的 body，且其 `100 Continue`
        // 中间响应会污染复用的连接。
        let ws_header = upgrade && (lower == "upgrade" || lower.starts_with("sec-websocket-"));
        if (is_hop_by_hop(name) && !ws_header)
            || lower == "content-length"
            || lower == "expect"
            || lower.starts_with("x-forwarded-")
            || lower == "x-real-ip"
        {
            if lower == "x-forwarded-for" {
                existing_xff = Some(value.clone());
            }
            continue;
        }
        if lower == "host" {
            has_host = true;
        }
        out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
    }

    if !has_host {
        out.extend_from_slice(format!("Host: {}\r\n", backend.addr).as_bytes());
    }

    // X-Forwarded 头改写。协议跟随客户端到网关的连接（TLS → https），
    // 否则上游生成的绝对跳转 / Secure cookie 判定都会错。
    out.extend_from_slice(format!("X-Real-IP: {client_ip}\r\n").as_bytes());
    match existing_xff {
        Some(xff) => {
            out.extend_from_slice(format!("X-Forwarded-For: {xff}, {client_ip}\r\n").as_bytes())
        }
        None => out.extend_from_slice(format!("X-Forwarded-For: {client_ip}\r\n").as_bytes()),
    }
    out.extend_from_slice(format!("X-Forwarded-Proto: {}\r\n", req.scheme()).as_bytes());
    out.extend_from_slice(format!("Content-Length: {}\r\n", body.len()).as_bytes());
    if upgrade {
        // 升级握手：Connection 统一改写为 Upgrade（原 Connection 头已被过滤）。
        out.extend_from_slice(b"Connection: Upgrade\r\n\r\n");
    } else {
        out.extend_from_slice(b"Connection: keep-alive\r\n\r\n");
    }

    write_all_with_timeout(conn, &out, send_timeout).await?;
    if !body.is_empty() {
        write_all_with_timeout(conn, body, send_timeout).await?;
    }
    match timeout(send_timeout, conn.flush()).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(io::ErrorKind::TimedOut, "写上游超时")),
    }
}

/// 分块写，每次写操作都有超时（对标 nginx `proxy_send_timeout` 的
/// 「单次写无进展」语义，而不是整段请求的总时长）。
async fn write_all_with_timeout(
    conn: &mut TcpStream,
    mut data: &[u8],
    send_timeout: Duration,
) -> io::Result<()> {
    while !data.is_empty() {
        let n = match timeout(send_timeout, conn.write(data)).await {
            Ok(Ok(0)) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "写上游返回 0 字节",
                ));
            }
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(io::Error::new(io::ErrorKind::TimedOut, "写上游超时")),
        };
        data = &data[n..];
    }
    Ok(())
}

/// 读取完整后端响应：头 + body（Content-Length / chunked / 到 EOF）。
///
/// 状态码为 `101`（WebSocket 升级成功）时返回 [`RawResponse::Upgrade`]：
/// 原始响应头字节原样透传，预读字节作为隧道首帧候选。
///
/// `read_timeout` 作用于**每一次**读操作（对标 nginx `proxy_read_timeout`），
/// 因此持续有数据的慢响应不会被误杀，只有真正卡死的上游才会超时。
async fn read_response(
    conn: &mut TcpStream,
    head_only: bool,
    read_timeout: Duration,
    max_buffer: u64,
    max_total: Option<u64>,
) -> io::Result<RawResponse> {
    // 读头直到 `\r\n\r\n`；期间跳过 1xx 中间响应（如上游对
    // `Expect: 100-continue` 回的 `100 Continue`），否则它会被当成最终响应，
    // 真正的响应留在连接里污染下一次复用。
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let (version_minor, status, headers, header_end) = loop {
        let header_end = loop {
            if let Some(pos) = find_subslice(&buf, b"\r\n\r\n") {
                break pos;
            }
            let mut tmp = [0u8; 4096];
            let n = match timeout(read_timeout, conn.read(&mut tmp)).await {
                Ok(Ok(0)) => {
                    return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "响应头不完整"));
                }
                Ok(Ok(n)) => n,
                Ok(Err(e)) => return Err(e),
                Err(_) => {
                    return Err(io::Error::new(io::ErrorKind::TimedOut, "读上游响应头超时"));
                }
            };
            buf.extend_from_slice(&tmp[..n]);
        };

        let (version_minor, status, headers) = parse_response_head(&buf[..header_end])?;
        // 1xx（除 101 升级）均为中间响应：丢弃后继续读真正的响应头。
        if (100..200).contains(&status) && status != 101 {
            debug!(status, "跳过上游 1xx 中间响应");
            buf.drain(..header_end + 4);
            continue;
        }
        break (version_minor, status, headers, header_end);
    };

    let rest = buf[header_end + 4..].to_vec();

    // 101 Switching Protocols：连接升级（WebSocket 隧道），绝不复用；
    // 头须原样透传（Upgrade / Connection / Sec-WebSocket-Accept 均为逐跳头）。
    if status == 101 {
        let head = buf[..header_end + 4].to_vec();
        return Ok(RawResponse::Upgrade {
            head,
            buffered: rest,
        });
    }

    // 逐跳头不回传，且决定是否可复用连接。
    // `Content-Length` 一并丢弃：响应定界由连接层按实际 body 长度统一输出，
    // 透传上游的同名头会让客户端收到重复 `Content-Length`（wrk / Go 等
    // 严格客户端直接判为非法响应）。
    let response_headers: Vec<(String, String)> = headers
        .iter()
        .filter(|(n, _)| !is_hop_by_hop(n) && !n.eq_ignore_ascii_case("content-length"))
        .map(|(n, v)| (n.clone(), v.clone()))
        .collect();

    let connection = header_value(&headers, "connection");
    let is_chunked = header_value(&headers, "transfer-encoding")
        .map(|v| v.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false);
    let content_length =
        header_value(&headers, "content-length").and_then(|v| v.trim().parse::<usize>().ok());

    // 无 body 的状态码：204/304 按 RFC 9110 不得有 body，即使上游错发了
    // `Content-Length`（304 允许它表示「选中表示的大小」）也不能去读——
    // 读了就会把下一个响应吞掉。
    let bodyless = head_only || matches!(status, 204 | 304);

    let mut sink = BodySink::new(max_buffer, max_total);
    let reusable = if bodyless {
        keep_alive(version_minor, connection)
    } else if is_chunked {
        read_chunked_body(conn, rest, read_timeout, &mut sink).await?;
        keep_alive(version_minor, connection)
    } else if let Some(cl) = content_length {
        read_fixed_body(conn, rest, cl, read_timeout, &mut sink).await?;
        keep_alive(version_minor, connection)
    } else {
        // 无长度界定：读到 EOF，连接不可复用。
        read_to_eof(conn, rest, read_timeout, &mut sink).await?;
        false
    };

    Ok(RawResponse::Normal {
        status,
        headers: response_headers,
        body: sink.finish()?,
        reusable,
        declared_length: content_length.map(|n| n as u64),
    })
}

/// 依据 HTTP 版本与 `Connection` 头判断后端连接是否可复用。
fn keep_alive(version_minor: u8, connection: Option<&str>) -> bool {
    if version_minor == 0 {
        connection
            .map(|c| c.eq_ignore_ascii_case("keep-alive"))
            .unwrap_or(false)
    } else {
        !connection
            .map(|c| c.eq_ignore_ascii_case("close"))
            .unwrap_or(false)
    }
}

fn header_value<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(n, _)| n.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// 在字节切片中查找子串，返回起始索引。
fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() || haystack.len() < needle.len() {
        return None;
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 解析出的响应头：`(HTTP 次版本, 状态码, 头列表)`。
type ResponseHead = (u8, u16, Vec<(String, String)>);

/// 解析响应头（状态行 + 头），返回 `(HTTP 次版本, 状态码, 头列表)`。
fn parse_response_head(head: &[u8]) -> io::Result<ResponseHead> {
    let text = String::from_utf8_lossy(head);
    let mut lines = text.split("\r\n");

    let status_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "空响应头"))?;
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or("");
    let version_minor = if version.ends_with("/1.0") { 0 } else { 1 };
    let status: u16 = parts
        .next()
        .and_then(|s| s.trim().parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "响应状态码非法"))?;

    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((name.trim().to_string(), value.trim().to_string()));
        }
    }
    Ok((version_minor, status, headers))
}

/// 带缓冲的响应体读取器：从已读剩余字节 + socket 流式消费。
struct BodyReader<'a> {
    conn: &'a mut TcpStream,
    buf: Vec<u8>,
    pos: usize,
    /// 单次读操作的超时（`proxy_read_timeout` 语义）。
    read_timeout: Duration,
}

impl<'a> BodyReader<'a> {
    fn new(conn: &'a mut TcpStream, rest: Vec<u8>, read_timeout: Duration) -> Self {
        Self {
            conn,
            buf: rest,
            pos: 0,
            read_timeout,
        }
    }

    /// 读一行（以 `\r\n` 结尾，不含行尾）。
    async fn read_line(&mut self) -> io::Result<Vec<u8>> {
        loop {
            if let Some(pos) = find_subslice(&self.buf[self.pos..], b"\r\n") {
                let line = self.buf[self.pos..self.pos + pos].to_vec();
                self.pos += pos + 2;
                return Ok(line);
            }
            self.fill().await?;
        }
    }

    /// 精确读 `n` 字节。
    async fn read_exact(&mut self, n: usize) -> io::Result<Vec<u8>> {
        while self.buf.len() - self.pos < n {
            self.fill().await?;
        }
        let out = self.buf[self.pos..self.pos + n].to_vec();
        self.pos += n;
        Ok(out)
    }

    /// 把接下来的 `n` 字节流式搬进 [`BodySink`]（不整体分配，避免大响应 OOM）。
    async fn take_into(&mut self, mut n: usize, sink: &mut BodySink) -> io::Result<()> {
        while n > 0 {
            if self.pos >= self.buf.len() {
                self.buf.clear();
                self.pos = 0;
                self.fill().await?;
            }
            let take = (self.buf.len() - self.pos).min(n);
            sink.push(&self.buf[self.pos..self.pos + take])?;
            self.pos += take;
            n -= take;
        }
        Ok(())
    }

    /// 从 socket 读入更多字节；EOF 或超时报错。
    async fn fill(&mut self) -> io::Result<()> {
        let mut tmp = [0u8; 4096];
        let n = match timeout(self.read_timeout, self.conn.read(&mut tmp)).await {
            Ok(Ok(0)) => {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "响应体不完整"));
            }
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "读上游响应体超时"));
            }
        };
        self.buf.extend_from_slice(&tmp[..n]);
        Ok(())
    }
}

/// 上游响应体的落地形态：小响应留内存，超过上限溢写到临时文件。
enum BodyBuf {
    Bytes(Vec<u8>),
    /// `(临时文件路径, 字节数)`；由连接层发完后删除。
    Temp(PathBuf, u64),
}

/// 响应体缓冲：先攒内存，超过 `max_mem` 就整体落盘继续写。
///
/// 这是「别让一次大文件下载打爆网关内存」的关键：读上游时按块搬进
/// sink，而不是先 `read_exact(len)` 分配 `len` 大小的 Vec。
struct BodySink {
    mem: Vec<u8>,
    file: Option<(std::fs::File, PathBuf)>,
    written: u64,
    max_mem: u64,
    max_total: Option<u64>,
}

impl BodySink {
    fn new(max_mem: u64, max_total: Option<u64>) -> Self {
        Self {
            mem: Vec::new(),
            file: None,
            written: 0,
            max_mem,
            max_total,
        }
    }

    fn push(&mut self, data: &[u8]) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        if let Some(max) = self.max_total {
            if self.written + data.len() as u64 > max {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("上游响应超过 max_response_size（{max} 字节）"),
                ));
            }
        }

        if self.file.is_none() && self.written + data.len() as u64 <= self.max_mem {
            self.mem.extend_from_slice(data);
            self.written += data.len() as u64;
            return Ok(());
        }

        // 需要落盘：先把已缓冲的内存刷下去，再追加本块。
        if self.file.is_none() {
            use std::io::Write as _;
            let path = temp_body_path();
            let mut file = std::fs::File::create(&path)?;
            if !self.mem.is_empty() {
                file.write_all(&self.mem)?;
                self.mem = Vec::new();
            }
            self.file = Some((file, path));
        }
        let (file, _) = self.file.as_mut().expect("刚创建");
        {
            use std::io::Write as _;
            file.write_all(data)?;
        }
        self.written += data.len() as u64;
        Ok(())
    }

    /// 收尾：返回落地的响应体。临时文件的删除责任移交给连接层。
    fn finish(mut self) -> io::Result<BodyBuf> {
        match self.file.take() {
            Some((file, path)) => {
                let _ = file.sync_all();
                Ok(BodyBuf::Temp(path, self.written))
            }
            None => Ok(BodyBuf::Bytes(std::mem::take(&mut self.mem))),
        }
    }
}

impl Drop for BodySink {
    fn drop(&mut self) {
        // 读上游失败 / 中断且未 finish：删掉半成品临时文件，不留垃圾。
        if let Some((_, path)) = self.file.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// 临时响应体文件路径（进程内唯一）。
fn temp_body_path() -> PathBuf {
    use std::sync::atomic::AtomicU64;
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!("sluicegate-body-{}-{n}.tmp", std::process::id()))
}

/// 读取 Content-Length 定长的响应体。
async fn read_fixed_body(
    conn: &mut TcpStream,
    rest: Vec<u8>,
    length: usize,
    read_timeout: Duration,
    sink: &mut BodySink,
) -> io::Result<()> {
    let mut r = BodyReader::new(conn, rest, read_timeout);
    r.take_into(length, sink).await
}

/// 读取 chunked 编码的响应体。
async fn read_chunked_body(
    conn: &mut TcpStream,
    rest: Vec<u8>,
    read_timeout: Duration,
    sink: &mut BodySink,
) -> io::Result<()> {
    let mut r = BodyReader::new(conn, rest, read_timeout);
    loop {
        let line = r.read_line().await?;
        let size_str = String::from_utf8_lossy(&line);
        let hex = size_str.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(hex, 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "chunk 大小非法"))?;
        if size == 0 {
            // 结束 chunk：消费可选的 trailer 头，直到空行。
            loop {
                let l = r.read_line().await?;
                if l.is_empty() {
                    break;
                }
            }
            break;
        }
        r.take_into(size, sink).await?;
        // 消费 chunk 数据后的 CRLF。
        let _ = r.read_exact(2).await?;
    }
    Ok(())
}

/// 读取到 EOF（用于无长度界定的响应）。
async fn read_to_eof(
    conn: &mut TcpStream,
    rest: Vec<u8>,
    read_timeout: Duration,
    sink: &mut BodySink,
) -> io::Result<()> {
    sink.push(&rest)?;
    loop {
        let mut tmp = [0u8; 4096];
        let n = match timeout(read_timeout, conn.read(&mut tmp)).await {
            Ok(Ok(0)) => return Ok(()),
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "读上游响应超时"));
            }
        };
        sink.push(&tmp[..n])?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn finds_subslice() {
        assert_eq!(
            find_subslice(b"GET / HTTP/1.1\r\n\r\nbody", b"\r\n\r\n"),
            Some(14)
        );
        assert_eq!(find_subslice(b"abc", b"xyz"), None);
        assert_eq!(find_subslice(b"", b"\r\n\r\n"), None);
    }

    #[test]
    fn parses_response_head() {
        let (minor, status, headers) =
            parse_response_head(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nServer: x").unwrap();
        assert_eq!(minor, 1);
        assert_eq!(status, 200);
        assert_eq!(headers.len(), 2);
        assert_eq!(header_value(&headers, "content-length"), Some("5"));

        let (minor, status, _) = parse_response_head(b"HTTP/1.0 404 Not Found\r\n").unwrap();
        assert_eq!(minor, 0);
        assert_eq!(status, 404);
    }

    #[test]
    fn keep_alive_rules() {
        assert!(keep_alive(1, None));
        assert!(!keep_alive(1, Some("close")));
        assert!(!keep_alive(0, None));
        assert!(keep_alive(0, Some("keep-alive")));
    }

    #[test]
    fn hop_by_hop_filter() {
        assert!(is_hop_by_hop("Connection"));
        assert!(is_hop_by_hop("transfer-encoding"));
        assert!(!is_hop_by_hop("content-type"));
    }
}
