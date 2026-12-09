//! 上游服务池与负载均衡。
//!
//! 职责：
//! - 后端服务器运行时状态（活跃连接数、连续失败数、摘除/恢复时间）。
//! - 四种负载均衡策略：round_robin / weighted / least_conn / ip_hash。
//! - 被动健康检查：`max_fails` 次连续失败后摘除，`fail_timeout` 到期自动恢复。
//! - 动态 DNS 解析：配置 `resolve_interval` 后，带域名的后端周期性重新
//!   解析并原子替换后端列表（保留同地址后端状态），对标 nginx `resolver`
//!   动态解析场景。

use std::net::IpAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::core::config::{HealthCheckConfig, UpstreamConfig, UpstreamServer, parse_duration};

/// 负载均衡策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Strategy {
    RoundRobin,
    Weighted,
    LeastConn,
    IpHash,
}

impl Strategy {
    fn parse(s: Option<&str>) -> Self {
        match s.unwrap_or("round_robin") {
            "weighted" => Strategy::Weighted,
            "least_conn" => Strategy::LeastConn,
            "ip_hash" => Strategy::IpHash,
            _ => Strategy::RoundRobin,
        }
    }
}

/// 单个后端服务器的运行时状态。
pub struct Backend {
    pub addr: String,
    pub weight: u32,
    max_fails: u32,
    fail_timeout_ms: u64,
    /// 当前活跃连接数（least_conn 策略用）。
    active: AtomicU64,
    /// 连续失败次数。
    fails: AtomicU64,
    /// 摘除截止时间戳（Unix 毫秒），0 表示未摘除。
    down_until_ms: AtomicU64,
}

impl Backend {
    fn from_config(s: &UpstreamServer) -> Self {
        let fail_timeout = s
            .fail_timeout
            .as_deref()
            .and_then(parse_duration)
            .unwrap_or(Duration::from_secs(10));
        Self::from_parts(s.addr.clone(), s.weight, s.max_fails, fail_timeout)
    }

    /// 由解析出的具体地址与原始配置参数构造后端。
    fn from_parts(addr: String, weight: u32, max_fails: u32, fail_timeout: Duration) -> Self {
        Self {
            addr,
            weight: weight.max(1),
            max_fails,
            fail_timeout_ms: fail_timeout.as_millis() as u64,
            active: AtomicU64::new(0),
            fails: AtomicU64::new(0),
            down_until_ms: AtomicU64::new(0),
        }
    }

    /// 是否当前处于摘除状态。
    pub fn is_down(&self) -> bool {
        let down_until = self.down_until_ms.load(Ordering::Relaxed);
        if down_until == 0 {
            return false;
        }
        let now = now_ms();
        if now >= down_until {
            // 到期自动恢复。
            self.down_until_ms.store(0, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// 活跃连接数（含权重修正，least_conn 用）。
    fn effective_active(&self) -> u64 {
        // active/weight：权重大的后端能承受更多连接，故除以权重比较。
        self.active.load(Ordering::Relaxed) / self.weight as u64
    }

    /// 记录一次请求成功：重置失败计数。
    pub fn mark_success(&self) {
        self.fails.store(0, Ordering::Relaxed);
    }

    /// 记录一次请求失败：连续失败达到阈值则摘除。
    pub fn mark_failure(&self) {
        if self.max_fails == 0 {
            return; // 0 表示不摘除。
        }
        let n = self.fails.fetch_add(1, Ordering::Relaxed) + 1;
        if n >= self.max_fails as u64 {
            self.down_until_ms
                .store(now_ms() + self.fail_timeout_ms, Ordering::Relaxed);
            self.fails.store(0, Ordering::Relaxed);
        }
    }

    /// 主动健康检查成功：清除摘除状态并重置失败计数，提前恢复。
    pub fn force_recover(&self) {
        self.down_until_ms.store(0, Ordering::Relaxed);
        self.fails.store(0, Ordering::Relaxed);
    }
}

/// 负载均衡的共享可变状态（轮询游标、SWRR 当前权重）。
struct LbState {
    rr_index: u64,
    current_weights: Vec<i64>,
}

/// 上游服务池。
pub struct Upstream {
    name: String,
    strategy: Strategy,
    /// 运行时后端列表：`Mutex` 保护以便动态 DNS 刷新原子替换；
    /// 单个后端 `Arc` 共享（select 返回克隆，调用方跨 await 持有）。
    backends: Mutex<Vec<Arc<Backend>>>,
    lb: Mutex<LbState>,
    /// 主动健康检查配置；`None` 表示仅被动健康检查。
    health_check: Option<HealthCheckConfig>,
    /// 原始配置（含域名地址），动态 DNS 刷新依据。
    originals: Vec<UpstreamServer>,
    /// 动态 DNS 解析间隔；`None` 表示不启用。
    resolve_interval: Option<Duration>,
}

impl Upstream {
    pub fn from_config(name: &str, config: &UpstreamConfig) -> Self {
        let backends: Vec<Arc<Backend>> = config
            .servers
            .iter()
            .map(|s| Arc::new(Backend::from_config(s)))
            .collect();
        let current_weights = vec![0i64; backends.len()];
        Self {
            name: name.to_string(),
            strategy: Strategy::parse(config.strategy.as_deref()),
            backends: Mutex::new(backends),
            lb: Mutex::new(LbState {
                rr_index: 0,
                current_weights,
            }),
            health_check: config.health_check.clone(),
            originals: config.servers.clone(),
            resolve_interval: config.resolve_interval.as_deref().and_then(parse_duration),
        }
    }

    pub fn strategy(&self) -> Strategy {
        self.strategy
    }

    /// 后端列表快照（健康检查遍历与测试用）。
    pub fn backends(&self) -> Vec<Arc<Backend>> {
        self.backends.lock().unwrap().clone()
    }

    /// 上游服务池名（日志与诊断用）。
    pub fn name(&self) -> &str {
        &self.name
    }

    /// 主动健康检查配置（周期探测用）。
    pub fn health_check(&self) -> Option<&HealthCheckConfig> {
        self.health_check.as_ref()
    }

    /// 动态 DNS 解析间隔。
    pub fn resolve_interval(&self) -> Option<Duration> {
        self.resolve_interval
    }

    /// 是否启用动态 DNS 刷新（配置了间隔且存在域名后端）。
    pub fn needs_dns_refresh(&self) -> bool {
        self.resolve_interval.is_some() && self.originals.iter().any(|s| host_is_name(&s.addr))
    }

    /// 选择一个健康后端并登记活跃连接（调用方须在结束时 [`Upstream::release`]）。
    pub fn select(&self, client_ip: Option<IpAddr>) -> Option<Arc<Backend>> {
        let backends = self.backends.lock().unwrap();
        let healthy: Vec<usize> = backends
            .iter()
            .enumerate()
            .filter(|(_, b)| !b.is_down())
            .map(|(i, _)| i)
            .collect();
        if healthy.is_empty() {
            return None;
        }

        let idx = match self.strategy {
            Strategy::IpHash => {
                let h = hash_ip(client_ip);
                healthy[(h % healthy.len() as u64) as usize]
            }
            Strategy::LeastConn => self.select_least_conn(&healthy, &backends),
            Strategy::RoundRobin => {
                let mut lb = self.lb.lock().unwrap();
                let i = (lb.rr_index % healthy.len() as u64) as usize;
                lb.rr_index += 1;
                healthy[i]
            }
            Strategy::Weighted => {
                let mut lb = self.lb.lock().unwrap();
                self.select_weighted(&healthy, &backends, &mut lb)
            }
        };

        let backend = Arc::clone(&backends[idx]);
        backend.active.fetch_add(1, Ordering::Relaxed);
        Some(backend)
    }

    /// 连接结束：释放该后端的活跃连接计数。
    pub fn release(&self, backend: &Backend) {
        backend.active.fetch_sub(1, Ordering::Relaxed);
    }

    /// 主动健康检查：对被摘除的后端做一次探测，成功则提前恢复。
    ///
    /// 仅探测 `is_down()` 的后端；纯 TCP 探测连通即恢复，配置了
    /// `health_check.path` 则发 HTTP GET，状态码 < 500 视为健康。
    pub async fn probe_down_backends(&self) {
        let Some(hc) = self.health_check.as_ref() else {
            return;
        };
        let timeout = parse_duration(&hc.timeout).unwrap_or(Duration::from_secs(1));

        for backend in self.backends() {
            if !backend.is_down() {
                continue;
            }
            if probe_backend(&backend, hc, timeout).await {
                backend.force_recover();
                tracing::info!(
                    upstream = %self.name,
                    addr = %backend.addr,
                    "主动健康检查通过，后端已恢复"
                );
            }
        }
    }

    /// 周期任务调用：重新解析全部域名后端并原子替换运行时列表。
    ///
    /// 任一域名解析失败则整体放弃本次刷新（沿用旧列表），避免部分后端
    /// 被误删导致流量打空；IP 字面量后端原样保留。
    pub async fn refresh_dns(&self) {
        let originals = self.originals.clone();
        let resolved = resolve_originals(&originals, |host, port| {
            // 系统解析器（getaddrinfo），macOS/Linux 通用。
            let host = host.to_string();
            async move {
                match tokio::net::lookup_host((host.as_str(), port)).await {
                    Ok(iter) => Some(
                        iter.map(|sa| {
                            // IPv6 需方括号包裹，否则 `::1:port` 无法作为连接地址。
                            match sa.ip() {
                                IpAddr::V6(v6) => format!("[{v6}]:{}", sa.port()),
                                IpAddr::V4(v4) => format!("{v4}:{}", sa.port()),
                            }
                        })
                        .collect(),
                    ),
                    Err(e) => {
                        tracing::warn!(
                            upstream = %self.name,
                            host = %host,
                            error = %e,
                            "域名解析失败，保留旧后端列表"
                        );
                        None
                    }
                }
            }
        })
        .await;
        if let Some(resolved) = resolved {
            let before: Vec<String> = self.backends().iter().map(|b| b.addr.clone()).collect();
            self.apply_resolved(&resolved);
            let after: Vec<String> = self.backends().iter().map(|b| b.addr.clone()).collect();
            tracing::info!(
                upstream = %self.name,
                before = ?before,
                after = ?after,
                "动态 DNS 刷新完成"
            );
        }
    }

    /// 应用解析结果到运行时后端列表；同地址后端保留原状态（失败计数、
    /// 摘除状态、活跃连接不因刷新而丢失）。
    fn apply_resolved(&self, resolved: &[Vec<String>]) {
        let old = self.backends();
        let mut next: Vec<Arc<Backend>> = Vec::new();
        for (src, addrs) in self.originals.iter().zip(resolved) {
            let fail_timeout = src
                .fail_timeout
                .as_deref()
                .and_then(parse_duration)
                .unwrap_or(Duration::from_secs(10));
            for addr in addrs {
                match old.iter().find(|b| b.addr == *addr) {
                    Some(b) => next.push(Arc::clone(b)),
                    None => next.push(Arc::new(Backend::from_parts(
                        addr.clone(),
                        src.weight,
                        src.max_fails,
                        fail_timeout,
                    ))),
                }
            }
        }
        let mut lb = self.lb.lock().unwrap();
        lb.current_weights = vec![0i64; next.len()];
        lb.rr_index = 0;
        let mut backends = self.backends.lock().unwrap();
        *backends = next;
    }

    fn select_least_conn(&self, healthy: &[usize], backends: &[Arc<Backend>]) -> usize {
        let mut best = healthy[0];
        let mut best_active = backends[best].effective_active();
        for &i in &healthy[1..] {
            let a = backends[i].effective_active();
            if a < best_active {
                best = i;
                best_active = a;
            }
        }
        best
    }

    /// 平滑加权轮询（Smooth Weighted Round Robin，对齐 nginx）。
    fn select_weighted(
        &self,
        healthy: &[usize],
        backends: &[Arc<Backend>],
        lb: &mut LbState,
    ) -> usize {
        let mut best = healthy[0];
        let mut total = 0i64;
        for &i in healthy {
            lb.current_weights[i] += backends[i].weight as i64;
            total += backends[i].weight as i64;
            if lb.current_weights[i] > lb.current_weights[best] {
                best = i;
            }
        }
        lb.current_weights[best] -= total;
        best
    }
}

/// 主动探测单个后端：TCP 连通（无 `path`）或 HTTP 响应状态码 < 500。
async fn probe_backend(backend: &Backend, hc: &HealthCheckConfig, timeout: Duration) -> bool {
    // 1. 建立 TCP 连接（带超时）。
    let connect = tokio::time::timeout(timeout, TcpStream::connect(&backend.addr)).await;
    let Ok(Ok(mut conn)) = connect else {
        return false;
    };

    // 2. 纯 TCP 探测：连通即健康。
    let Some(path) = hc.path.as_deref() else {
        return true;
    };

    // 3. HTTP 探测：发 GET，读响应头，状态码 < 500 视为健康。
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
        backend.addr
    );
    if conn.write_all(request.as_bytes()).await.is_err() {
        return false;
    }

    let mut buf: Vec<u8> = Vec::with_capacity(512);
    let mut tmp = [0u8; 512];
    loop {
        match tokio::time::timeout(timeout, conn.read(&mut tmp)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => {
                buf.extend_from_slice(&tmp[..n]);
                // 只关心响应头，读到上限即停，避免大响应体拖慢探测。
                if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.len() > 8192 {
                    break;
                }
            }
            _ => return false,
        }
    }

    parse_status_code(&buf)
        .map(|code| code < 500)
        .unwrap_or(false)
}

/// 从 HTTP 响应头首行解析状态码。
fn parse_status_code(head: &[u8]) -> Option<u16> {
    let line_end = head.iter().position(|&b| b == b'\r' || b == b'\n')?;
    let line = std::str::from_utf8(&head[..line_end]).ok()?;
    let mut parts = line.split_whitespace();
    let version = parts.next()?;
    if !version.starts_with("HTTP/") {
        return None;
    }
    parts.next()?.parse().ok()
}

/// 当前 Unix 毫秒时间戳。
fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_millis() as u64
}

/// 拆分 `addr`（`host:port` 或 `[v6]:port`）为 `(host, port)`。
fn split_host_port(addr: &str) -> Option<(String, u16)> {
    if let Some(rest) = addr.strip_prefix('[') {
        // IPv6 字面量：`[::1]:8080`
        let end = rest.find(']')?;
        let host = rest[..end].to_string();
        let port: u16 = rest[end + 1..].strip_prefix(':')?.parse().ok()?;
        return Some((host, port));
    }
    let (host, port) = addr.rsplit_once(':')?;
    let port: u16 = port.parse().ok()?;
    Some((host.to_string(), port))
}

/// `addr` 是否为域名（非 IP 字面量）。
fn host_is_name(addr: &str) -> bool {
    split_host_port(addr)
        .map(|(host, _)| host.parse::<IpAddr>().is_err())
        .unwrap_or(false)
}

/// 依据解析函数计算全部后端地址，与 `originals` 一一对应。
///
/// - IP 字面量后端原样保留；
/// - 域名后端由 `resolve(host, port)` 展开为若干 `ip:port`；
/// - 任一域名解析失败返回 `None`（整体放弃本次刷新）。
async fn resolve_originals<F, Fut>(
    originals: &[UpstreamServer],
    mut resolve: F,
) -> Option<Vec<Vec<String>>>
where
    F: FnMut(&str, u16) -> Fut,
    Fut: std::future::Future<Output = Option<Vec<String>>>,
{
    let mut out = Vec::with_capacity(originals.len());
    for src in originals {
        match split_host_port(&src.addr) {
            Some((host, port)) if host.parse::<IpAddr>().is_err() => {
                out.push(resolve(&host, port).await?);
            }
            _ => out.push(vec![src.addr.clone()]),
        }
    }
    Some(out)
}

/// FNV-1a 哈希客户端 IP，用于 ip_hash 稳定路由。
fn hash_ip(ip: Option<IpAddr>) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut h = OFFSET;
    let mut write = |b: u8| {
        h ^= b as u64;
        h = h.wrapping_mul(PRIME);
    };
    match ip {
        Some(IpAddr::V4(v4)) => {
            for b in v4.octets() {
                write(b);
            }
        }
        Some(IpAddr::V6(v6)) => {
            for b in v6.octets() {
                write(b);
            }
        }
        None => write(0),
    }
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_upstream(strategy: Option<&str>, addrs: &[&str]) -> Upstream {
        let config = UpstreamConfig {
            strategy: strategy.map(String::from),
            servers: addrs
                .iter()
                .map(|a| crate::core::config::UpstreamServer {
                    addr: a.to_string(),
                    weight: 1,
                    max_fails: 1,
                    fail_timeout: None,
                })
                .collect(),
            health_check: None,
            resolve_interval: None,
        };
        Upstream::from_config("test", &config)
    }

    #[test]
    fn round_robin_cycles() {
        let up = make_upstream(None, &["a", "b", "c"]);
        let got: Vec<String> = (0..6)
            .map(|_| up.select(None).unwrap().addr.clone())
            .collect();
        assert_eq!(got, ["a", "b", "c", "a", "b", "c"]);
    }

    #[test]
    fn ip_hash_is_stable_for_same_ip() {
        let up = make_upstream(Some("ip_hash"), &["a", "b", "c"]);
        let ip = "10.0.0.7".parse::<IpAddr>().unwrap();
        let first = up.select(Some(ip)).unwrap().addr.clone();
        for _ in 0..10 {
            assert_eq!(up.select(Some(ip)).unwrap().addr, first);
        }
    }

    #[test]
    fn weighted_distributes_proportionally() {
        let config = UpstreamConfig {
            strategy: Some("weighted".into()),
            servers: vec![
                crate::core::config::UpstreamServer {
                    addr: "a".into(),
                    weight: 3,
                    max_fails: 0,
                    fail_timeout: None,
                },
                crate::core::config::UpstreamServer {
                    addr: "b".into(),
                    weight: 1,
                    max_fails: 0,
                    fail_timeout: None,
                },
            ],
            health_check: None,
            resolve_interval: None,
        };
        let up = Upstream::from_config("w", &config);
        let mut a = 0;
        let mut b = 0;
        for _ in 0..400 {
            match up.select(None).unwrap().addr.as_str() {
                "a" => a += 1,
                "b" => b += 1,
                _ => unreachable!(),
            }
        }
        // 3:1 权重，允许一定误差。
        assert_eq!(a + b, 400);
        assert!(a > b, "加权应偏向权重大的后端: a={a} b={b}");
        assert!((a * 100 / 400) >= 65, "a 占比应约 75%: a={a}");
    }

    #[test]
    fn backend_removed_after_max_fails() {
        let up = make_upstream(None, &["a", "b"]);
        // 摘除 a。
        let backend = up.backends().into_iter().find(|b| b.addr == "a").unwrap();
        backend.mark_failure(); // max_fails=1，立即摘除
        assert!(backend.is_down());

        // 现在只剩 b 可选。
        for _ in 0..5 {
            assert_eq!(up.select(None).unwrap().addr, "b");
        }
    }

    #[test]
    fn backend_recovers_after_fail_timeout() {
        let config = UpstreamConfig {
            strategy: None,
            servers: vec![crate::core::config::UpstreamServer {
                addr: "a".into(),
                weight: 1,
                max_fails: 1,
                fail_timeout: Some("1ms".into()),
            }],
            health_check: None,
            resolve_interval: None,
        };
        let up = Upstream::from_config("r", &config);
        let backend = up.backends()[0].clone();
        backend.mark_failure();
        assert!(backend.is_down());
        std::thread::sleep(Duration::from_millis(5));
        assert!(!backend.is_down());
    }

    /// 构造带健康检查配置的 upstream（单后端，fail_timeout 设长避免到期自动恢复）。
    fn make_hc_upstream(path: Option<&str>) -> (Upstream, std::net::TcpListener) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let config = UpstreamConfig {
            strategy: None,
            servers: vec![crate::core::config::UpstreamServer {
                addr,
                weight: 1,
                max_fails: 1,
                fail_timeout: Some("60s".into()),
            }],
            health_check: Some(crate::core::config::HealthCheckConfig {
                interval: "1s".into(),
                timeout: "500ms".into(),
                path: path.map(String::from),
            }),
            resolve_interval: None,
        };
        (Upstream::from_config("hc", &config), listener)
    }

    #[tokio::test]
    async fn active_health_check_recovers_down_backend_over_tcp() {
        let (up, listener) = make_hc_upstream(None);
        // 后端线程：接受一个连接即退出（纯 TCP 探测连通即健康）。
        let acceptor = std::thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                drop(stream);
            }
        });

        let backend = up.backends()[0].clone();
        backend.mark_failure();
        assert!(backend.is_down());

        up.probe_down_backends().await;
        assert!(!backend.is_down(), "纯 TCP 探测通过后应恢复");

        acceptor.join().unwrap();
    }

    #[tokio::test]
    async fn http_probe_rejects_5xx() {
        use std::io::{Read, Write};

        let (up, listener) = make_hc_upstream(Some("/health"));
        // 后端线程：响应 503。
        std::thread::spawn(move || {
            for mut s in listener.incoming().flatten() {
                let mut buf = [0u8; 512];
                let _ = s.read(&mut buf);
                let _ =
                    s.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n");
            }
        });

        let backend = up.backends()[0].clone();
        backend.mark_failure();
        assert!(backend.is_down());

        up.probe_down_backends().await;
        assert!(backend.is_down(), "5xx 响应不应视为健康，后端保持摘除");
    }

    // -----------------------------------------------------------------------
    // 动态 DNS 解析
    // -----------------------------------------------------------------------

    fn dns_upstream(addrs: &[&str], interval: Option<&str>) -> Upstream {
        let config = UpstreamConfig {
            strategy: None,
            servers: addrs
                .iter()
                .map(|a| crate::core::config::UpstreamServer {
                    addr: a.to_string(),
                    weight: 1,
                    max_fails: 1,
                    fail_timeout: None,
                })
                .collect(),
            health_check: None,
            resolve_interval: interval.map(String::from),
        };
        Upstream::from_config("dns", &config)
    }

    #[test]
    fn split_host_port_parses_v4_name_v6() {
        assert_eq!(
            split_host_port("127.0.0.1:8080"),
            Some(("127.0.0.1".into(), 8080))
        );
        assert_eq!(
            split_host_port("api.example.com:443"),
            Some(("api.example.com".into(), 443))
        );
        assert_eq!(split_host_port("[::1]:8080"), Some(("::1".into(), 8080)));
        assert_eq!(split_host_port("no-port"), None);
        assert_eq!(split_host_port(":bad"), None);
    }

    #[test]
    fn host_is_name_detects_domain() {
        assert!(host_is_name("api.example.com:8080"));
        assert!(!host_is_name("127.0.0.1:8080"));
        assert!(!host_is_name("[::1]:8080"));
    }

    #[test]
    fn needs_dns_refresh_only_with_interval_and_name() {
        assert!(dns_upstream(&["api.example.com:8080"], Some("30s")).needs_dns_refresh());
        // 无间隔：不启用。
        assert!(!dns_upstream(&["api.example.com:8080"], None).needs_dns_refresh());
        // 纯 IP：无需解析。
        assert!(!dns_upstream(&["127.0.0.1:8080"], Some("30s")).needs_dns_refresh());
    }

    #[tokio::test]
    async fn resolve_originals_expands_names_and_preserves_ips() {
        let originals = vec![
            crate::core::config::UpstreamServer {
                addr: "api.example.com:8080".into(),
                weight: 1,
                max_fails: 1,
                fail_timeout: None,
            },
            crate::core::config::UpstreamServer {
                addr: "10.0.0.1:80".into(),
                weight: 1,
                max_fails: 1,
                fail_timeout: None,
            },
        ];
        let resolved = resolve_originals(&originals, |host, port| {
            let host = host.to_string();
            async move {
                assert_eq!((host.as_str(), port), ("api.example.com", 8080));
                Some(vec![format!("1.2.3.4:{port}"), format!("5.6.7.8:{port}")])
            }
        })
        .await
        .unwrap();
        assert_eq!(
            resolved,
            vec![
                vec!["1.2.3.4:8080".to_string(), "5.6.7.8:8080".to_string()],
                vec!["10.0.0.1:80".to_string()],
            ]
        );

        // 解析失败：整体返回 None。
        let failed = resolve_originals(&originals, |_, _| async { None }).await;
        assert!(failed.is_none());
    }

    #[test]
    fn apply_resolved_replaces_backends_and_preserves_state() {
        let up = dns_upstream(&["api.example.com:8080"], Some("30s"));
        // 初始（未解析时保持配置原样）。
        let addrs: Vec<String> = up.backends().iter().map(|b| b.addr.clone()).collect();
        assert_eq!(addrs, vec!["api.example.com:8080"]);

        // 第一次刷新：解析出两个 IP。
        let resolved = vec![vec!["1.2.3.4:8080".to_string(), "5.6.7.8:8080".to_string()]];
        up.apply_resolved(&resolved);
        let addrs: Vec<String> = up.backends().iter().map(|b| b.addr.clone()).collect();
        assert_eq!(addrs, vec!["1.2.3.4:8080", "5.6.7.8:8080"]);
        // select 可路由到新后端。
        assert!(up.select(None).is_some());

        // 第二次刷新：IP 变化（模拟 DNS 变更）→ 旧 IP 被替换。
        let resolved2 = vec![vec!["9.9.9.9:8080".to_string()]];
        up.apply_resolved(&resolved2);
        let addrs: Vec<String> = up.backends().iter().map(|b| b.addr.clone()).collect();
        assert_eq!(addrs, vec!["9.9.9.9:8080"]);
    }

    #[test]
    fn apply_resolved_keeps_state_for_unchanged_addr() {
        let up = dns_upstream(&["api.example.com:8080"], Some("30s"));
        let resolved = vec![vec!["1.2.3.4:8080".to_string()]];
        up.apply_resolved(&resolved);

        // 摘除 1.2.3.4（max_fails=1 → 立即 down）。
        let b = up
            .backends()
            .into_iter()
            .find(|b| b.addr == "1.2.3.4:8080")
            .unwrap();
        b.mark_failure();
        assert!(b.is_down());

        // 再次刷新（DNS 未变）→ 同地址后端应保留原 Arc，摘除状态不丢失。
        up.apply_resolved(&resolved);
        let b2 = up
            .backends()
            .into_iter()
            .find(|b| b.addr == "1.2.3.4:8080")
            .unwrap();
        assert!(b2.is_down(), "刷新不应重置同地址后端的摘除状态");
    }

    #[tokio::test]
    async fn refresh_dns_resolves_localhost_full_chain() {
        // `localhost` 走真实系统解析器（macOS/Linux 均解析出回环地址）：
        // 验证 lookup_host → 地址格式化（IPv6 加方括号）→ apply_resolved 全链路。
        let up = dns_upstream(&["localhost:18099"], Some("30s"));
        up.refresh_dns().await;

        let addrs: Vec<String> = up.backends().iter().map(|b| b.addr.clone()).collect();
        assert!(!addrs.is_empty(), "域名应被解析为具体 IP 地址");
        for addr in &addrs {
            assert!(
                addr.starts_with("127.0.0.1:") || addr.starts_with("[::1]:"),
                "应解析出回环地址（IPv6 带方括号）: {addr}"
            );
        }
        // 解析出的地址可直接作为连接目标（SocketAddr 可解析）。
        for addr in &addrs {
            assert!(
                addr.parse::<std::net::SocketAddr>().is_ok(),
                "地址应可被 SocketAddr 解析: {addr}"
            );
        }
    }
}
