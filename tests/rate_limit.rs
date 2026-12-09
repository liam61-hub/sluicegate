//! 集成测试：限流接线（`limit_req` / `limit_conn`）。
//!
//! 分桶是否按 IP 独立，由 `rate_limit` 模块的单元测试覆盖；这里验证
//! 「配置 → 编译 → 请求管线」这条接线真的把限流算到了请求上。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, LimitReqConfig, LocationConfig, ProxyConfig, ServerConfig, UpstreamConfig,
    UpstreamServer,
};

static PORT: AtomicU16 = AtomicU16::new(19000);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 启动一个「读完请求后慢 1s 再响应」的后端，用来制造并发在途请求。
fn spawn_slow_backend() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            thread::spawn(move || {
                let mut buf: Vec<u8> = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    if let Some(p) = find_slice(&buf, b"\r\n\r\n") {
                        break p;
                    }
                    match s.read(&mut tmp) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                };
                let cl = String::from_utf8_lossy(&buf[..header_end])
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
                    .and_then(|l| {
                        l.split_once(':')
                            .and_then(|(_, v)| v.trim().parse::<usize>().ok())
                    })
                    .unwrap_or(0);
                let mut body = vec![0u8; cl];
                if cl > 0 && s.read_exact(&mut body).is_err() {
                    return;
                }
                thread::sleep(Duration::from_millis(1000));
                let _ = s.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                );
            });
        }
    });
    addr
}

/// 启动一个「读完请求后立即响应」的后端。
fn spawn_fast_backend() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            thread::spawn(move || {
                let mut buf = [0u8; 4096];
                if matches!(s.read(&mut buf), Ok(0) | Err(_)) {
                    return;
                }
                let _ = s.write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok",
                );
            });
        }
    });
    addr
}

fn spawn_limited_proxy(
    backend: &str,
    limit_req: Option<LimitReqConfig>,
    limit_conn: Option<u32>,
) -> String {
    let addr = next_addr();
    let config = Config {
        worker_threads: Some(2),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.clone()],
            server_name: None,
            tls: None,
            http2: false,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: None,
                proxy: Some(ProxyConfig {
                    upstream: "backend".to_string(),
                    ..Default::default()
                }),
                return_directive: None,
                rewrite: vec![],
                limit_req,
                limit_conn,
                stub_status: false,
                ..Default::default()
            }],
        }],
        upstreams: HashMap::from([(
            "backend".to_string(),
            UpstreamConfig {
                strategy: Some("round_robin".to_string()),
                servers: vec![UpstreamServer {
                    addr: backend.to_string(),
                    weight: 1,
                    max_fails: 1,
                    fail_timeout: None,
                }],
                health_check: None,
                resolve_interval: None,
            },
        )]),
        http: None,
        log: None,
    };

    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(2)
            .build()
            .expect("构建 runtime 失败");
        rt.block_on(sluicegate::core::event::run(config))
            .expect("事件循环异常");
    });
    addr
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                return s;
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

fn status_line(addr: &str) -> String {
    let mut s = connect_with_retry(addr);
    s.write_all(b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp.lines().next().unwrap_or("").to_string()
}

#[test]
fn limit_req_rejects_requests_over_burst() {
    // 后端必须快：限流桶按秒补充，请求一慢就会在两请求之间回满。
    let backend = spawn_fast_backend();
    // rate=1r/s、burst=1：连发多个请求，绝大多数必须被拦（只有 1 个突发额度，
    // 每秒再补 1 个）。用「至少被拦 N 次」而不是「第二个必被拦」，
    // 避免 CI 上的偶发调度停顿（停顿 1s 就会补充 1 个令牌）导致误报。
    let proxy = spawn_limited_proxy(&backend, Some(LimitReqConfig { rate: 1, burst: 1 }), None);

    // 并发扇出而不是串行发：串行时每个请求的往返都耗时，整套测试并行跑
    // 负载高时整组请求会跨过 1s 边界、令牌被补满，拦截数掉到 2 以下
    // （2026-11-01 整套 `cargo test` 偶发失败即此原因，单跑必过）。
    // 并发发的所有请求落在同一个令牌窗口内，判定与机器负载无关。
    let statuses: Vec<String> = thread::scope(|scope| {
        let handles: Vec<_> = (0..5)
            .map(|_| scope.spawn(|| status_line(&proxy)))
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("请求线程 panic"))
            .collect()
    });

    let passed = statuses
        .iter()
        .filter(|s| s.starts_with("HTTP/1.1 200"))
        .count();
    assert!(passed >= 1, "突发额度内应至少放行 1 个: {statuses:?}");
    let rejected = statuses
        .iter()
        .filter(|s| s.starts_with("HTTP/1.1 503"))
        .count();
    assert!(
        rejected >= 3,
        "rate=1r/s + burst=1 时并发 5 个请求应至少被拦 3 次，实际 {rejected}: {statuses:?}"
    );
}

#[test]
fn limit_conn_rejects_concurrent_requests() {
    let backend = spawn_slow_backend();
    let proxy = spawn_limited_proxy(&backend, None, Some(1));

    // 第一个请求会在后端挂 1s，期间占住 limit_conn 的那 1 个名额。
    let addr = proxy.clone();
    thread::spawn(move || {
        let _ = status_line(&addr);
    });
    thread::sleep(Duration::from_millis(250));

    assert!(
        status_line(&proxy).starts_with("HTTP/1.1 503"),
        "并发超限应回 503"
    );

    // 等第一个请求结束、名额释放后，应重新放行。
    thread::sleep(Duration::from_millis(1200));
    assert!(
        status_line(&proxy).starts_with("HTTP/1.1 200"),
        "名额释放后应恢复放行"
    );
}
