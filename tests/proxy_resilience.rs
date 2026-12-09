//! 集成测试：代理的韧性（超时 / 连接复用 / 1xx / 头部改写 / 不二次压缩）。
//!
//! 这些是「生产上随机 502、偶发乱码、POST 被重复提交」的真实来源，
//! 每个场景都用可控的假后端精确复现。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, GzipConfig, LocationConfig, ProxyConfig, ServerConfig, UpstreamConfig, UpstreamServer,
};

/// 代理监听端口起始值（避开其他测试文件的段位）。
static PORT: AtomicU16 = AtomicU16::new(18800);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 读一个完整请求（头 + 按 Content-Length 的 body），返回头部文本与 body。
fn read_request(s: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        if let Some(p) = find_slice(&buf, b"\r\n\r\n") {
            break p;
        }
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let cl = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let total = header_end + 4 + cl;
    while buf.len() < total {
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    Some((head, buf[header_end + 4..total].to_vec()))
}

/// 从请求头里取某个头的值（大小写不敏感）。
fn header_of(head: &str, name: &str) -> Option<String> {
    head.lines()
        .find(|l| {
            l.split_once(':')
                .map(|(k, _)| k.trim().eq_ignore_ascii_case(name))
                .unwrap_or(false)
        })
        .and_then(|l| l.split_once(':').map(|(_, v)| v.trim().to_string()))
}

/// 启动一个由 `handle` 决定行为的后端，返回地址。
fn spawn_backend<F>(handle: F) -> String
where
    F: Fn(TcpStream) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handle = std::sync::Arc::new(handle);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(s) = stream else { break };
            let handle = std::sync::Arc::clone(&handle);
            thread::spawn(move || handle(s));
        }
    });
    addr
}

/// 启动代理；`tune` 用于定制 `proxy` 段，`gzip` 用于定制压缩。
fn spawn_proxy(
    backend: &str,
    tune: impl FnOnce(&mut ProxyConfig),
    gzip: Option<GzipConfig>,
) -> String {
    let addr = next_addr();
    let mut proxy = ProxyConfig {
        upstream: "backend".to_string(),
        ..Default::default()
    };
    tune(&mut proxy);

    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.clone()],
            server_name: None,
            tls: None,
            http2: false,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: None,
                proxy: Some(proxy),
                return_directive: None,
                rewrite: vec![],
                limit_req: None,
                limit_conn: None,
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
                    max_fails: 0, // 不摘除，保证重试仍打到同一个后端
                    fail_timeout: None,
                }],
                health_check: None,
                resolve_interval: None,
            },
        )]),
        http: Some(sluicegate::core::config::HttpConfig {
            gzip,
            ..Default::default()
        }),
        log: None,
    };

    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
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
                s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
                return s;
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 发一个请求并读回完整响应文本。
fn request(addr: &str, raw: &[u8]) -> String {
    let mut s = connect_with_retry(addr);
    s.write_all(raw).unwrap();
    let mut resp = Vec::new();
    let _ = s.read_to_end(&mut resp);
    String::from_utf8_lossy(&resp).into_owned()
}

#[test]
fn stalled_upstream_returns_504_not_hang() {
    // 后端读完请求后不响应，一直挂着。
    let backend = spawn_backend(|mut s| {
        let _ = read_request(&mut s);
        thread::sleep(Duration::from_secs(30));
    });
    let proxy = spawn_proxy(&backend, |p| p.read_timeout = Some("300ms".into()), None);

    let started = Instant::now();
    let resp = request(
        &proxy,
        b"GET /slow HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
    );
    let elapsed = started.elapsed();

    assert!(
        resp.starts_with("HTTP/1.1 504 "),
        "上游读超时应回 504（而不是无限等待）: {resp}"
    );
    assert!(
        elapsed < Duration::from_secs(4),
        "必须在 proxy_read_timeout 附近返回，实际耗时 {elapsed:?}"
    );
}

#[test]
fn stale_pooled_connection_does_not_break_next_request() {
    // 后端回完响应后宣告 keep-alive 却立刻关闭连接（典型 upstream
    // keepalive_timeout 短于网关的场景），网关池里会留下一条死连接。
    let backend = spawn_backend(|mut s| {
        if read_request(&mut s).is_none() {
            return;
        }
        let body = b"ok";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
            body.len()
        );
        let _ = s.write_all(resp.as_bytes());
        let _ = s.write_all(body);
        // 立刻关闭：池化连接就此失效。
    });
    let proxy = spawn_proxy(&backend, |_| {}, None);

    for i in 0..3 {
        let resp = request(
            &proxy,
            b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n",
        );
        assert!(
            resp.starts_with("HTTP/1.1 200 "),
            "第 {i} 次请求被池中死连接拖挂: {resp}"
        );
    }
}

#[test]
fn skips_1xx_interim_and_strips_expect() {
    // 后端先回 `100 Continue`，再回真正的响应；同时回显收到的关键头。
    let backend = spawn_backend(|mut s| {
        let Some((head, _body)) = read_request(&mut s) else {
            return;
        };
        let expect = header_of(&head, "expect").unwrap_or_else(|| "none".to_string());
        let proto = header_of(&head, "x-forwarded-proto").unwrap_or_else(|| "none".to_string());
        let _ = s.write_all(b"HTTP/1.1 100 Continue\r\n\r\n");
        let body = format!("expect={expect};proto={proto}");
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = s.write_all(resp.as_bytes());
    });
    let proxy = spawn_proxy(&backend, |_| {}, None);

    let resp = request(
        &proxy,
        b"POST /upload HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 4\r\nConnection: close\r\n\r\nping",
    );

    // 客户端自己宣告了 `Expect: 100-continue`，故本网关会先回一个
    // `100 Continue`；上游那个 100 必须被吞掉，不能变成第二个 100。
    assert_eq!(
        resp.matches("HTTP/1.1 100 Continue").count(),
        1,
        "上游的 1xx 中间响应应被跳过（只应有网关自己的那一个）: {resp}"
    );
    assert!(
        resp.contains("HTTP/1.1 200 OK"),
        "跳过 1xx 后应返回真正的 200: {resp}"
    );
    // body 已由网关读齐，故 `Expect` 不应再转给上游。
    assert!(
        resp.contains("expect=none"),
        "Expect 头应被剥掉（body 已缓冲，转给上游只会让上游干等）: {resp}"
    );
    // 明文连接 → http。
    assert!(
        resp.contains("proto=http"),
        "明文连接应上报 X-Forwarded-Proto: http: {resp}"
    );
}

#[test]
fn does_not_double_encode_already_gzipped_response() {
    // 后端自己压缩过（带 Content-Encoding: gzip），网关不得再压一遍。
    let backend = spawn_backend(|mut s| {
        if read_request(&mut s).is_none() {
            return;
        }
        let body = b"GZIPPED";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = s.write_all(resp.as_bytes());
        let _ = s.write_all(body);
    });
    let proxy = spawn_proxy(
        &backend,
        |_| {},
        Some(GzipConfig {
            enabled: true,
            min_length: 1,
            types: vec![],
            level: 6,
        }),
    );

    let resp = request(
        &proxy,
        b"GET / HTTP/1.1\r\nHost: x\r\nAccept-Encoding: gzip\r\nConnection: close\r\n\r\n",
    );

    let encodings = resp
        .lines()
        .filter(|l| l.to_ascii_lowercase().starts_with("content-encoding"))
        .count();
    assert_eq!(
        encodings, 1,
        "已编码的响应不得再压一层（会出现两个 Content-Encoding）: {resp}"
    );
    assert!(resp.ends_with("GZIPPED"), "body 不应被网关二次压缩: {resp}");
}

#[test]
fn non_idempotent_request_is_not_retried() {
    // 后端在收到完整请求后断开（相当于处理到一半失败）。
    // POST 不幂等 → 不得重试（否则可能重复下单）。
    use std::sync::atomic::AtomicUsize;
    static HITS: AtomicUsize = AtomicUsize::new(0);

    let backend = spawn_backend(|mut s| {
        let Some((_head, _body)) = read_request(&mut s) else {
            return;
        };
        HITS.fetch_add(1, Ordering::SeqCst);
        // 什么都不回，直接关连接。
    });
    let proxy = spawn_proxy(
        &backend,
        |p| {
            p.read_timeout = Some("300ms".into());
            p.retries = Some(2);
        },
        None,
    );

    let resp = request(
        &proxy,
        b"POST /pay HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nConnection: close\r\n\r\nping",
    );
    assert!(resp.starts_with("HTTP/1.1 5"), "POST 失败应回 5xx: {resp}");
    assert_eq!(
        HITS.load(Ordering::SeqCst),
        1,
        "非幂等请求不得重试（实际命中后端 {} 次）",
        HITS.load(Ordering::SeqCst)
    );
}
