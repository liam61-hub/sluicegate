//! 集成测试：M4 proxy_cache（磁盘缓存 + 内存索引）。
//!
//! 用极简 std TCP 后端（每次请求递增计数，回显 `X-Hit` 头）验证：
//! - 命中缓存不再回源（第二次请求后端计数不变，缓存头原样透传）
//! - `cache_valid` 过期后重新回源
//! - 未配置的状态码不缓存
//! - 缓存键含 query string
//! - 非 GET 方法不缓存
//! - WebSocket 升级不缓存（101 透传后 GET 仍回源）

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, HttpConfig, LocationConfig, ProxyCacheConfig, ProxyConfig, ServerConfig,
    UpstreamConfig, UpstreamServer,
};

/// 代理监听端口起始值（避免与其他测试文件冲突）。
static PORT: AtomicU16 = AtomicU16::new(18200);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn make_server(addr: &str) -> UpstreamServer {
    UpstreamServer {
        addr: addr.to_string(),
        weight: 1,
        max_fails: 1,
        fail_timeout: None,
    }
}

/// 在字节切片中查找子串，返回起始索引。
fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 极简后端：每收到一个请求计数 +1，响应 `X-Hit: <n>` + body `hit-<n>`。
fn handle_backend_conn(mut s: TcpStream, hits: Arc<AtomicU64>) {
    let Some(head) = read_request_head(&mut s) else {
        return;
    };
    respond_hit(s, &head, hits);
}

/// 依据已读到的请求头返回 X-Hit 响应。
fn respond_hit(mut s: TcpStream, head: &str, hits: Arc<AtomicU64>) {
    let cl = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let mut rest = vec![0u8; cl];
    if cl > 0 && s.read_exact(&mut rest).is_err() {
        return;
    }

    let n = hits.fetch_add(1, Ordering::SeqCst) + 1;
    let body = format!("hit-{n}");
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Hit: {n}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = s.write_all(resp.as_bytes());
}

/// 读取请求头直到 `\r\n\r\n`，返回头部文本。
fn read_request_head(s: &mut TcpStream) -> Option<String> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if find_slice(&buf, b"\r\n\r\n").is_some() {
            return Some(String::from_utf8_lossy(&buf).into_owned());
        }
        match s.read(&mut tmp) {
            Ok(0) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return None,
        }
    }
}

/// 启动后端，返回 `(监听地址, 请求计数)`。
fn spawn_backend() -> (String, Arc<AtomicU64>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let hits = Arc::new(AtomicU64::new(0));
    let hits2 = hits.clone();
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(s) => handle_backend_conn(s, hits2.clone()),
                Err(_) => break,
            }
        }
    });
    (addr, hits)
}

fn temp_cache_dir(tag: &str) -> String {
    let dir = std::env::temp_dir().join(format!("ngrs-cache-it-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir.to_str().unwrap().to_string()
}

fn zone(dir: &str) -> ProxyCacheConfig {
    ProxyCacheConfig {
        name: "z".to_string(),
        path: dir.to_string(),
        max_size: None,
        inactive: None,
    }
}

fn valid(map: &[(&str, &str)]) -> HashMap<String, String> {
    map.iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// 启动带 proxy_cache 的代理（location `/` → backend）。
fn spawn_cached_proxy(
    addr: &str,
    backend: &str,
    cache: ProxyCacheConfig,
    cache_valid: Option<HashMap<String, String>>,
) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            server_name: None,
            tls: None,
            http2: false,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: None,
                proxy: Some(ProxyConfig {
                    upstream: "backend".to_string(),
                    cache: Some(cache.name.clone()),
                    cache_valid,
                    ..Default::default()
                }),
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
                servers: vec![make_server(backend)],
                health_check: None,
                resolve_interval: None,
            },
        )]),
        http: Some(HttpConfig {
            proxy_cache: vec![cache],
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
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => return stream,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 发起 GET，返回 `(完整响应, X-Hit 值)`。
fn get(addr: &str, path: &str) -> (String, u64) {
    let mut s = connect_with_retry(addr);
    s.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let hit = resp
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("x-hit:"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<u64>().ok())
        })
        .unwrap_or(0);
    (resp, hit)
}

/// 发起 POST（空 body），返回 `(完整响应, X-Hit 值)`。
fn post(addr: &str, path: &str) -> (String, u64) {
    let mut s = connect_with_retry(addr);
    s.write_all(
        format!(
            "POST {path} HTTP/1.1\r\nHost: example.com\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .as_bytes(),
    )
    .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let hit = resp
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("x-hit:"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<u64>().ok())
        })
        .unwrap_or(0);
    (resp, hit)
}

#[test]
fn cache_hit_serves_second_request_from_disk() {
    let (backend, hits) = spawn_backend();
    let dir = temp_cache_dir("hit");
    let proxy = next_addr();
    // 未配 cache_valid：默认缓存 200（永久，靠 inactive 淘汰）。
    spawn_cached_proxy(&proxy, &backend, zone(&dir), None);

    let (r1, h1) = get(&proxy, "/api/a");
    assert!(r1.starts_with("HTTP/1.1 200 OK\r\n"), "首次回源: {r1}");
    assert_eq!(h1, 1);

    let (r2, h2) = get(&proxy, "/api/a");
    assert_eq!(h2, 1, "第二次请求应命中缓存（X-Hit 仍为 1）");
    assert_eq!(hits.load(Ordering::SeqCst), 1, "后端应只收到一次请求");
    assert!(
        r2.contains("X-Hit: 1\r\n"),
        "缓存命中的响应头应原样透传: {r2}"
    );
    assert!(r2.ends_with("hit-1"), "缓存命中的 body 应一致: {r2}");

    // 缓存文件确实落到磁盘（hash 目录非空）。
    let sub_count = std::fs::read_dir(&dir).map(|d| d.count()).unwrap_or(0);
    assert!(sub_count > 0, "磁盘上应存在缓存文件");
}

#[test]
fn cache_expires_after_cache_valid() {
    let (backend, hits) = spawn_backend();
    let dir = temp_cache_dir("expire");
    let proxy = next_addr();
    spawn_cached_proxy(&proxy, &backend, zone(&dir), Some(valid(&[("200", "1s")])));

    let (_, h1) = get(&proxy, "/api/b");
    assert_eq!(h1, 1);

    // 超过 cache_valid 1s 后重新回源。
    thread::sleep(Duration::from_millis(1500));
    let (_, h2) = get(&proxy, "/api/b");
    assert_eq!(h2, 2, "过期后应重新回源");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[test]
fn uncached_status_passes_through() {
    let (backend, hits) = spawn_backend();
    let dir = temp_cache_dir("uncached");
    let proxy = next_addr();
    // 只配 404 可缓存；后端回 200 → 不缓存。
    spawn_cached_proxy(&proxy, &backend, zone(&dir), Some(valid(&[("404", "1m")])));

    let (r1, h1) = get(&proxy, "/api/c");
    assert!(r1.starts_with("HTTP/1.1 200 OK\r\n"));
    assert_eq!(h1, 1);
    let (_, h2) = get(&proxy, "/api/c");
    assert_eq!(h2, 2, "未配置的状态码不应缓存，每次都回源");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[test]
fn cache_key_includes_query_string() {
    let (backend, hits) = spawn_backend();
    let dir = temp_cache_dir("query");
    let proxy = next_addr();
    spawn_cached_proxy(&proxy, &backend, zone(&dir), None);

    let (_, h1) = get(&proxy, "/api/d?x=1");
    assert_eq!(h1, 1);
    let (_, h2) = get(&proxy, "/api/d?x=2");
    assert_eq!(h2, 2, "不同 query 应视为不同缓存键");
    let (_, h3) = get(&proxy, "/api/d?x=1");
    assert_eq!(h3, 1, "相同 query 应命中缓存");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[test]
fn post_is_not_cached() {
    let (backend, hits) = spawn_backend();
    let dir = temp_cache_dir("post");
    let proxy = next_addr();
    spawn_cached_proxy(&proxy, &backend, zone(&dir), None);

    let (_, h1) = post(&proxy, "/api/e");
    assert_eq!(h1, 1);
    let (_, h2) = post(&proxy, "/api/e");
    assert_eq!(h2, 2, "POST 不缓存，每次都回源");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

/// 极简 WebSocket 后端（accept 循环）：升级请求 → 回 101 + 推一帧；
/// 普通请求 → 复用 `respond_hit` 的 X-Hit 响应（验证升级未写缓存）。
fn handle_ws_backend_conn(mut s: TcpStream, hits: Arc<AtomicU64>) {
    let Some(head) = read_request_head(&mut s) else {
        return;
    };
    let is_upgrade = head
        .lines()
        .any(|l| l.eq_ignore_ascii_case("upgrade: websocket"));
    if !is_upgrade {
        // 非升级请求：按普通后端处理（回 X-Hit）。
        respond_hit(s, &head, hits);
        return;
    }
    hits.fetch_add(1, Ordering::SeqCst);
    s.write_all(
        b"HTTP/1.1 101 Switching Protocols\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\
          \r\n",
    )
    .unwrap();
    // 服务端帧（不掩码）："hi"（2 字节头 + 2 字节 payload）。
    s.write_all(&[0x81, 0x02, b'h', b'i']).unwrap();
    s.flush().unwrap();
}

#[test]
fn ws_upgrade_skips_cache() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend = listener.local_addr().unwrap().to_string();
    let hits = Arc::new(AtomicU64::new(0));
    let hits2 = hits.clone();
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(s) => handle_ws_backend_conn(s, hits2.clone()),
                Err(_) => break,
            }
        }
    });

    let dir = temp_cache_dir("ws");
    let proxy = next_addr();
    spawn_cached_proxy(&proxy, &backend, zone(&dir), None);

    // 1. 升级请求 → 101 透传（不写缓存）。
    let mut c = connect_with_retry(&proxy);
    c.write_all(
        b"GET /ws HTTP/1.1\r\n\
          Host: example.com\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Version: 13\r\n\
          \r\n",
    )
    .unwrap();
    let mut head = Vec::new();
    let mut tmp = [0u8; 1024];
    let deadline = Instant::now() + Duration::from_secs(5);
    while !head.windows(4).any(|w| w == b"\r\n\r\n") {
        if Instant::now() > deadline {
            panic!("读取 101 响应头超时");
        }
        match c.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => head.extend_from_slice(&tmp[..n]),
            Err(e) => panic!("读取失败: {e}"),
        }
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    assert!(
        head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
        "升级应返回 101: {head}"
    );

    // 2. 升级连接结束后，同 URI 的 GET 应回源（升级未写缓存）。
    drop(c);
    thread::sleep(Duration::from_millis(200));
    let (_, h2) = get(&proxy, "/ws");
    assert_eq!(h2, 2, "升级不应写缓存，GET 应回源（后端第 2 次）");
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}
