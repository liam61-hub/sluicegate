//! 集成测试：HTTP/2（h2 over TLS，ALPN 协商）。
//!
//! 覆盖：
//! - ALPN 协商为 `h2` 后静态文件端到端（200 / body / 元数据头）。
//! - 单连接并发多路复用（多个 stream 并行处理）。
//! - HEAD 请求只回头不回体（end_stream 提前）。
//! - 大文件分块发送完整（send_file_h2 逐块路径）。
//! - 客户端不 offer h2 时回退 HTTP/1.x（ALPN 兜底）。
//! - 响应头剔除 h2 协议禁止的逐跳头（Connection / Transfer-Encoding 等）。

use std::collections::HashMap;
use std::net::TcpStream as StdTcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sluicegate::core::config::{
    Config, HttpConfig, LocationConfig, ProxyCacheConfig, ProxyConfig, ServerConfig, StaticConfig,
    TlsConfig, UpstreamConfig, UpstreamServer,
};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsConnector;

mod common;
use common::unique_tmp_dir;

/// HTTP/2 集成测试端口起始值（避免与其他测试冲突）。
static PORT: AtomicU16 = AtomicU16::new(18400);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

/// 生成自签名证书并写入 PEM 文件，返回 `(cert_path, key_path)`。
fn make_cert_files() -> (String, String) {
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();

    let dir = unique_tmp_dir("cert");

    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key_pair.serialize_pem()).unwrap();
    (
        cert_path.to_string_lossy().into_owned(),
        key_path.to_string_lossy().into_owned(),
    )
}

/// 创建测试静态根目录：小文本文件 + 64KB 二进制大文件。
fn make_root() -> PathBuf {
    let root = unique_tmp_dir("root");
    std::fs::write(root.join("hello.txt"), b"Hello, HTTP/2 sluicegate!").unwrap();
    std::fs::write(root.join("large.bin"), vec![0xAB; 64 * 1024]).unwrap();
    root
}

/// 后台线程启动带 TLS 的事件循环。
fn spawn_h2_server(root: &Path, addr: &str, cert: &str, key: &str) {
    spawn_h2_server_with(root, addr, cert, key, vec![]);
}

/// 同上，但可配置根 location 的 `try_files`（h2 与 HTTP/1.1 共用
/// `process_request`，这里用于验证 h2 上的内部跳转行为一致）。
fn spawn_h2_server_with(root: &Path, addr: &str, cert: &str, key: &str, try_files: Vec<&str>) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            server_name: None,
            tls: Some(TlsConfig {
                cert: cert.to_string(),
                key: key.to_string(),
            }),
            http2: true,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec![],
                    autoindex: false,
                    ..Default::default()
                }),
                proxy: None,
                return_directive: None,
                rewrite: vec![],
                limit_req: None,
                limit_conn: None,
                stub_status: false,
                try_files: try_files.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            }],
        }],
        upstreams: HashMap::new(),
        http: None,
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

/// 等待 TCP 端口就绪（同步探测，供测试主线程使用）。
fn wait_ready(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match StdTcpStream::connect(addr) {
            Ok(_) => return,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 建立 ALPN 仅 offer `h2` 的 rustls 客户端并完成 h2 握手，返回 SendRequest。
async fn h2_connect(addr: &str, cert_pem: &str) -> h2::client::SendRequest<Bytes> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .next()
        .expect("应解析出证书");
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der).unwrap();

    let mut config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"h2".to_vec()];

    let connector = TlsConnector::from(Arc::new(config));
    let tcp = TcpStream::connect(addr).await.unwrap();
    let tls = connector
        .connect("localhost".try_into().unwrap(), tcp)
        .await
        .expect("TLS 握手失败");

    let (client, conn) = h2::client::handshake(tls).await.expect("h2 握手失败");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

/// 发起 GET 并收集完整响应，返回 `(status, headers, body)`。
async fn h2_get(
    client: &mut h2::client::SendRequest<Bytes>,
    path: &str,
) -> (u16, http::HeaderMap, Vec<u8>) {
    let request = http::Request::builder()
        .method("GET")
        .uri(path)
        .body(())
        .unwrap();
    let (resp, _send) = client.send_request(request, true).expect("发送请求失败");
    let resp = resp.await.expect("等待响应失败");
    let (parts, mut body) = resp.into_parts();
    let mut data = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.expect("读取 body 失败");
        data.extend_from_slice(&chunk);
        // 释放 flow-control 窗口：不释放会耗尽窗口导致服务端阻塞发送。
        let _ = body.flow_control().release_capacity(chunk.len());
    }
    (parts.status.as_u16(), parts.headers, data)
}

#[test]
fn h2_alpn_serves_static_file() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_server(&root, &addr, &cert, &key);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;
        let (status, headers, body) = h2_get(&mut client, "/hello.txt").await;

        assert_eq!(status, 200, "h2 请求应返回 200");
        assert_eq!(body, b"Hello, HTTP/2 sluicegate!", "静态文件 body");
        assert_eq!(
            headers.get("content-type").unwrap(),
            "text/plain; charset=utf-8",
            "MIME 映射"
        );
        assert!(
            headers.get("etag").is_some() && headers.get("last-modified").is_some(),
            "应带 ETag / Last-Modified"
        );
        // h2 协议禁止的逐跳头必须被剔除。
        for hop in ["connection", "keep-alive", "transfer-encoding", "upgrade"] {
            assert!(
                headers.get(hop).is_none(),
                "h2 响应不应含逐跳头 {hop}: {headers:?}"
            );
        }
    });
}

#[test]
fn h2_multiplexes_concurrent_streams() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_server(&root, &addr, &cert, &key);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;

        // 单连接上先一次性发出 6 个并发流，再逐个收响应（多路复用核心语义）。
        let mut pending = Vec::new();
        for _ in 0..6 {
            let request = http::Request::builder()
                .method("GET")
                .uri("/hello.txt")
                .body(())
                .unwrap();
            let (resp, _send) = client.send_request(request, true).unwrap();
            pending.push(resp);
        }

        for resp in pending {
            let resp = resp.await.unwrap();
            let (parts, mut body) = resp.into_parts();
            assert_eq!(parts.status.as_u16(), 200);
            let mut data = Vec::new();
            while let Some(chunk) = body.data().await {
                let chunk = chunk.unwrap();
                data.extend_from_slice(&chunk);
                let _ = body.flow_control().release_capacity(chunk.len());
            }
            assert_eq!(data, b"Hello, HTTP/2 sluicegate!", "并发流 body");
        }
    });
}

#[test]
fn h2_head_request_returns_headers_only() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_server(&root, &addr, &cert, &key);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;

        let request = http::Request::builder()
            .method("HEAD")
            .uri("/hello.txt")
            .body(())
            .unwrap();
        let (resp, _send) = client.send_request(request, true).unwrap();
        let resp = resp.await.unwrap();
        let (parts, mut body) = resp.into_parts();

        assert_eq!(parts.status.as_u16(), 200);
        // 长度由同一份字面量推导，改文案后不会再次失配。
        let expected_len = "Hello, HTTP/2 sluicegate!".len().to_string();
        assert_eq!(
            parts
                .headers
                .get("content-length")
                .unwrap()
                .to_str()
                .unwrap(),
            expected_len.as_str(),
            "HEAD 应带 content-length（hello.txt 长度）"
        );
        // end_stream=true：服务端应直接关闭 stream，无任何 body 帧。
        assert!(body.data().await.is_none(), "HEAD 请求不应返回 body 数据");
    });
}

#[test]
fn h2_try_files_fallback_keeps_query_string() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    // h2 与 HTTP/1.1 共用 process_request，内部跳转语义必须一致。
    spawn_h2_server_with(&root, &addr, &cert, &key, vec!["$uri", "/hello.txt"]);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;
        // `:path` 带查询串，且首候选不存在 → 兜底跳到 /hello.txt。
        let (status, _, body) = h2_get(&mut client, "/deep/route?x=1").await;
        assert_eq!(status, 200, "h2 try_files 兜底应 200");
        assert_eq!(body, b"Hello, HTTP/2 sluicegate!");

        // 候选直接命中时不跳转，查询串不影响命中。
        let (status, _, body) = h2_get(&mut client, "/hello.txt?y=2").await;
        assert_eq!(status, 200);
        assert_eq!(body, b"Hello, HTTP/2 sluicegate!");
    });
}

#[test]
fn h2_large_file_streams_correctly() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_server(&root, &addr, &cert, &key);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;
        let (status, _, body) = h2_get(&mut client, "/large.bin").await;

        assert_eq!(status, 200);
        assert_eq!(body.len(), 64 * 1024, "大文件应完整返回");
        assert!(body.iter().all(|&b| b == 0xAB), "大文件内容应逐字节一致");
    });
}

#[test]
fn h2_falls_back_to_http1_without_alpn() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_server(&root, &addr, &cert, &key);
    wait_ready(&addr);

    // 客户端不 offer h2（ALPN 列表仅 http/1.1），服务端应回退 HTTP/1.x。
    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der).unwrap();
    let mut config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(Arc::new(config), server_name).unwrap();
    let tcp = StdTcpStream::connect(&addr).unwrap();
    tcp.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut stream = rustls::StreamOwned::new(conn, tcp);

    use std::io::{Read, Write};
    stream
        .write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();

    assert!(
        resp.starts_with("HTTP/1.1 200 OK\r\n"),
        "未 offer h2 时应回退 HTTP/1.1: {resp}"
    );
    assert!(resp.ends_with("Hello, HTTP/2 sluicegate!"), "body: {resp}");
}
// ---------------------------------------------------------------------------
// h2 下的反向代理 / cache / 请求体上限
//
// M5 起步只覆盖了静态文件路径，这里补上 h2 与反代管线（含 proxy_cache 与
// 请求体上限）的组合，确保 `process_request` 共用后在两条连接层语义一致。
// ---------------------------------------------------------------------------

/// 在字节切片中查找子串，返回起始索引。
fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 极简后端：计数 +1，回 `X-Hit: <n>`；有 body 则回显 body，否则回 `hit-<n>`。
fn handle_proxy_backend(mut s: StdTcpStream, hits: Arc<AtomicU64>) {
    use std::io::{Read, Write};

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

    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let cl = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + cl {
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }

    let received = buf[body_start..body_start + cl].to_vec();
    let n = hits.fetch_add(1, Ordering::SeqCst) + 1;
    let payload = if received.is_empty() {
        format!("hit-{n}").into_bytes()
    } else {
        received
    };

    // 回显网关写入的 `X-Forwarded-Proto`，供 TLS 路径断言（h2 必然是 https）。
    let proto = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("x-forwarded-proto"))
        .and_then(|l| l.split_once(':').map(|(_, v)| v.trim().to_string()))
        .unwrap_or_default();

    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Hit: {n}\r\nX-Proto: {proto}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = s.write_all(resp.as_bytes());
    let _ = s.write_all(&payload);
}

/// 启动计数后端，返回 `(监听地址, 请求计数)`。
fn spawn_proxy_backend() -> (String, Arc<AtomicU64>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let hits = Arc::new(AtomicU64::new(0));
    let hits2 = Arc::clone(&hits);
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(s) => handle_proxy_backend(s, Arc::clone(&hits2)),
                Err(_) => break,
            }
        }
    });
    (addr, hits)
}

/// 启动走反代（h2 over TLS）的事件循环；`cache`/`limit` 为空表示不配置。
fn spawn_h2_proxy(
    addr: &str,
    cert: &str,
    key: &str,
    backend: &str,
    cache: Option<ProxyCacheConfig>,
    limit: Option<&str>,
) {
    let zone_name = cache.as_ref().map(|c| c.name.clone());
    let http = (cache.is_some() || limit.is_some()).then(|| HttpConfig {
        proxy_cache: cache.into_iter().collect(),
        client_max_body_size: limit.map(|s| s.to_string()),
        ..Default::default()
    });

    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            server_name: None,
            tls: Some(TlsConfig {
                cert: cert.to_string(),
                key: key.to_string(),
            }),
            http2: true,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: None,
                proxy: Some(ProxyConfig {
                    upstream: "backend".to_string(),
                    cache: zone_name,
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
        http,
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

/// 发起 h2 POST 并收集完整响应，返回 `(status, headers, body)`。
async fn h2_post(
    client: &mut h2::client::SendRequest<Bytes>,
    path: &str,
    payload: &[u8],
) -> (u16, http::HeaderMap, Vec<u8>) {
    let request = http::Request::builder()
        .method("POST")
        .uri(path)
        .body(())
        .unwrap();
    let (resp, mut send) = client.send_request(request, false).expect("发送请求失败");
    send.send_data(Bytes::copy_from_slice(payload), true)
        .expect("发送 body 失败");

    let resp = resp.await.expect("等待响应失败");
    let (parts, mut body) = resp.into_parts();
    let mut data = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk.expect("读取 body 失败");
        data.extend_from_slice(&chunk);
        let _ = body.flow_control().release_capacity(chunk.len());
    }
    (parts.status.as_u16(), parts.headers, data)
}

/// 缓存目录（每次唯一，避免测试间串味）。
fn temp_cache_dir(tag: &str) -> String {
    let dir = std::env::temp_dir().join(format!("ngrs-h2-cache-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir.to_string_lossy().into_owned()
}

#[test]
fn h2_proxies_post_body_to_upstream() {
    let (backend, hits) = spawn_proxy_backend();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_proxy(&addr, &cert, &key, &backend, None, None);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;
        let (status, headers, body) = h2_post(&mut client, "/api/echo", b"payload-123").await;

        assert_eq!(status, 200, "h2 反代应返回 200");
        assert_eq!(body, b"payload-123", "请求体应完整转发到上游并回显");
        assert_eq!(
            headers.get("x-hit").unwrap(),
            "1",
            "上游响应头应透传（逐跳头以外）"
        );
        // h2 只在 TLS 上提供，故上游必须看到 https（否则后端生成的绝对
        // 跳转 / Secure cookie 判定都会错）。
        assert_eq!(
            headers.get("x-proto").map(|v| v.to_str().unwrap()),
            Some("https"),
            "TLS 连接应上报 X-Forwarded-Proto: https"
        );
    });
    assert_eq!(hits.load(Ordering::SeqCst), 1, "后端应收到一次请求");
}

#[test]
fn h2_proxy_cache_hit_skips_upstream() {
    let (backend, hits) = spawn_proxy_backend();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    let dir = temp_cache_dir("hit");
    spawn_h2_proxy(
        &addr,
        &cert,
        &key,
        &backend,
        Some(ProxyCacheConfig {
            name: "z".to_string(),
            path: dir,
            max_size: None,
            inactive: None,
        }),
        None,
    );
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;

        let (s1, h1, b1) = h2_get(&mut client, "/api/cached").await;
        assert_eq!(s1, 200);
        assert_eq!(h1.get("x-hit").unwrap(), "1", "首次应回源");
        assert_eq!(b1, b"hit-1");

        // 第二次：命中缓存，不再回源（X-Hit 仍为 1）。
        let (s2, h2h, b2) = h2_get(&mut client, "/api/cached").await;
        assert_eq!(s2, 200);
        assert_eq!(h2h.get("x-hit").unwrap(), "1", "第二次应命中缓存");
        assert_eq!(b2, b"hit-1", "缓存 body 应一致");
    });
    assert_eq!(
        hits.load(Ordering::SeqCst),
        1,
        "命中缓存后后端不应再收到请求"
    );
}

#[test]
fn h2_oversized_body_rejected_with_413() {
    let (backend, hits) = spawn_proxy_backend();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    // 上限 16 字节；不设 content-length（h2 无该头也能发 body），
    // 走「边收边判」的流式拦截路径。
    spawn_h2_proxy(&addr, &cert, &key, &backend, None, Some("16"));
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;
        let (status, _, body) = h2_post(&mut client, "/api/big", &[b'x'; 64]).await;

        assert_eq!(status, 413, "超过 client_max_body_size 应回 413");
        assert!(
            String::from_utf8_lossy(&body).contains("Payload Too Large"),
            "413 应带说明 body"
        );
    });
    assert_eq!(hits.load(Ordering::SeqCst), 0, "超限请求不应转发到上游");
}
// ---------------------------------------------------------------------------
// RFC 8441：WebSocket over HTTP/2（扩展 CONNECT）
// ---------------------------------------------------------------------------

/// 后端握手观测结果：是否收到 `Upgrade: websocket` / `Sec-WebSocket-Key`。
struct WsHandshake {
    upgrade: std::sync::atomic::AtomicBool,
    key: std::sync::atomic::AtomicBool,
}

/// 启动 WebSocket 回显后端：校验升级头后回 101，随后原样回显字节。
fn spawn_ws_echo_backend() -> (String, Arc<WsHandshake>) {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let observed = Arc::new(WsHandshake {
        upgrade: std::sync::atomic::AtomicBool::new(false),
        key: std::sync::atomic::AtomicBool::new(false),
    });
    let observed2 = Arc::clone(&observed);

    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let observed = Arc::clone(&observed2);
            thread::spawn(move || {
                let _ = s.set_read_timeout(Some(Duration::from_secs(5)));

                // 读请求头。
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
                let head = String::from_utf8_lossy(&buf[..header_end]).to_ascii_lowercase();
                if head.contains("upgrade: websocket") {
                    observed.upgrade.store(true, Ordering::SeqCst);
                }
                if head.contains("sec-websocket-key:") {
                    observed.key.store(true, Ordering::SeqCst);
                }

                // 回 101（h2 网关会转成 200，头内容对测试无影响）。
                let resp = "HTTP/1.1 101 Switching Protocols\r\n\
                            Upgrade: websocket\r\n\
                            Connection: Upgrade\r\n\
                            Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";
                if s.write_all(resp.as_bytes()).is_err() {
                    return;
                }

                // 头部之后可能已有首批字节，先回显。
                let rest = buf[header_end + 4..].to_vec();
                if !rest.is_empty() && s.write_all(&rest).is_err() {
                    return;
                }

                // 之后原样回显（隧道是字节级的，不做帧解析）。
                let mut tmp = [0u8; 4096];
                loop {
                    match s.read(&mut tmp) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            if s.write_all(&tmp[..n]).is_err() {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });

    (addr, observed)
}

/// 从 h2 响应体读到恰好 `n` 字节（回声可能被拆成多帧）。
async fn h2_read_exact(body: &mut h2::RecvStream, n: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
        match body.data().await {
            Some(Ok(chunk)) => {
                let _ = body.flow_control().release_capacity(chunk.len());
                out.extend_from_slice(&chunk);
            }
            Some(Err(_)) => break,
            None => break,
        }
    }
    out
}

#[test]
fn h2_extended_connect_tunnels_websocket() {
    let (backend, observed) = spawn_ws_echo_backend();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_proxy(&addr, &cert, &key, &backend, None, None);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;

        // RFC 8441 扩展 CONNECT：CONNECT + `:protocol: websocket`。
        let request = http::Request::builder()
            .method(http::Method::CONNECT)
            .uri("https://localhost/ws")
            .extension(h2::ext::Protocol::from_static("websocket"))
            .body(())
            .unwrap();
        let (resp, mut send) = client
            .send_request(request, false)
            .expect("发送 CONNECT 失败");
        let resp = resp.await.expect("等待扩展 CONNECT 响应失败");

        assert_eq!(
            resp.status().as_u16(),
            200,
            "扩展 CONNECT 成功应为 200（RFC 8441）"
        );
        assert!(
            resp.headers().get("content-length").is_none(),
            "隧道响应不应带 content-length"
        );
        let (_parts, mut body) = resp.into_parts();

        // 上行 → 后端回显 → 下行。
        send.send_data(Bytes::from_static(b"hello-ws"), false)
            .unwrap();
        let echoed = h2_read_exact(&mut body, 8).await;
        assert_eq!(echoed, b"hello-ws", "首个消息应完整回显");

        send.send_data(Bytes::from_static(b"second"), false)
            .unwrap();
        let echoed = h2_read_exact(&mut body, 6).await;
        assert_eq!(echoed, b"second", "同一隧道上第二个消息应回显");

        // 结束上行，隧道随之收尾。
        let _ = send.send_data(Bytes::new(), true);
    });

    assert!(
        observed.upgrade.load(Ordering::SeqCst),
        "网关应把扩展 CONNECT 还原为 HTTP/1.1 升级请求（Upgrade: websocket）"
    );
    assert!(
        observed.key.load(Ordering::SeqCst),
        "网关应为上游补齐 Sec-WebSocket-Key"
    );
}

#[test]
fn h2_websocket_over_plain_route_still_works() {
    // 非 WebSocket 的路由回归：普通 h2 GET 不受扩展 CONNECT 改动影响。
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_h2_server(&root, &addr, &cert, &key);
    wait_ready(&addr);

    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut client = h2_connect(&addr, &cert_pem).await;
        let (status, _, body) = h2_get(&mut client, "/hello.txt").await;
        assert_eq!(status, 200);
        assert_eq!(body, b"Hello, HTTP/2 sluicegate!");
    });
}
