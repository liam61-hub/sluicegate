//! 集成测试：到上游的 HTTP/2（h2c prior knowledge，`proxy.http_version: 2`）。
//!
//! 覆盖：
//! - 请求/响应经 h2 转发（GET / POST 请求体 / HEAD）；
//! - 同一上游连接被复用，且并发请求在**一条** h2 连接上多路复用；
//! - `Upgrade: websocket` 在 h2 上游模式下明确回 502（RFC 8441 未支持）。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sluicegate::core::config::{
    Config, LocationConfig, ProxyConfig, ServerConfig, UpstreamConfig, UpstreamServer,
};

static PORT: AtomicU16 = AtomicU16::new(19400);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

/// h2 上游的观测点：建立的 TCP 连接数、收到的请求数。
#[derive(Default)]
struct UpstreamState {
    conns: AtomicUsize,
    requests: AtomicUsize,
}

/// 起一个只支持 h2c（prior knowledge）的上游，返回端口与观测点。
fn spawn_h2_upstream() -> (u16, Arc<UpstreamState>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let state = Arc::new(UpstreamState::default());
    let shared = Arc::clone(&state);

    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(2)
            .build()
            .unwrap();
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                shared.conns.fetch_add(1, Ordering::SeqCst);
                let state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let Ok(mut conn) = h2::server::handshake(socket).await else {
                        return;
                    };
                    while let Some(Ok((request, mut respond))) = conn.accept().await {
                        state.requests.fetch_add(1, Ordering::SeqCst);
                        tokio::spawn(async move {
                            let (parts, mut body) = request.into_parts();
                            let mut received = Vec::new();
                            while let Some(Ok(chunk)) = body.data().await {
                                received.extend_from_slice(&chunk);
                                let _ = body.flow_control().release_capacity(chunk.len());
                            }
                            let target = parts
                                .uri
                                .path_and_query()
                                .map(|p| p.to_string())
                                .unwrap_or_else(|| "/".to_string());
                            let payload = format!("h2:{}:{}", target, received.len());
                            let is_head = parts.method == http::Method::HEAD;
                            let response = http::Response::builder()
                                .status(200)
                                .header("x-upstream", "h2")
                                .header("content-length", payload.len())
                                .body(())
                                .unwrap();
                            let Ok(mut send) = respond.send_response(response, is_head) else {
                                return;
                            };
                            if !is_head {
                                let _ = send.send_data(Bytes::from(payload), true);
                            }
                        });
                    }
                });
            }
        });
    });

    (port, state)
}

fn spawn_proxy(addr: &str, upstream_addr: &str, http_version: u8) {
    let config = Config {
        worker_threads: Some(2),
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
                    http_version: Some(http_version),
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
                strategy: None,
                servers: vec![UpstreamServer {
                    addr: upstream_addr.to_string(),
                    weight: 1,
                    max_fails: 3,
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
            .unwrap();
        rt.block_on(sluicegate::core::event::run(config)).unwrap();
    });
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
                return s;
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

fn request_raw(addr: &str, raw: &[u8]) -> String {
    let mut s = connect_with_retry(addr);
    s.write_all(raw).unwrap();
    let mut buf = Vec::new();
    let _ = s.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

fn get(addr: &str, path: &str, extra: &str) -> String {
    request_raw(
        addr,
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{extra}Connection: close\r\n\r\n")
            .as_bytes(),
    )
}

fn body_of(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

#[test]
fn forwards_get_post_and_head_over_h2() {
    let (upstream_port, state) = spawn_h2_upstream();
    let addr = next_addr();
    spawn_proxy(&addr, &format!("127.0.0.1:{upstream_port}"), 2);

    let get_resp = get(&addr, "/hello?x=1", "");
    assert!(get_resp.starts_with("HTTP/1.1 200 "), "{get_resp}");
    assert!(get_resp.contains("x-upstream: h2"), "{get_resp}");
    assert_eq!(body_of(&get_resp), "h2:/hello?x=1:0");

    let post_body = vec![b'p'; 200_000];
    let mut raw = format!(
        "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        post_body.len()
    )
    .into_bytes();
    raw.extend_from_slice(&post_body);
    let post_resp = request_raw(&addr, &raw);
    assert!(
        post_resp.starts_with("HTTP/1.1 200 "),
        "{}",
        &post_resp[..200.min(post_resp.len())]
    );
    assert_eq!(
        body_of(&post_resp),
        "h2:/echo:200000",
        "大请求体必须按 h2 流控窗口完整送达"
    );

    // HEAD：上游不发送 body，网关回填 Content-Length。
    let head = request_raw(
        &addr,
        b"HEAD /head HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    assert!(
        head.contains("Content-Length: 10"),
        "期望 `h2:/head:0` 的长度: {head}"
    );
    assert!(body_of(&head).is_empty(), "HEAD 不得发送 body");

    assert_eq!(state.requests.load(Ordering::SeqCst), 3);
}

#[test]
fn reuses_one_h2_connection_for_sequential_and_concurrent_requests() {
    let (upstream_port, state) = spawn_h2_upstream();
    let addr = next_addr();
    spawn_proxy(&addr, &format!("127.0.0.1:{upstream_port}"), 2);

    // 预热：建立第一条（也是唯一一条）h2 连接。
    let warm = get(&addr, "/warm", "");
    assert!(warm.starts_with("HTTP/1.1 200 "), "{warm}");
    assert_eq!(state.conns.load(Ordering::SeqCst), 1);

    // 并发 8 个请求：都从池里拿到同一个连接的 `SendRequest` 克隆。
    let mut handles = Vec::new();
    for i in 0..8 {
        let addr = addr.clone();
        handles.push(thread::spawn(move || {
            let resp = get(&addr, &format!("/concurrent-{i}"), "");
            assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
            assert_eq!(body_of(&resp), format!("h2:/concurrent-{i}:0"));
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(
        state.conns.load(Ordering::SeqCst),
        1,
        "并发请求必须在同一条 h2 连接上多路复用"
    );
    assert_eq!(state.requests.load(Ordering::SeqCst), 9);
}

#[test]
fn rejects_websocket_upgrade_when_upstream_is_h2() {
    let (upstream_port, _state) = spawn_h2_upstream();
    let addr = next_addr();
    spawn_proxy(&addr, &format!("127.0.0.1:{upstream_port}"), 2);

    // 升级请求会被网关视为 keep-alive，不能等 EOF；读到首个响应包即断言。
    let raw = b"GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
    let mut s = connect_with_retry(&addr);
    s.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    s.write_all(raw).unwrap();
    let mut buf = [0u8; 1024];
    let n = s.read(&mut buf).unwrap_or(0);
    let resp = String::from_utf8_lossy(&buf[..n]).into_owned();
    assert!(
        resp.starts_with("HTTP/1.1 502 "),
        "h2 上游不支持 WebSocket 升级，应回 502: {resp}"
    );
}
