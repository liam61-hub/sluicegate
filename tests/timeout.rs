//! 集成测试：客户端侧超时与请求头大小上限（对标 nginx
//! `client_header_timeout` / `client_body_timeout` / `keepalive_timeout` /
//! `large_client_header_buffers`）。
//!
//! 这些闸门是「一条 TCP 拖死整个 worker」类攻击的唯一防线，故逐项验证：
//! - 请求头读到一半停住 → 408，且必须在上限时间内返回；
//! - 请求头累计超限 → 431；
//! - 声明了 body 却不发 → body 超时后连接被关闭；
//! - keep-alive 空闲超时 → 连接被关闭。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{Config, HttpConfig, LocationConfig, ServerConfig, StaticConfig};

mod common;
use common::unique_tmp_dir;

/// 端口起始值（避开其他测试文件的段位）。
static PORT: AtomicU16 = AtomicU16::new(18700);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn make_root() -> PathBuf {
    let root = unique_tmp_dir("timeout");
    std::fs::write(root.join("hello.txt"), b"Hello, sluicegate!").unwrap();
    root
}

/// 以给定 `http` 段配置启动一个静态文件 server。
fn spawn_server(root: &Path, addr: &str, http: HttpConfig) {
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
                ..Default::default()
            }],
        }],
        upstreams: HashMap::new(),
        http: Some(http),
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
            Ok(s) => {
                // 读超时宽松些：断言的是「服务端在上限内主动断开」，
                // 由测试侧读阻塞来判定，而不是等待服务端响应。
                s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                return s;
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

fn read_to_end_lossy(s: &mut TcpStream) -> String {
    let mut resp = Vec::new();
    let _ = s.read_to_end(&mut resp);
    String::from_utf8_lossy(&resp).into_owned()
}

#[test]
fn incomplete_header_gets_408_within_header_timeout() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        HttpConfig {
            client_header_timeout: Some("200ms".to_string()),
            ..Default::default()
        },
    );

    let mut s = connect_with_retry(&addr);
    // 故意只发半截请求头，然后停住（slowloris 的最小形态）。
    s.write_all(b"GET /hello.txt HTTP/1.1\r\nHost: local")
        .unwrap();

    let started = Instant::now();
    let resp = read_to_end_lossy(&mut s);
    assert!(
        resp.starts_with("HTTP/1.1 408 "),
        "请求头超时应回 408: {resp:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "408 必须由 header_timeout 触发，而不是等测试侧读超时"
    );
}

#[test]
fn oversized_header_gets_431() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        HttpConfig {
            client_header_size: Some("1k".to_string()),
            ..Default::default()
        },
    );

    let mut s = connect_with_retry(&addr);
    // 单个 4KB 头值即可越界：头部累计字节超限应回 431，而不是无限读入。
    let raw = format!(
        "GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nX-Big: {}\r\n\r\n",
        "a".repeat(4096)
    );
    let _ = s.write_all(raw.as_bytes());

    let resp = read_to_end_lossy(&mut s);
    assert!(
        resp.starts_with("HTTP/1.1 431 "),
        "请求头超限应回 431: {resp:?}"
    );
}

#[test]
fn body_stall_closes_connection() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        HttpConfig {
            client_body_timeout: Some("200ms".to_string()),
            ..Default::default()
        },
    );

    let mut s = connect_with_retry(&addr);
    // 声明 100 字节 body，只发 10 字节后停住。
    s.write_all(
        b"POST /hello.txt HTTP/1.1\r\nHost: localhost\r\nContent-Length: 100\r\n\r\n0123456789",
    )
    .unwrap();

    let started = Instant::now();
    let resp = read_to_end_lossy(&mut s);
    assert!(
        !resp.starts_with("HTTP/1.1 200 "),
        "body 未读齐不该返回 200: {resp:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "body 停滞应在 client_body_timeout 后被断开"
    );
}

#[test]
fn keepalive_idle_times_out() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        HttpConfig {
            keepalive_timeout: Some("200ms".to_string()),
            ..Default::default()
        },
    );

    let mut s = connect_with_retry(&addr);
    // 第一个请求正常走完并保持 keep-alive。
    s.write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut first = [0u8; 1024];
    let n = s.read(&mut first).expect("应能读到首个响应");
    let head = String::from_utf8_lossy(&first[..n]).into_owned();
    assert!(head.starts_with("HTTP/1.1 200 "), "首个响应异常: {head:?}");

    // 之后空闲不发请求：应在 keepalive_timeout 后被服务端关闭（读到 EOF）。
    let started = Instant::now();
    let mut buf = [0u8; 64];
    let mut total = 0usize;
    loop {
        match s.read(&mut buf) {
            Ok(0) => break, // EOF：服务端已关闭
            Ok(n) => {
                total += n;
                if total > 0 {
                    panic!(
                        "空闲期不应再收到数据: {:?}",
                        String::from_utf8_lossy(&buf[..n])
                    );
                }
            }
            Err(e) => panic!("读失败（预期是干净 EOF）: {e}"),
        }
    }
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "keep-alive 空闲必须在 keepalive_timeout 后断开"
    );
}
