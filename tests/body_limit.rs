//! 集成测试：请求体上限（`http.client_max_body_size`，对标 nginx）。
//!
//! 覆盖：
//! - 声明长度超限：直接 413，且不读取 body（连接关闭）。
//! - 分块编码超限：解码后按精确长度复查 → 413。
//! - 恰好等于上限：正常放行（不误杀边界值）。
//! - 显式 `0`：不限制。
//! - 未配置时取 nginx 缺省 1m。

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
static PORT: AtomicU16 = AtomicU16::new(18600);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn make_root() -> PathBuf {
    let root = unique_tmp_dir("bodylimit");
    std::fs::write(root.join("hello.txt"), b"Hello, sluicegate!").unwrap();
    root
}

/// 启动带 `client_max_body_size` 配置的 server；`None` 表示不写该字段（取缺省）。
fn spawn_server(root: &Path, addr: &str, limit: Option<&str>) {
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
        http: Some(HttpConfig {
            client_max_body_size: limit.map(|s| s.to_string()),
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
            Ok(s) => return s,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 发送原始请求并读回完整响应。
///
/// 413 路径下服务端不会读完 body 就关连接，写入可能触发 EPIPE、读取可能
/// 遇到 RST——两者都属预期，故忽略 I/O 错误只取已读到的字节。
fn exchange(addr: &str, raw: &[u8]) -> String {
    let mut s = connect_with_retry(addr);
    let _ = s.write_all(raw);
    let mut resp = Vec::new();
    let _ = s.read_to_end(&mut resp);
    String::from_utf8_lossy(&resp).into_owned()
}

#[test]
fn rejects_oversized_fixed_body_with_413() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr, Some("16"));

    // 声明 64 字节 > 上限 16：头部解析完即回 413，无需读 body。
    let raw = format!(
        "POST /hello.txt HTTP/1.1\r\nHost: localhost\r\nContent-Length: 64\r\nConnection: close\r\n\r\n{}",
        "x".repeat(64)
    );
    let resp = exchange(&addr, raw.as_bytes());

    assert!(
        resp.starts_with("HTTP/1.1 413 "),
        "超限请求应回 413: {resp}"
    );
    assert!(
        resp.contains("Payload Too Large"),
        "413 应带说明 body: {resp}"
    );
}

#[test]
fn rejects_oversized_chunked_body_with_413() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr, Some("16"));

    // 分块编码无 Content-Length 可预检：读完并解码后按精确长度复查。
    let chunk = "y".repeat(64);
    let raw = format!(
        "POST /hello.txt HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        chunk.len(),
        chunk
    );
    let resp = exchange(&addr, raw.as_bytes());

    assert!(
        resp.starts_with("HTTP/1.1 413 "),
        "分块超限应回 413: {resp}"
    );
}

#[test]
fn accepts_body_exactly_at_limit() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr, Some("16"));

    // 恰好等于上限：边界值不应误杀（GET 带 body 仍按静态文件正常响应）。
    let raw = "GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nContent-Length: 16\r\nConnection: close\r\n\r\n0123456789abcdef";
    let resp = exchange(&addr, raw.as_bytes());

    assert!(resp.starts_with("HTTP/1.1 200 "), "边界值应放行: {resp}");
    assert!(
        resp.ends_with("Hello, sluicegate!"),
        "应返回文件内容: {resp}"
    );
}

#[test]
fn zero_means_unlimited() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr, Some("0"));

    let body = "z".repeat(4096);
    let raw = format!(
        "GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let resp = exchange(&addr, raw.as_bytes());

    assert!(resp.starts_with("HTTP/1.1 200 "), "`0` 应不限制: {resp}");
}

#[test]
fn default_limit_is_one_megabyte() {
    let root = make_root();

    // 未配置 http 段：缺省 1m，1KB body 放行。
    let addr_ok = next_addr();
    spawn_server(&root, &addr_ok, None);
    let ok_body = "a".repeat(1024);
    let raw_ok = format!(
        "GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{ok_body}",
        ok_body.len()
    );
    let resp_ok = exchange(&addr_ok, raw_ok.as_bytes());
    assert!(
        resp_ok.starts_with("HTTP/1.1 200 "),
        "1KB body 在缺省上限内: {resp_ok}"
    );

    // 超过 1m：413。
    let addr_big = next_addr();
    spawn_server(&root, &addr_big, None);
    let big_len = 1024 * 1024 + 1;
    // 只发头部，声明长度已超限即可触发 413（避免真的传 1MB）。
    let raw_big = format!(
        "GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nContent-Length: {big_len}\r\nConnection: close\r\n\r\n"
    );
    let resp_big = exchange(&addr_big, raw_big.as_bytes());
    assert!(
        resp_big.starts_with("HTTP/1.1 413 "),
        "超过缺省 1m 应回 413: {resp_big}"
    );
}
