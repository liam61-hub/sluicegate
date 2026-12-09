//! 集成测试：走真实 TCP 连接验证 M1 静态文件服务端到端闭环。
//!
//! 覆盖：GET 返回文件内容与元数据头、404、HEAD 无 body、keep-alive 复用。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{Config, LocationConfig, ServerConfig, StaticConfig};

mod common;
use common::unique_tmp_dir;

/// 集成测试端口起始值；并行测试各自分配唯一端口，避免冲突。
static PORT: AtomicU16 = AtomicU16::new(18080);

fn next_addr() -> String {
    let port = PORT.fetch_add(1, Ordering::SeqCst);
    format!("127.0.0.1:{port}")
}

/// 创建测试静态根目录并写入文件，返回根路径。
/// hello.txt 内容：写入与 `Content-Length` 断言共用同一份字面量，
/// 改文案时不会让长度断言失配。
const HELLO_TXT: &str = "Hello, sluicegate!";

fn make_root() -> PathBuf {
    let root = unique_tmp_dir("it");
    std::fs::write(root.join("hello.txt"), HELLO_TXT).unwrap();
    root
}

/// 后台线程启动完整事件循环（block_on 永不返回，随测试进程退出而终止）。
fn spawn_server(root: &Path, addr: &str) {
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

/// 后台线程启动带自定义 locations 的 server（供 stub_status 等测试使用）。
fn spawn_server_with_locations(addr: &str, locations: Vec<LocationConfig>) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            server_name: None,
            tls: None,
            http2: false,
            locations,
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

/// 轮询连接直到 server 就绪或超时。
fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => return stream,
            Err(_) if Instant::now() < deadline => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => panic!("无法连接测试 server: {e}"),
        }
    }
}

/// 发送原始请求并读取全部响应（连接会由服务端按 Connection: close 关闭）。
fn request_raw(stream: &mut TcpStream, raw: &[u8]) -> String {
    stream.write_all(raw).expect("发送请求失败");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("读取响应失败");
    resp
}

#[test]
fn serves_static_file_with_metadata() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr);
    let mut stream = connect_with_retry(&addr);

    let resp = request_raw(
        &mut stream,
        b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );

    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp}");
    assert!(
        resp.contains("Content-Type: text/plain; charset=utf-8\r\n"),
        "MIME: {resp}"
    );
    assert!(resp.contains("ETag: "), "ETag: {resp}");
    assert!(resp.contains("Last-Modified: "), "Last-Modified: {resp}");
    assert!(
        resp.contains(&format!("Content-Length: {}\r\n", HELLO_TXT.len())),
        "长度: {resp}"
    );
    assert!(resp.ends_with(HELLO_TXT), "body: {resp}");
}

#[test]
fn returns_404_for_missing_file() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr);
    let mut stream = connect_with_retry(&addr);

    let resp = request_raw(
        &mut stream,
        b"GET /nope.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(
        resp.starts_with("HTTP/1.1 404 Not Found\r\n"),
        "状态行: {resp}"
    );
}

#[test]
fn head_omits_body() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr);
    let mut stream = connect_with_retry(&addr);

    let resp = request_raw(
        &mut stream,
        b"HEAD /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp}");
    assert!(
        resp.contains(&format!("Content-Length: {}\r\n", HELLO_TXT.len())),
        "长度头: {resp}"
    );
    assert!(resp.ends_with("\r\n\r\n"), "HEAD 不应含 body: {resp}");
}

#[test]
fn serves_two_requests_over_keepalive() {
    let root = make_root();
    let addr = next_addr();
    spawn_server(&root, &addr);
    let mut stream = connect_with_retry(&addr);

    let raw = b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n\
                GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let resp = request_raw(&mut stream, raw);

    assert!(
        resp.contains("Connection: keep-alive\r\n"),
        "首个响应应保持连接: {resp}"
    );
    assert_eq!(
        resp.matches("HTTP/1.1 200 OK\r\n").count(),
        2,
        "应有两个响应: {resp}"
    );
    assert!(
        resp.matches("Hello, sluicegate!").count() == 2,
        "应有两个 body: {resp}"
    );
}

/// 构造带 `/status` stub_status location 的配置并启动 server。
fn spawn_stub_status_server(addr: &str) {
    let loc_root = LocationConfig {
        path: "/".to_string(),
        static_config: None,
        proxy: None,
        return_directive: None,
        rewrite: vec![],
        limit_req: None,
        limit_conn: None,
        stub_status: false,
        ..Default::default()
    };
    let loc_status = LocationConfig {
        path: "/status".to_string(),
        static_config: None,
        proxy: None,
        return_directive: None,
        rewrite: vec![],
        limit_req: None,
        limit_conn: None,
        stub_status: true,
        ..Default::default()
    };
    spawn_server_with_locations(addr, vec![loc_root, loc_status]);
}

/// 提取 stub_status 响应 body 第三行（accepts/handled/requests）的三个计数。
fn metrics_line3(resp: &str) -> (u64, u64, u64) {
    let body = resp
        .split("\r\n\r\n")
        .nth(1)
        .expect("响应应含 body（头尾分隔）");
    let mut it = body
        .lines()
        .nth(2)
        .expect("响应应有第三行")
        .split_whitespace();
    (
        it.next().unwrap().parse().expect("accepts 应为数字"),
        it.next().unwrap().parse().expect("handled 应为数字"),
        it.next().unwrap().parse().expect("requests 应为数字"),
    )
}

#[test]
fn stub_status_reports_metrics() {
    let addr = next_addr();
    spawn_stub_status_server(&addr);

    // 第一次请求：本连接已被 accept 且拿到处理名额（accepted=handled=1），
    // 但 response 渲染发生在 record_request 之前，故 requests 仍为 0。
    let mut stream = connect_with_retry(&addr);
    let resp1 = request_raw(
        &mut stream,
        b"GET /status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp1.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp1}");
    assert!(
        resp1.contains("Active connections: "),
        "活跃连接行: {resp1}"
    );
    assert!(
        resp1.contains("server accepts handled requests\n"),
        "计数头: {resp1}"
    );
    assert!(
        resp1.contains("Reading: 0 Writing: 0 Waiting: 1\n"),
        "瞬时读/写/等待（本连接空闲等待）: {resp1}"
    );
    assert!(
        resp1.contains("Status: 2xx=0 3xx=0 4xx=0 5xx=0\n"),
        "首次请求尚无历史计数: {resp1}"
    );
    let (a1, h1, r1) = metrics_line3(&resp1);
    assert_eq!(h1, 1, "第二列是连接数，本连接已处理: {resp1}");
    assert_eq!(r1, 0, "首次请求渲染时请求数尚未计入: {resp1}");
    assert_eq!(a1, h1, "无被限流拒收时 accepts 应等于 handled: {resp1}");

    // 第二个连接再请求一次：此前已处理 1 个请求。
    let mut stream2 = connect_with_retry(&addr);
    let resp2 = request_raw(
        &mut stream2,
        b"GET /status HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    let (a2, h2, r2) = metrics_line3(&resp2);
    assert!(a2 >= a1, "accepted 单调不减: {resp2}");
    assert_eq!(h2, 2, "第二个响应渲染时已处理 2 条连接: {resp2}");
    assert_eq!(r2, 1, "第三列才是请求数，此前已计入首个请求: {resp2}");
    assert!(resp2.contains("Status: 2xx=1"), "状态码分布: {resp2}");
}
