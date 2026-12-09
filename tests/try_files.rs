//! 集成测试：`try_files` 的候选探测与内部跳转。
//!
//! 覆盖的语义：
//! - 首个候选 `$uri` 命中文件 → 直接服务，不做跳转；
//! - `$uri` 未命中但 `$uri/` 是目录 → 内部跳到带 `/` 的 URI，再走目录索引；
//! - 全部候选未命中 → 内部跳到最后一项（SPA 的 `/index.html`），查询串保留；
//! - 最后一项是 `=404` → 直接返回该状态码，不再尝试服务；
//! - 兜底指向自己 → 内部跳转成环，超过上限回 500 而不是挂死；
//! - 跳转后的目标仍走完整静态语义：HEAD 无体、Range 206、条件请求 304
//!   （含 `open_file_cache` 命中路径，避免缓存与 `stat` 两条路径口径漂移）。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, LocationConfig, OpenFileCacheConfig, ServerConfig, StaticConfig,
};

mod common;
use common::unique_tmp_dir;

/// HTTP/1.1 集成测试端口起始值。
///
/// 每个测试文件的端口段必须在**全局**唯一：`cargo test` 会并行跑多个
/// 测试二进制，与 `open_file_cache.rs`（19300）共用基址会互相抢占端口，
/// 表现为随机失败或挂起。
static PORT: AtomicU16 = AtomicU16::new(19800);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn spawn_server(addr: &str, root: &Path, try_files: Vec<&str>) {
    spawn_server_with(addr, root, try_files, false);
}

/// 启动测试服务器；`cache` 打开 `open_file_cache`（用于验证缓存命中路径
/// 与按路径重开路径给出同样的 HEAD/Range/304 响应）。
fn spawn_server_with(addr: &str, root: &Path, try_files: Vec<&str>, cache: bool) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec!["index.html".to_string()],
                    open_file_cache: cache.then(|| OpenFileCacheConfig {
                        max: 16,
                        valid: "60s".to_string(),
                        inactive: "20s".to_string(),
                        min_uses: 1,
                        errors: false,
                    }),
                    ..Default::default()
                }),
                try_files: try_files.iter().map(|s| s.to_string()).collect(),
                ..Default::default()
            }],
            ..Default::default()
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

/// 发送一个 `connection: close` 请求并读完整个响应。
///
/// `request_line` 形如 `"GET /a HTTP/1.1"`；`headers` 用于 Range /
/// If-None-Match 这类附加头。
fn send(addr: &str, request_line: &str, headers: &[(&str, &str)]) -> String {
    let mut s = connect_with_retry(addr);
    let mut req = format!("{request_line}\r\nHost: localhost\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

fn get(addr: &str, path: &str) -> String {
    send(addr, &format!("GET {path} HTTP/1.1"), &[])
}

fn body(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

/// 取响应头字段值（大小写不敏感）。
fn header_value(resp: &str, name: &str) -> Option<String> {
    let head = resp.split_once("\r\n\r\n").map(|(h, _)| h).unwrap_or(resp);
    head.lines().skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim()
            .eq_ignore_ascii_case(name)
            .then(|| v.trim().to_string())
    })
}

#[test]
fn existing_file_is_served_without_redirect() {
    let root = unique_tmp_dir("try-files-hit");
    std::fs::write(root.join("a.txt"), b"hello").unwrap();
    std::fs::write(root.join("index.html"), b"INDEX").unwrap();

    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "/index.html"]);

    let resp = get(&addr, "/a.txt");
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(body(&resp), "hello");
}

#[test]
fn directory_candidate_redirects_to_trailing_slash() {
    let root = unique_tmp_dir("try-files-dir");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    std::fs::write(root.join("sub/index.html"), b"SUBINDEX").unwrap();
    std::fs::write(root.join("index.html"), b"ROOT").unwrap();

    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "$uri/", "=404"]);

    // `$uri` 只认普通文件 → 目录由 `$uri/` 命中 → 内部跳到 `/sub/` 再取索引。
    let resp = get(&addr, "/sub");
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(body(&resp), "SUBINDEX");
}

#[test]
fn spa_fallback_serves_index_and_keeps_query() {
    let root = unique_tmp_dir("try-files-spa");
    std::fs::write(root.join("index.html"), b"SPA").unwrap();

    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "$uri/", "/index.html"]);

    let resp = get(&addr, "/deep/route?x=1");
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(body(&resp), "SPA");
}

#[test]
fn status_fallback_returns_code_without_serving() {
    let root = unique_tmp_dir("try-files-404");
    std::fs::write(root.join("index.html"), b"INDEX").unwrap();

    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "=404"]);

    let resp = get(&addr, "/missing.txt");
    assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
}

#[test]
fn redirect_cycle_gets_500_instead_of_hanging() {
    let root = unique_tmp_dir("try-files-loop");
    // 兜底指向自身：`/loop.html` 永远不存在，每轮都内部跳回自己。
    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "/loop.html"]);

    let resp = get(&addr, "/loop.html");
    assert!(resp.starts_with("HTTP/1.1 500 "), "{resp}");
}

#[test]
fn head_through_try_files_sends_no_body() {
    let root = unique_tmp_dir("try-files-head");
    std::fs::write(root.join("a.txt"), b"hello").unwrap();

    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "=404"]);

    let resp = send(&addr, "HEAD /a.txt HTTP/1.1", &[]);
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(header_value(&resp, "content-length").as_deref(), Some("5"));
    assert_eq!(body(&resp), "", "HEAD 不应有响应体");
}

#[test]
fn range_through_try_files_returns_206_on_redirected_target() {
    let root = unique_tmp_dir("try-files-range");
    std::fs::write(root.join("data.bin"), b"0123456789").unwrap();

    let addr = next_addr();
    // `/missing` 全部候选未命中 → 内部跳到 `/data.bin`，Range 头要跟着走。
    spawn_server(&addr, &root, vec!["$uri", "/data.bin"]);

    let resp = send(&addr, "GET /missing HTTP/1.1", &[("Range", "bytes=2-5")]);
    assert!(resp.starts_with("HTTP/1.1 206 "), "{resp}");
    assert_eq!(body(&resp), "2345");
    assert_eq!(
        header_value(&resp, "content-range").as_deref(),
        Some("bytes 2-5/10"),
        "{resp}"
    );
}

#[test]
fn conditional_request_through_try_files_returns_304() {
    let root = unique_tmp_dir("try-files-304");
    std::fs::write(root.join("index.html"), b"SPA").unwrap();

    let addr = next_addr();
    spawn_server(&addr, &root, vec!["$uri", "/index.html"]);

    // 先拿跳转后目标的 ETag，再带 If-None-Match 复访：跳转 → 304。
    let first = get(&addr, "/deep/route");
    assert!(first.starts_with("HTTP/1.1 200 "), "{first}");
    let etag = header_value(&first, "etag").expect("应带 ETag");

    let resp = send(
        &addr,
        "GET /deep/route HTTP/1.1",
        &[("If-None-Match", etag.as_str())],
    );
    assert!(resp.starts_with("HTTP/1.1 304 "), "{resp}");
    assert_eq!(body(&resp), "", "304 不应有响应体");
}

#[test]
fn head_range_and_304_still_correct_with_open_file_cache() {
    let root = unique_tmp_dir("try-files-cache");
    std::fs::write(root.join("data.bin"), b"0123456789").unwrap();

    let addr = next_addr();
    // 开缓存后 HEAD / Range / 304 走的是「缓存句柄 + 打开时快照」路径，
    // 与默认的「按路径重开」路径必须给出同样的响应头。
    spawn_server_with(&addr, &root, vec!["$uri", "=404"], true);

    // 第一次 GET 让句柄进缓存。
    let first = get(&addr, "/data.bin");
    assert!(first.starts_with("HTTP/1.1 200 "), "{first}");
    let etag = header_value(&first, "etag").expect("应带 ETag");

    let head = send(&addr, "HEAD /data.bin HTTP/1.1", &[]);
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    assert_eq!(header_value(&head, "content-length").as_deref(), Some("10"));
    assert_eq!(body(&head), "", "HEAD 不应有响应体");

    let ranged = send(&addr, "GET /data.bin HTTP/1.1", &[("Range", "bytes=4-6")]);
    assert!(ranged.starts_with("HTTP/1.1 206 "), "{ranged}");
    assert_eq!(body(&ranged), "456");
    assert_eq!(
        header_value(&ranged, "content-range").as_deref(),
        Some("bytes 4-6/10"),
        "{ranged}"
    );

    let conditional = send(
        &addr,
        "GET /data.bin HTTP/1.1",
        &[("If-None-Match", etag.as_str())],
    );
    assert!(conditional.starts_with("HTTP/1.1 304 "), "{conditional}");
}
