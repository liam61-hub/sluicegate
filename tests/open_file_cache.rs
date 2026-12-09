//! 集成测试：`static.open_file_cache` 的端到端语义（对标 nginx 同名指令组）。
//!
//! 单测已覆盖缓存内核（LRU / min_uses / 负缓存 / 过期校验），这里只验证
//! **静态服务真的走了缓存**，以及配置项在生产路径上的效果：
//! - `valid` 窗口内命中不重新 `open()`（文件被 unlink 后仍能送出旧 inode，
//!   这是「没有每请求 open」最硬的证据）；
//! - 窗口过期后按 `mtime + size` 重新校验并换新内容；
//! - `inactive` 过期条目在下次访问时被丢弃，不会服务已删除文件；
//! - `errors: true` 的负缓存；
//! - 缓存句柄同时服务于 HEAD / Range / 304；
//! - 目录索引回落到缓存；`max` 超额按 LRU 淘汰。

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

/// 与其他测试二进制错开的端口段（每个测试各自递增）。
static PORT: AtomicU16 = AtomicU16::new(19300);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn cache_cfg(max: usize, valid: &str, inactive: &str, errors: bool) -> OpenFileCacheConfig {
    OpenFileCacheConfig {
        max,
        valid: valid.to_string(),
        inactive: inactive.to_string(),
        min_uses: 1,
        errors,
    }
}

fn static_cfg(root: &Path, cache: OpenFileCacheConfig) -> StaticConfig {
    StaticConfig {
        root: root.to_string_lossy().into_owned(),
        open_file_cache: Some(cache),
        ..Default::default()
    }
}

fn spawn_server(addr: &str, static_config: StaticConfig) {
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
                static_config: Some(static_config),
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

    // 惰性等待：首个请求由 `connect_with_retry` 负责重试，这里只等监听建立。
    let deadline = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(addr).is_err() {
        assert!(
            Instant::now() < deadline,
            "测试 server 未在 5s 内监听 {addr}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => {
                // 整套测试并行时偶有调度抖动，读超时留足余量（只在失败时才触发）。
                s.set_read_timeout(Some(Duration::from_secs(15))).unwrap();
                return s;
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(20)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 发原始请求并读完整响应（请求带 `Connection: close`）。
fn request_raw(addr: &str, method: &str, path: &str, extra: &str) -> String {
    let mut s = connect_with_retry(addr);
    let raw =
        format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n{extra}Connection: close\r\n\r\n");
    s.write_all(raw.as_bytes()).unwrap();
    let mut buf = Vec::new();
    let _ = s.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

fn get(addr: &str, path: &str, extra: &str) -> String {
    request_raw(addr, "GET", path, extra)
}

fn body_of(resp: &str) -> &str {
    resp.split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or("")
}

/// `valid` 窗口内命中缓存 fd：文件被 unlink 后仍能返回原内容。
///
/// 如果服务端仍在每请求 `open()`，unlink 之后的请求必然 404。
#[test]
fn cached_fd_serves_unlinked_file_within_valid_window() {
    let root = unique_tmp_dir("ofc-unlink");
    let file = root.join("hello.txt");
    std::fs::write(&file, b"cached-body").unwrap();

    let addr = next_addr();
    spawn_server(&addr, static_cfg(&root, cache_cfg(16, "60s", "60s", false)));

    let first = get(&addr, "/hello.txt", "");
    assert!(first.starts_with("HTTP/1.1 200 "), "{first}");
    assert_eq!(body_of(&first), "cached-body");

    // 第二次请求应预热命中（行为与第一次一致）。
    let second = get(&addr, "/hello.txt", "");
    assert_eq!(body_of(&second), "cached-body");

    std::fs::remove_file(&file).unwrap();
    let after_unlink = get(&addr, "/hello.txt", "");
    assert!(
        after_unlink.starts_with("HTTP/1.1 200 "),
        "valid 窗口内应直接复用缓存 fd，不得重新 open: {after_unlink}"
    );
    assert_eq!(body_of(&after_unlink), "cached-body");
}

/// 原子替换（rename）在 `valid` 窗口内不可见；窗口过后 `stat` 发现 inode
/// 变化并重开，响应新内容与新长度。
///
/// 注意：**原地截断写入**的数据会通过共享 fd 立即可见（fd 指向同一 inode），
/// 但长度/ETag 仍是打开时的快照；这一点与 nginx 一致，文档已声明。
#[test]
fn expired_entry_picks_up_replaced_file() {
    let root = unique_tmp_dir("ofc-rewrite");
    let file = root.join("app.txt");
    std::fs::write(&file, b"v1").unwrap();

    let addr = next_addr();
    spawn_server(&addr, static_cfg(&root, cache_cfg(16, "1s", "60s", false)));

    let first = get(&addr, "/app.txt", "");
    assert_eq!(body_of(&first), "v1");

    // 发布新版本的标准做法：写临时文件再 rename 覆盖（旧 inode 仍被缓存 fd 持有）。
    let staged = root.join("app.txt.new");
    std::fs::write(&staged, b"v2-longer").unwrap();
    std::fs::rename(&staged, &file).unwrap();

    let within = get(&addr, "/app.txt", "");
    assert_eq!(
        body_of(&within),
        "v1",
        "valid 窗口内应继续服务旧 inode（与 nginx 一致）"
    );

    thread::sleep(Duration::from_millis(1100));
    let after = get(&addr, "/app.txt", "");
    assert_eq!(body_of(&after), "v2-longer");
    assert!(
        after.contains("Content-Length: 9"),
        "重开后长度必须更新: {after}"
    );
}

/// `inactive` 过期条目在下次访问时被丢弃：不服务已删除文件。
#[test]
fn inactive_entry_is_dropped_on_next_access() {
    let root = unique_tmp_dir("ofc-inactive");
    let file = root.join("gone.txt");
    std::fs::write(&file, b"old").unwrap();

    let addr = next_addr();
    spawn_server(
        &addr,
        static_cfg(&root, cache_cfg(16, "60s", "100ms", false)),
    );

    let first = get(&addr, "/gone.txt", "");
    assert_eq!(body_of(&first), "old");

    std::fs::remove_file(&file).unwrap();
    thread::sleep(Duration::from_millis(250));

    let after = get(&addr, "/gone.txt", "");
    assert!(
        after.starts_with("HTTP/1.1 404 "),
        "inactive 过期条目必须被淘汰，重新 open 时应 404: {after}"
    );
}

/// `errors: true` 的负缓存：`valid` 窗口内新建文件也要等窗口过后才可见。
#[test]
fn negative_cache_reuses_open_failure_until_valid_expires() {
    let root = unique_tmp_dir("ofc-negative");
    let file = root.join("late.txt");

    let addr = next_addr();
    spawn_server(
        &addr,
        static_cfg(&root, cache_cfg(16, "300ms", "60s", true)),
    );

    let missing = get(&addr, "/late.txt", "");
    assert!(missing.starts_with("HTTP/1.1 404 "), "{missing}");

    std::fs::write(&file, b"now-exists").unwrap();
    let still_404 = get(&addr, "/late.txt", "");
    assert!(
        still_404.starts_with("HTTP/1.1 404 "),
        "负缓存窗口内不应重新 open: {still_404}"
    );

    thread::sleep(Duration::from_millis(400));
    let after = get(&addr, "/late.txt", "");
    assert!(after.starts_with("HTTP/1.1 200 "), "{after}");
    assert_eq!(body_of(&after), "now-exists");
}

/// 缓存句柄必须同时支撑 HEAD / Range / 304 三条路径。
#[test]
fn cached_handle_supports_head_range_and_conditional_get() {
    let root = unique_tmp_dir("ofc-head-range");
    std::fs::write(root.join("data.txt"), b"0123456789").unwrap();

    let addr = next_addr();
    spawn_server(&addr, static_cfg(&root, cache_cfg(16, "60s", "60s", false)));

    // 预热缓存。
    let full = get(&addr, "/data.txt", "");
    assert!(full.starts_with("HTTP/1.1 200 "), "{full}");
    assert_eq!(body_of(&full), "0123456789");

    // HEAD：走 Plan::Head，用缓存句柄的长度回填 Content-Length，不发 body。
    let head = request_raw(&addr, "HEAD", "/data.txt", "");
    assert!(head.starts_with("HTTP/1.1 200 "), "{head}");
    assert!(head.contains("Content-Length: 10"), "{head}");
    assert!(body_of(&head).is_empty(), "HEAD 不得发送 body: {head}");

    // Range：小文件走缓存句柄的 `pread` 区间。
    let range = get(&addr, "/data.txt", "Range: bytes=2-5\r\n");
    assert!(range.starts_with("HTTP/1.1 206 "), "{range}");
    assert!(range.contains("Content-Range: bytes 2-5/10"), "{range}");
    assert_eq!(body_of(&range), "2345");

    // 304：命中 ETag，不需要内容来源。
    let etag_line = full
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("etag:"))
        .expect("应输出 ETag");
    let etag = etag_line.split(':').nth(1).unwrap().trim().to_string();
    let not_modified = get(&addr, "/data.txt", &format!("If-None-Match: {etag}\r\n"));
    assert!(
        not_modified.starts_with("HTTP/1.1 304 "),
        "条件请求应命中 304: {not_modified}"
    );
    assert!(body_of(&not_modified).is_empty());
}

/// 目录索引文件同一套缓存：`GET /` 与 `GET /index.html` 都命中。
#[test]
fn directory_index_is_served_through_cache() {
    let root = unique_tmp_dir("ofc-index");
    std::fs::write(root.join("index.html"), b"<h1>home</h1>").unwrap();

    let addr = next_addr();
    spawn_server(
        &addr,
        StaticConfig {
            index: vec!["index.html".to_string()],
            ..static_cfg(&root, cache_cfg(16, "60s", "60s", false))
        },
    );

    let root_resp = get(&addr, "/", "");
    assert!(root_resp.starts_with("HTTP/1.1 200 "), "{root_resp}");
    assert_eq!(body_of(&root_resp), "<h1>home</h1>");

    let direct = get(&addr, "/index.html", "");
    assert!(direct.starts_with("HTTP/1.1 200 "), "{direct}");
    assert_eq!(body_of(&direct), "<h1>home</h1>");
}

/// `max` 超额时按 LRU 淘汰：最早访问的条目被换出。
#[test]
fn max_entries_evicts_least_recently_used() {
    let root = unique_tmp_dir("ofc-lru");
    for name in ["a.txt", "b.txt", "c.txt"] {
        std::fs::write(root.join(name), name.as_bytes()).unwrap();
    }

    let addr = next_addr();
    spawn_server(&addr, static_cfg(&root, cache_cfg(2, "60s", "60s", false)));

    // 访问顺序 a → b → c：max=2 时插入 c 会淘汰最久未用的 a。
    for name in ["/a.txt", "/b.txt", "/c.txt"] {
        let resp = get(&addr, name, "");
        assert!(resp.starts_with("HTTP/1.1 200 "), "{name}: {resp}");
    }

    std::fs::remove_file(root.join("a.txt")).unwrap();
    let evicted = get(&addr, "/a.txt", "");
    assert!(
        evicted.starts_with("HTTP/1.1 404 "),
        "a.txt 应已被 LRU 淘汰（重新 open 失败）: {evicted}"
    );

    // b.txt 仍在缓存中，删除后窗口内仍可服务。
    std::fs::remove_file(root.join("b.txt")).unwrap();
    let kept = get(&addr, "/b.txt", "");
    assert!(
        kept.starts_with("HTTP/1.1 200 "),
        "b.txt 不应被淘汰: {kept}"
    );
}
