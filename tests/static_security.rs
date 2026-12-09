//! 集成测试：静态文件服务的安全与缓存语义。
//!
//! - 目录浏览必须转义文件名与 URL 编码链接（否则上传一个
//!   `<script>alert(1).txt` 就是存储型 XSS，文件名带空格/# 则链接全坏）；
//! - `static.expires` 输出 `Cache-Control`，200 与 304 口径一致；
//! - `static.disable_symlinks` 开启后，经符号链接逃出 root 一律 403。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{Config, LocationConfig, ServerConfig, StaticConfig};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(19100);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn spawn_server(root: &Path, addr: &str, static_cfg: StaticConfig) {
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
                static_config: Some(static_cfg),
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
    let _ = root;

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

fn get(addr: &str, path: &str, extra: &str) -> String {
    let mut s = connect_with_retry(addr);
    s.write_all(
        format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{extra}Connection: close\r\n\r\n")
            .as_bytes(),
    )
    .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

fn static_cfg(root: &Path) -> StaticConfig {
    StaticConfig {
        root: root.to_string_lossy().into_owned(),
        index: vec![],
        autoindex: false,
        expires: None,
        disable_symlinks: false,
        open_file_cache: None,
    }
}

#[test]
fn directory_without_index_returns_403_like_nginx() {
    // 目录存在、没有 index 文件、且未开 autoindex → nginx 回 403（目录
    // 存在但不允许列举），而不是 404（会让人误以为目录不存在）。
    let root = unique_tmp_dir("static-dir-403");
    std::fs::create_dir(root.join("noindex")).unwrap();
    std::fs::write(root.join("noindex/data.bin"), b"x").unwrap();

    let addr = next_addr();
    spawn_server(&root, &addr, static_cfg(&root));

    let resp = get(&addr, "/noindex/", "");
    assert!(
        resp.starts_with("HTTP/1.1 403 "),
        "目录无 index 且未开 autoindex 应回 403（对齐 nginx）: {resp}"
    );

    // 对照组：目录里的文件本身仍可正常访问，证明 403 只作用于「列举」。
    let file = get(&addr, "/noindex/data.bin", "");
    assert!(
        file.starts_with("HTTP/1.1 200 "),
        "目录内文件应可访问: {file}"
    );
}

#[test]
fn autoindex_escapes_html_and_url_encodes_links() {
    let root = unique_tmp_dir("static-xss");
    // 恶意文件名 + 需要 URL 编码的文件名。
    std::fs::write(root.join("<script>alert(1).txt"), b"x").unwrap();
    std::fs::write(root.join("a b#c.txt"), b"x").unwrap();

    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        StaticConfig {
            autoindex: true,
            ..static_cfg(&root)
        },
    );

    let resp = get(&addr, "/", "");
    assert!(resp.starts_with("HTTP/1.1 200 "), "目录浏览应可用: {resp}");
    assert!(
        resp.contains("&lt;script&gt;alert(1).txt"),
        "文件名必须 HTML 转义: {resp}"
    );
    assert!(
        !resp.contains("<script>alert(1)"),
        "不得原样输出 `<script>`（存储型 XSS）: {resp}"
    );
    assert!(
        resp.contains("a%20b%23c.txt"),
        "href 必须 URL 编码（空格 / `#` 会破坏链接）: {resp}"
    );
}

#[test]
fn expires_emits_cache_control_on_200_and_304() {
    let root = unique_tmp_dir("static-expires");
    std::fs::write(root.join("app.css"), b"body{}").unwrap();

    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        StaticConfig {
            expires: Some("1h".to_string()),
            ..static_cfg(&root)
        },
    );

    let first = get(&addr, "/app.css", "");
    assert!(first.starts_with("HTTP/1.1 200 "), "{first}");
    assert!(
        first.contains("Cache-Control: public, max-age=3600"),
        "200 应带 Cache-Control: {first}"
    );

    // 拿到 ETag 后再发条件请求，304 必须带上同样的缓存头。
    let etag = first
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("etag:"))
        .and_then(|l| l.split_once(':').map(|(_, v)| v.trim().to_string()))
        .expect("响应应带 ETag");
    let second = get(&addr, "/app.css", &format!("If-None-Match: {etag}\r\n"));
    assert!(
        second.starts_with("HTTP/1.1 304 "),
        "条件请求应 304: {second}"
    );
    assert!(
        second.contains("Cache-Control: public, max-age=3600"),
        "304 也应带 Cache-Control: {second}"
    );
}

#[test]
fn symlink_escape_blocked_when_disable_symlinks_on() {
    let root = unique_tmp_dir("static-link-root");
    let outside = unique_tmp_dir("static-link-outside");
    std::fs::write(outside.join("secret.txt"), b"top-secret").unwrap();
    std::os::unix::fs::symlink(&outside, root.join("leak")).unwrap();

    let addr = next_addr();
    spawn_server(
        &root,
        &addr,
        StaticConfig {
            disable_symlinks: true,
            ..static_cfg(&root)
        },
    );

    let resp = get(&addr, "/leak/secret.txt", "");
    assert!(
        resp.starts_with("HTTP/1.1 403 "),
        "开启 disable_symlinks 后逃逸必须 403: {resp}"
    );
    assert!(!resp.contains("top-secret"), "绝不能读到 root 外的内容");
}

#[test]
fn symlink_is_followed_by_default() {
    // 与 nginx 缺省一致（disable_symlinks off）：普通符号链接照常跟随，
    // 只用于证明上一条的 403 是「开关生效」而非「链接一律不通」。
    let root = unique_tmp_dir("static-link-default-root");
    let inside = unique_tmp_dir("static-link-default-inside");
    std::fs::write(inside.join("ok.txt"), b"ok-content").unwrap();
    std::os::unix::fs::symlink(&inside, root.join("alias")).unwrap();

    let addr = next_addr();
    spawn_server(&root, &addr, static_cfg(&root));

    let resp = get(&addr, "/alias/ok.txt", "");
    assert!(
        resp.starts_with("HTTP/1.1 200 ") && resp.ends_with("ok-content"),
        "缺省应跟随符号链接: {resp}"
    );
}
