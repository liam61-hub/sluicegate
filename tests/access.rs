//! 集成测试：`allow` / `deny` 访问控制。
//!
//! 覆盖的语义（对齐 nginx `ngx_http_access_module`）：
//! - 命中 `deny` → 403（不是 404：拒绝语义必须与「文件不存在」区分开）；
//! - **首条匹配优先**：`allow` 写在更宽的 `deny` 之前时，子网被放行；
//!   顺序颠倒则整段被拒；
//! - 全不命中 → 放行（规则表末尾的隐式 allow all）；
//! - 与 `error_page` 联动：被拒的请求也能吃自定义 403 页；
//! - 启动期校验：非法 CIDR（`10.0.0.0/33`、`abc`）拒绝启动。
//!
//! 端口段 20500 起，须与其他测试文件全局唯一（见 `tests/try_files.rs` 说明）。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    AccessRuleConfig, Config, LocationConfig, ServerConfig, StaticConfig,
};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(20500);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn rules(pairs: &[(&str, &str)]) -> Vec<AccessRuleConfig> {
    pairs
        .iter()
        .map(|(kind, value)| match *kind {
            "allow" => AccessRuleConfig::Allow((*value).to_string()),
            "deny" => AccessRuleConfig::Deny((*value).to_string()),
            other => panic!("未知规则类型 {other}"),
        })
        .collect()
}

fn static_location(path: &str, root: &Path, access: Vec<AccessRuleConfig>) -> LocationConfig {
    LocationConfig {
        path: path.to_string(),
        static_config: Some(StaticConfig {
            root: root.to_string_lossy().into_owned(),
            index: vec!["index.html".to_string()],
            ..Default::default()
        }),
        access,
        ..Default::default()
    }
}

fn build_config(addr: &str, locations: Vec<LocationConfig>) -> Config {
    Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            locations,
            ..Default::default()
        }],
        upstreams: HashMap::new(),
        http: None,
        log: None,
    }
}

fn spawn_server(addr: &str, locations: Vec<LocationConfig>) {
    let config = build_config(addr, locations);
    config.validate().expect("测试配置应通过校验");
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

fn get(addr: &str, path: &str) -> String {
    let mut s = connect_with_retry(addr);
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

fn status_line(resp: &str) -> &str {
    resp.lines().next().unwrap_or("")
}

fn body(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

// ---------------------------------------------------------------- 用例

/// `deny: all` → 403；拒绝语义必须与 404 区分开。
#[test]
fn deny_all_returns_403_not_404() {
    let root = unique_tmp_dir("acl-deny-all");
    std::fs::write(root.join("a.txt"), b"SECRET").unwrap();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![static_location("/", &root, rules(&[("deny", "all")]))],
    );

    let resp = get(&addr, "/a.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 403 "),
        "应回 403: {resp}"
    );
    assert!(!resp.contains("SECRET"), "被拒时不应泄露内容: {resp}");
}

/// 命中外层 `deny` 网段 → 403；网段外不受影响。
#[test]
fn deny_cidr_blocks_local_client() {
    let root = unique_tmp_dir("acl-cidr");
    std::fs::write(root.join("a.txt"), b"HELLO").unwrap();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![static_location(
            "/",
            &root,
            rules(&[("deny", "127.0.0.0/8")]),
        )],
    );

    let resp = get(&addr, "/a.txt");
    assert!(status_line(&resp).starts_with("HTTP/1.1 403 "), "{resp}");
}

/// 首条匹配优先：`allow` 在更宽的 `deny` 之前 → 放行。
#[test]
fn allow_before_deny_wins_for_subnet() {
    let root = unique_tmp_dir("acl-allow-first");
    std::fs::write(root.join("a.txt"), b"HELLO").unwrap();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![static_location(
            "/",
            &root,
            rules(&[("allow", "127.0.0.0/8"), ("deny", "all")]),
        )],
    );

    let resp = get(&addr, "/a.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 200 "),
        "allow 在前应放行: {resp}"
    );
    assert_eq!(body(&resp), "HELLO");
}

/// 首条匹配优先：`deny` 在前 → 拒；后写的 `allow` 不再生效。
#[test]
fn deny_before_allow_wins_in_reverse_order() {
    let root = unique_tmp_dir("acl-deny-first");
    std::fs::write(root.join("a.txt"), b"HELLO").unwrap();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![static_location(
            "/",
            &root,
            rules(&[("deny", "127.0.0.0/8"), ("allow", "127.0.0.1")]),
        )],
    );

    let resp = get(&addr, "/a.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 403 "),
        "deny 在前应拒绝: {resp}"
    );
}

/// 规则都不命中 → 放行（隐式 allow all）。
#[test]
fn unmatched_rules_allow_by_default() {
    let root = unique_tmp_dir("acl-nomatch");
    std::fs::write(root.join("a.txt"), b"HELLO").unwrap();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![static_location(
            "/",
            &root,
            rules(&[("deny", "10.0.0.0/8"), ("allow", "192.168.0.0/16")]),
        )],
    );

    let resp = get(&addr, "/a.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 200 "),
        "未命中任何规则应放行: {resp}"
    );
}

/// 与 `error_page` 联动：被拒请求也吃自定义 403 页，且状态码保持 403。
///
/// 注意配置写法：拒绝规则只挂在受限 location 上，错误页放在不受限的
/// location 里。如果 `deny all` 覆盖了兜底页所在的 location，内部跳转后的
/// 请求会再次被拒，最终撞上 `MAX_INTERNAL_REDIRECTS` 回 500——这一点与
/// nginx 一致（access 阶段对内部跳转同样生效），不是本实现的缺陷。
#[test]
fn denied_request_can_use_custom_error_page() {
    let root = unique_tmp_dir("acl-error-page");
    std::fs::write(root.join("403.html"), b"NO-ENTRY").unwrap();
    std::fs::write(root.join("secret.txt"), b"SECRET").unwrap();
    let addr = next_addr();

    let mut restricted = static_location("/private", &root, rules(&[("deny", "all")]));
    restricted.error_page = [(403u16, "/403.html".to_string())].into_iter().collect();
    // 错误页所在 location 不设访问规则，内部跳转能正常取到它。
    let mut error_root = static_location("/", &root, vec![]);
    error_root.static_config.as_mut().unwrap().index = vec![];

    spawn_server(&addr, vec![restricted, error_root]);

    let resp = get(&addr, "/private/secret.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 403 "),
        "自定义错误页仍应保持 403: {resp}"
    );
    assert_eq!(body(&resp), "NO-ENTRY", "body 应来自 403 兜底页: {resp}");
    assert!(!resp.contains("SECRET"), "被拒时不应泄露受保护内容");
}

/// 启动期校验：非法 CIDR 拒绝启动（否则规则静默失效）。
#[test]
fn invalid_cidr_is_rejected_at_startup() {
    let root = unique_tmp_dir("acl-validate");

    for bad in ["10.0.0.0/33", "abc", "10.0.0.0/"] {
        let cfg = build_config(
            "127.0.0.1:20599",
            vec![static_location("/", &root, rules(&[("deny", bad)]))],
        );
        let err = cfg
            .validate()
            .err()
            .map(|e| e.to_string())
            .unwrap_or_else(|| panic!("`{bad}` 应校验失败"));
        assert!(err.contains("access"), "错误信息应带上位置: {err}");
    }
}
