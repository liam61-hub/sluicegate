//! 集成测试：`error_page` 错误页与内部跳转。
//!
//! 覆盖的语义（对齐 nginx）：
//! - `error_page 404 /404.html`：状态码**保持 404**，body 换成兜底页（缺省口径）；
//! - `error_page 502 @fallback`：错误兜底到命名 location 的反向代理，
//!   客户端看到的仍是 502，内容来自后端；
//! - `error_page 502 = @fallback`：单独 `=` 时状态码沿用跳转后请求的产出（200）；
//! - `error_page 404 =200 /ok.html`：`=CODE` 强制状态码；
//! - 兜底页自己也出错 → 受 `MAX_INTERNAL_REDIRECTS` 约束，回 500 而不是挂死；
//! - 启动期校验：`@name` 不存在、目标不以 `/` 或 `@` 开头、状态码不是错误码，
//!   一律拒绝启动（避免「配了等于没配」的静默失效）；
//! - 101/Upgrade 不在接管范围：`error_page` 只接受 300..=599，升级走
//!   `ServeOutcome::Upgrade` 不经过错误页分支。
//!
//! 端口段 20400 起，须与其他测试文件全局唯一（见 `tests/try_files.rs` 说明）。

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, LocationConfig, ProxyConfig, ServerConfig, StaticConfig, UpstreamConfig, UpstreamServer,
};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(20400);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

// ---------------------------------------------------------------- 极简后端

/// 极简后端：固定回 `BACKEND-OK`，用 `X-Backend` 标明流量确实到了后端。
fn handle_backend_conn(mut s: TcpStream) {
    let mut buf = [0u8; 4096];
    let _ = s.read(&mut buf);
    let body = "BACKEND-OK";
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Backend: fallback\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = s.write_all(resp.as_bytes());
}

fn spawn_backend() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(s) => handle_backend_conn(s),
                Err(_) => break,
            }
        }
    });
    addr
}

/// 取一个「刚被释放、当前没人监听」的端口，用来制造连不上游的 502。
fn closed_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    drop(listener);
    addr
}

// ---------------------------------------------------------------- 被测服务

fn static_location(path: &str, root: &Path) -> LocationConfig {
    LocationConfig {
        path: path.to_string(),
        static_config: Some(StaticConfig {
            root: root.to_string_lossy().into_owned(),
            index: vec!["index.html".to_string()],
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn proxy_location(path: &str, upstream: &str, error_page: &[(u16, &str)]) -> LocationConfig {
    LocationConfig {
        path: path.to_string(),
        proxy: Some(ProxyConfig {
            upstream: upstream.to_string(),
            ..Default::default()
        }),
        error_page: pages(error_page),
        ..Default::default()
    }
}

fn pages(entries: &[(u16, &str)]) -> BTreeMap<u16, String> {
    entries
        .iter()
        .map(|(code, target)| (*code, (*target).to_string()))
        .collect()
}

fn upstream_for(name: &str, addr: &str) -> (String, UpstreamConfig) {
    (
        name.to_string(),
        UpstreamConfig {
            strategy: Some("round_robin".to_string()),
            servers: vec![UpstreamServer {
                addr: addr.to_string(),
                weight: 1,
                max_fails: 1,
                fail_timeout: None,
            }],
            health_check: None,
            resolve_interval: None,
        },
    )
}

fn build_config(addr: &str, locations: Vec<LocationConfig>, upstreams: &[(&str, &str)]) -> Config {
    Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            locations,
            ..Default::default()
        }],
        upstreams: upstreams
            .iter()
            .map(|(name, upstream_addr)| upstream_for(name, upstream_addr))
            .collect::<HashMap<_, _>>(),
        http: None,
        log: None,
    }
}

fn spawn_server(addr: &str, locations: Vec<LocationConfig>, upstreams: &[(&str, &str)]) {
    let config = build_config(addr, locations, upstreams);
    // 手写 Config 也必须过一遍启动期校验：这些用例的配置本就应该合法。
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

fn header_value(resp: &str, name: &str) -> Option<String> {
    let head = resp.split_once("\r\n\r\n").map(|(h, _)| h).unwrap_or(resp);
    head.lines().skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.trim()
            .eq_ignore_ascii_case(name)
            .then(|| v.trim().to_string())
    })
}

fn validate_err(cfg: &Config) -> String {
    cfg.validate()
        .err()
        .map(|e| e.to_string())
        .unwrap_or_else(|| panic!("应当校验失败"))
}

// ---------------------------------------------------------------- 用例

/// 缺省口径：状态码保持原始错误码，body 换成兜底页。
#[test]
fn error_page_keeps_original_status_and_replaces_body() {
    let root = unique_tmp_dir("ep-static");
    std::fs::write(root.join("404.html"), b"CUSTOM-404").unwrap();
    std::fs::write(root.join("ok.html"), b"OK-PAGE").unwrap();
    let addr = next_addr();
    let mut loc = static_location("/", &root);
    loc.error_page = pages(&[(404, "/404.html")]);
    spawn_server(&addr, vec![loc], &[]);

    let resp = get(&addr, "/missing.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 404 "),
        "缺省应保留 404: {resp}"
    );
    assert_eq!(body(&resp), "CUSTOM-404", "body 应来自兜底页: {resp}");
}

/// 502 兜底到命名 location 的反向代理：客户端仍看到 502，内容来自后端。
#[test]
fn error_page_502_falls_back_to_named_proxy() {
    let root = unique_tmp_dir("ep-502");
    std::fs::write(root.join("index.html"), b"HOME").unwrap();
    let backend = spawn_backend();
    let dead = closed_addr();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![
            proxy_location("/api", "broken", &[(502, "@fallback")]),
            LocationConfig {
                path: "@fallback".to_string(),
                proxy: Some(ProxyConfig {
                    upstream: "fallback".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            static_location("/", &root),
        ],
        &[("broken", dead.as_str()), ("fallback", backend.as_str())],
    );

    let resp = get(&addr, "/api/x");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 502 "),
        "缺省保留 502: {resp}"
    );
    assert_eq!(body(&resp), "BACKEND-OK", "内容应来自兜底后端: {resp}");
    assert_eq!(
        header_value(&resp, "X-Backend").as_deref(),
        Some("fallback"),
        "应确实打到了兜底 upstream: {resp}"
    );
}

/// 单独 `=`：沿用跳转后请求实际产出的状态码（后端 200 → 客户端 200）。
#[test]
fn error_page_follow_form_uses_fallback_status() {
    let root = unique_tmp_dir("ep-follow");
    std::fs::write(root.join("index.html"), b"HOME").unwrap();
    let backend = spawn_backend();
    let dead = closed_addr();
    let addr = next_addr();
    spawn_server(
        &addr,
        vec![
            proxy_location("/api", "broken", &[(502, "= @fallback")]),
            LocationConfig {
                path: "@fallback".to_string(),
                proxy: Some(ProxyConfig {
                    upstream: "fallback".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            static_location("/", &root),
        ],
        &[("broken", dead.as_str()), ("fallback", backend.as_str())],
    );

    let resp = get(&addr, "/api/x");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 200 "),
        "`=` 应沿用兜底响应状态码: {resp}"
    );
    assert_eq!(body(&resp), "BACKEND-OK", "{resp}");
}

/// `=CODE`：强制指定状态码（404 → 200 + 正常页内容）。
#[test]
fn error_page_force_status_override() {
    let root = unique_tmp_dir("ep-force");
    std::fs::write(root.join("ok.html"), b"OK-PAGE").unwrap();
    let addr = next_addr();
    let mut loc = static_location("/", &root);
    loc.error_page = pages(&[(404, "=200 /ok.html")]);
    spawn_server(&addr, vec![loc], &[]);

    let resp = get(&addr, "/missing.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 200 "),
        "`=200` 应强制 200: {resp}"
    );
    assert_eq!(body(&resp), "OK-PAGE", "{resp}");
}

/// 兜底页自己也 404：受内部跳转上限约束，回 500 而不是无限循环挂死。
#[test]
fn error_page_self_reference_hits_redirect_limit() {
    let root = unique_tmp_dir("ep-loop");
    std::fs::write(root.join("index.html"), b"HOME").unwrap();
    let addr = next_addr();
    let mut loc = static_location("/", &root);
    loc.error_page = pages(&[(404, "/always-missing")]);
    spawn_server(&addr, vec![loc], &[]);

    let resp = get(&addr, "/missing.txt");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 500 "),
        "成环应回 500: {resp}"
    );
}

/// 启动期校验：`@name` 不存在、目标非法、状态码不是错误码。
#[test]
fn error_page_config_validation_rejects_broken_targets() {
    let root = unique_tmp_dir("ep-validate");
    let addr = "127.0.0.1:20499";

    let named_missing = {
        let mut loc = static_location("/", &root);
        loc.error_page = pages(&[(502, "@nope")]);
        build_config(addr, vec![loc], &[])
    };
    let err = validate_err(&named_missing);
    assert!(err.contains("@nope"), "应指出不存在的命名 location: {err}");

    let bad_shape = {
        let mut loc = static_location("/", &root);
        loc.error_page = pages(&[(404, "404.html")]);
        build_config(addr, vec![loc], &[])
    };
    let err = validate_err(&bad_shape);
    assert!(err.contains("404.html"), "应指出目标非法: {err}");

    let bad_code = {
        let mut loc = static_location("/", &root);
        loc.error_page = pages(&[(200, "/ok.html")]);
        build_config(addr, vec![loc], &[])
    };
    let err = validate_err(&bad_code);
    assert!(err.contains("200"), "应指出状态码不是错误码: {err}");
}
