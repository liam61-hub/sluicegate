//! 集成测试：`try_files` 末项 `@name`（命名 location）。
//!
//! 覆盖的语义：
//! - SPA 深链接静态未命中 → 兜底到命名 location 的反向代理，且**原始 URI /
//!   方法 / body 原样带给后端**（这是「前端路由兜底到 API」的真实用法）；
//! - 文件存在时仍走静态，不会误触发命名 location；
//! - 命名 location 不参与 URI 路由：请求 `/@app` 不会被当成 `@app` 命中；
//! - 兜底指向不存在的 `@name` → 启动期校验失败（不是运行期 404）；
//! - 命名 location 自兜底成环 → 超过 `MAX_INTERNAL_REDIRECTS` 回 500，
//!   不会挂死。
//!
//! 端口段 19900 起，须与其他测试文件全局唯一（见 `tests/try_files.rs` 说明）。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, LocationConfig, ProxyConfig, ServerConfig, StaticConfig, UpstreamConfig, UpstreamServer,
};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(19900);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

// ---------------------------------------------------------------- 极简后端

fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 极简后端：把 `METHOD|PATH|BODY` 原样回显为响应体，并在 `X-Backend` 头里
/// 回自己的标签。用它来断言「兜底到命名 location 后，请求还是原来那个请求」。
fn handle_backend_conn(mut s: TcpStream, label: String) {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        if let Some(p) = find_slice(&buf, b"\r\n\r\n") {
            break p;
        }
        match s.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
    };

    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.lines();
    let request_line = lines.next().unwrap_or_default().to_string();
    let mut parts = request_line.split(' ');
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();

    let cl = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .and_then(|l| l.split_once(':').and_then(|(_, v)| v.trim().parse().ok()))
        .unwrap_or(0usize);
    let total = header_end + 4 + cl;
    while buf.len() < total {
        match s.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
    }
    let body = String::from_utf8_lossy(&buf[(header_end + 4).min(buf.len())..total.min(buf.len())])
        .to_string();

    let echoed = format!("{method}|{path}|{body}");
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Backend: {label}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{echoed}",
        echoed.len()
    );
    let _ = s.write_all(resp.as_bytes());
}

fn spawn_backend(label: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let label = label.to_string();
    thread::spawn(move || {
        for stream in listener.incoming() {
            match stream {
                Ok(s) => handle_backend_conn(s, label.clone()),
                Err(_) => break,
            }
        }
    });
    addr
}

// ---------------------------------------------------------------- 被测服务

fn static_location(path: &str, root: &Path, try_files: &[&str]) -> LocationConfig {
    LocationConfig {
        path: path.to_string(),
        static_config: Some(StaticConfig {
            root: root.to_string_lossy().into_owned(),
            index: vec!["index.html".to_string()],
            ..Default::default()
        }),
        try_files: try_files.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

fn named_proxy(path: &str, upstream: &str) -> LocationConfig {
    LocationConfig {
        path: path.to_string(),
        proxy: Some(ProxyConfig {
            upstream: upstream.to_string(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn spawn_server_with_locations(addr: &str, locations: Vec<LocationConfig>, backend: &str) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            locations,
            ..Default::default()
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

/// 发送原始请求（`head` 为请求行与若干头，末尾不带空行；`body` 原样追加）
/// 并读完响应。
fn send_raw(addr: &str, head: &str, body: &[u8]) -> String {
    let mut s = connect_with_retry(addr);
    let req = format!("{head}\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).unwrap();
    s.write_all(body).unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

fn get(addr: &str, path: &str) -> String {
    send_raw(addr, &format!("GET {path} HTTP/1.1"), b"")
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

/// 与集成测试同款的最小校验：只跑 `Config::validate`，不启动服务。
fn validate(cfg: &Config) -> Result<(), String> {
    cfg.validate().map_err(|e| e.to_string())
}

// ---------------------------------------------------------------- 用例

/// 主用例：SPA 深链接（静态未命中）兜底到命名 location 的反向代理。
#[test]
fn spa_deeplink_falls_back_to_named_proxy_location() {
    let root = unique_tmp_dir("named-spa");
    std::fs::write(root.join("index.html"), b"SPA").unwrap();
    std::fs::write(root.join("a.txt"), b"STATIC").unwrap();
    let backend = spawn_backend("named-backend");

    let addr = next_addr();
    spawn_server_with_locations(
        &addr,
        vec![
            static_location("/", &root, &["$uri", "$uri/", "@app"]),
            named_proxy("@app", "backend"),
        ],
        &backend,
    );

    // 深链接 → 命中 @app，原始 URI 与查询串原样带给后端。
    let resp = get(&addr, "/deep/route?x=1");
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(
        header_value(&resp, "x-backend").as_deref(),
        Some("named-backend"),
        "应转发到命名 location 指向的 upstream：{resp}"
    );
    assert_eq!(body(&resp), "GET|/deep/route?x=1|", "{resp}");
}

/// 文件存在时走静态，不触发命名 location 兜底（两条路径不能串味）。
#[test]
fn existing_file_still_served_statically() {
    let root = unique_tmp_dir("named-static");
    std::fs::write(root.join("a.txt"), b"STATIC").unwrap();
    let backend = spawn_backend("named-backend");

    let addr = next_addr();
    spawn_server_with_locations(
        &addr,
        vec![
            static_location("/", &root, &["$uri", "@app"]),
            named_proxy("@app", "backend"),
        ],
        &backend,
    );

    let resp = get(&addr, "/a.txt");
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(body(&resp), "STATIC");
    assert!(
        header_value(&resp, "x-backend").is_none(),
        "静态命中不应经过反代：{resp}"
    );
}

/// POST 兜底到命名 location：方法、body 都要原样透传。
#[test]
fn post_fallback_keeps_method_and_body() {
    let root = unique_tmp_dir("named-post");
    let backend = spawn_backend("named-backend");

    let addr = next_addr();
    spawn_server_with_locations(
        &addr,
        vec![
            static_location("/", &root, &["$uri", "$uri/", "@app"]),
            named_proxy("@app", "backend"),
        ],
        &backend,
    );

    let resp = send_raw(
        &addr,
        "POST /api/save HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: 9",
        b"{\"a\":123}",
    );
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(body(&resp), "POST|/api/save|{\"a\":123}", "{resp}");
}

/// 命名 location 只能被内部跳转命中，不能被 URI 直接访问。
#[test]
fn named_location_is_not_routable_by_uri() {
    let root = unique_tmp_dir("named-unroutable");
    let backend = spawn_backend("named-backend");

    let addr = next_addr();
    spawn_server_with_locations(
        &addr,
        vec![
            // 兜底 =404，确保请求不会被 try_files 送进 @app。
            static_location("/", &root, &["$uri", "=404"]),
            named_proxy("@app", "backend"),
        ],
        &backend,
    );

    let resp = get(&addr, "/@app");
    assert!(resp.starts_with("HTTP/1.1 404 "), "{resp}");
    assert!(
        header_value(&resp, "x-backend").is_none(),
        "命名 location 不应被 URI 直接命中：{resp}"
    );
}

/// 命名 location 自兜底成环：超上限回 500，而不是无限跳转。
#[test]
fn self_referencing_named_location_gets_500() {
    let root = unique_tmp_dir("named-loop");
    let backend = spawn_backend("named-backend");

    let addr = next_addr();
    spawn_server_with_locations(
        &addr,
        vec![
            static_location("/", &root, &["$uri", "@loop"]),
            // @loop 自己没有 static（只有 `@name` 兜底），仍应可编译。
            LocationConfig {
                path: "@loop".to_string(),
                proxy: Some(ProxyConfig {
                    upstream: "backend".to_string(),
                    ..Default::default()
                }),
                try_files: vec!["@loop".to_string()],
                ..Default::default()
            },
        ],
        &backend,
    );

    let resp = get(&addr, "/missing");
    assert!(resp.starts_with("HTTP/1.1 500 "), "{resp}");
}

/// 命名 location 自己的 `return` 必须生效：`location @fallback { return 200 }`
/// 是很常见的写法（比挂反代更轻），不能因为「不走 URI 路由」就失效。
#[test]
fn named_location_return_is_honored() {
    let root = unique_tmp_dir("named-return");

    let addr = next_addr();
    spawn_server_with_locations(
        &addr,
        vec![
            static_location("/", &root, &["$uri", "@fallback"]),
            LocationConfig {
                path: "@fallback".to_string(),
                return_directive: Some(sluicegate::core::config::ReturnConfig {
                    status: 200,
                    body: Some("FALLBACK".to_string()),
                }),
                ..Default::default()
            },
        ],
        "127.0.0.1:1",
    );

    let resp = get(&addr, "/missing");
    assert!(resp.starts_with("HTTP/1.1 200 "), "{resp}");
    assert_eq!(body(&resp), "FALLBACK", "{resp}");
}

/// 兜底指向不存在的 `@name` → 启动期校验失败，错误里能看出是哪一项。
#[test]
fn unknown_named_location_fails_validation() {
    let cfg = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec!["127.0.0.1:19999".to_string()],
            locations: vec![static_location(
                "/",
                &PathBuf::from("/tmp"),
                &["$uri", "@nope"],
            )],
            ..Default::default()
        }],
        upstreams: HashMap::new(),
        http: None,
        log: None,
    };
    let err = validate(&cfg).expect_err("引用不存在的命名 location 应启动失败");
    assert!(err.contains("不存在的命名 location"), "{err}");
    assert!(err.contains("@nope"), "{err}");
}

/// 命名 location 名字非法（空 / 含 `/`）→ 启动期拒绝。
#[test]
fn malformed_named_location_path_fails_validation() {
    for bad in ["@", "@/x"] {
        let cfg = Config {
            worker_threads: Some(1),
            worker_connections: None,
            servers: vec![ServerConfig {
                listen: vec!["127.0.0.1:19999".to_string()],
                locations: vec![LocationConfig {
                    path: bad.to_string(),
                    return_directive: Some(sluicegate::core::config::ReturnConfig {
                        status: 204,
                        body: None,
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            upstreams: HashMap::new(),
            http: None,
            log: None,
        };
        let err = validate(&cfg).unwrap_err();
        assert!(err.contains("命名 location"), "`{bad}` → {err}");
    }
}

/// 只配 `@name` 兜底（无任何路径候选）的 location 不需要 `static`；
/// 但只要有路径候选，仍必须配 `static`（否则拿什么根去 stat）。
#[test]
fn static_required_only_for_path_candidates() {
    let make = |try_files: &[&str]| Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec!["127.0.0.1:19999".to_string()],
            locations: vec![
                LocationConfig {
                    path: "/api".to_string(),
                    try_files: try_files.iter().map(|s| s.to_string()).collect(),
                    return_directive: Some(sluicegate::core::config::ReturnConfig {
                        status: 204,
                        body: None,
                    }),
                    ..Default::default()
                },
                LocationConfig {
                    path: "@fallback".to_string(),
                    return_directive: Some(sluicegate::core::config::ReturnConfig {
                        status: 200,
                        body: Some("ok".to_string()),
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }],
        upstreams: HashMap::new(),
        http: None,
        log: None,
    };

    validate(&make(&["@fallback"])).expect("纯命名兜底不应要求 static");
    let err = validate(&make(&["$uri", "@fallback"])).expect_err("路径候选必须要求 static");
    assert!(err.contains("static"), "{err}");
}
