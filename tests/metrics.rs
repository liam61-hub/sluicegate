//! 集成测试：`stub_status` 的 Prometheus 输出。
//!
//! 同一个 location 同时服务两种格式：
//! - 默认：nginx `stub_status` 文本；
//! - `?format=prometheus` 或 `Accept: ...version=0.0.4`：Prometheus 文本。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, LocationConfig, OpenFileCacheConfig, ServerConfig, StaticConfig,
};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(19700);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn spawn_server(addr: &str, root: &std::path::Path) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            server_name: None,
            tls: None,
            http2: false,
            locations: vec![
                LocationConfig {
                    path: "/status".to_string(),
                    static_config: None,
                    proxy: None,
                    return_directive: None,
                    rewrite: vec![],
                    limit_req: None,
                    limit_conn: None,
                    stub_status: true,
                    ..Default::default()
                },
                LocationConfig {
                    path: "/".to_string(),
                    static_config: Some(StaticConfig {
                        root: root.to_string_lossy().into_owned(),
                        open_file_cache: Some(OpenFileCacheConfig {
                            max: 16,
                            valid: "60s".to_string(),
                            inactive: "60s".to_string(),
                            min_uses: 1,
                            errors: false,
                        }),
                        ..Default::default()
                    }),
                    proxy: None,
                    return_directive: None,
                    rewrite: vec![],
                    limit_req: None,
                    limit_conn: None,
                    stub_status: false,
                    ..Default::default()
                },
            ],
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

fn body_of(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

fn metric_value(body: &str, name: &str) -> Option<u64> {
    body.lines().find_map(|line| {
        let (key, value) = line.split_once(' ')?;
        (key == name).then(|| value.parse().ok()).flatten()
    })
}

fn labeled_value(body: &str, prefix: &str, label: &str) -> Option<u64> {
    body.lines().find_map(|line| {
        if !line.starts_with(prefix) {
            return None;
        }
        let (key, value) = line.rsplit_once(' ')?;
        key.contains(label).then(|| value.parse().ok()).flatten()
    })
}

#[test]
fn stub_status_serves_nginx_text_and_prometheus() {
    let root = unique_tmp_dir("metrics-root");
    std::fs::write(root.join("hello.txt"), b"x").unwrap();
    let addr = next_addr();
    spawn_server(&addr, &root);

    // 2 次静态请求：1 miss + 1 hit。
    assert!(get(&addr, "/hello.txt", "").starts_with("HTTP/1.1 200 "));
    assert!(get(&addr, "/hello.txt", "").starts_with("HTTP/1.1 200 "));

    // 默认格式仍是 nginx stub_status。
    let plain = get(&addr, "/status", "");
    assert!(plain.starts_with("HTTP/1.1 200 "), "{plain}");
    assert!(
        body_of(&plain).contains("Active connections:"),
        "默认应为 nginx 文本: {plain}"
    );

    // 显式参数 → Prometheus。
    let prom = get(&addr, "/status?format=prometheus", "");
    assert!(
        prom.contains("Content-Type: text/plain; version=0.0.4"),
        "Prometheus 响应需带版本化 Content-Type: {prom}"
    );
    let body = body_of(&prom);
    assert!(
        body.contains("# TYPE sluicegate_requests_total counter"),
        "{body}"
    );
    assert!(
        metric_value(body, "sluicegate_requests_total").unwrap_or(0) >= 2,
        "应已统计前面的静态请求: {body}"
    );
    assert!(
        labeled_value(body, "sluicegate_requests_by_status", "2xx").unwrap_or(0) >= 2,
        "2xx 计数应覆盖静态请求: {body}"
    );
    assert!(
        body.contains("sluicegate_build_info{version=\"0.1.0\"} 1"),
        "应输出构建信息: {body}"
    );
    assert!(
        labeled_value(
            body,
            "sluicegate_open_file_cache_misses_total",
            "location=\"/\""
        )
        .unwrap_or(0)
            >= 1,
        "缓存未命中应可见: {body}"
    );
    assert!(
        labeled_value(
            body,
            "sluicegate_open_file_cache_hits_total",
            "location=\"/\""
        )
        .unwrap_or(0)
            >= 1,
        "缓存命中应可见: {body}"
    );

    // Accept 协商 → Prometheus（不靠查询参数）。
    let negotiated = get(
        &addr,
        "/status",
        "Accept: text/plain; version=0.0.4; charset=utf-8\r\n",
    );
    assert!(
        body_of(&negotiated).contains("sluicegate_connections_active"),
        "Prometheus 抓取端的 Accept 应触发结构化格式: {negotiated}"
    );
}
