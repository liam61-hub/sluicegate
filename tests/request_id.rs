//! 集成测试：`$request_id` / `X-Request-ID` 全链路。
//!
//! 约定：
//! - 客户端提供的合法 `X-Request-ID`（ASCII 字母数字与 `- _ .`，≤128）原样保留；
//! - 缺失或非法时由网关生成；
//! - 同一个 ID 出现在上游请求头、客户端响应头与 access 日志中。

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, LocationConfig, LogConfig, ProxyConfig, ServerConfig, UpstreamConfig, UpstreamServer,
};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(19600);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

/// 极简 HTTP/1.1 上游：把收到的 `X-Request-ID` 作为响应体回显，并记录到共享列表。
fn spawn_echo_backend() -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let shared = Arc::clone(&seen);

    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                match stream.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                }
            }
            let head = String::from_utf8_lossy(&buf);
            let id = head
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("x-request-id")
                        .then(|| value.trim().to_string())
                })
                .unwrap_or_default();
            shared.lock().unwrap().push(id.clone());
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                id.len(),
                id
            );
            let _ = stream.write_all(resp.as_bytes());
        }
    });

    (port, seen)
}

fn spawn_proxy(addr: &str, upstream_addr: &str, access_log: &Path) {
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
                static_config: None,
                proxy: Some(ProxyConfig {
                    upstream: "backend".to_string(),
                    ..Default::default()
                }),
                return_directive: None,
                rewrite: vec![],
                limit_req: None,
                limit_conn: None,
                stub_status: false,
                ..Default::default()
            }],
        }],
        upstreams: HashMap::from([(
            "backend".to_string(),
            UpstreamConfig {
                strategy: None,
                servers: vec![UpstreamServer {
                    addr: upstream_addr.to_string(),
                    weight: 1,
                    max_fails: 1,
                    fail_timeout: None,
                }],
                health_check: None,
                resolve_interval: None,
            },
        )]),
        http: None,
        log: Some(LogConfig {
            access: Some(access_log.to_string_lossy().into_owned()),
            error: None,
            format: Some("$request_id $status $request".to_string()),
        }),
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

fn get(addr: &str, extra: &str) -> String {
    let mut s = connect_with_retry(addr);
    s.write_all(
        format!("GET / HTTP/1.1\r\nHost: localhost\r\n{extra}Connection: close\r\n\r\n").as_bytes(),
    )
    .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

fn header_value<'a>(resp: &'a str, name: &str) -> Option<&'a str> {
    resp.lines().find_map(|line| {
        let (n, v) = line.split_once(':')?;
        n.eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

fn body_of(resp: &str) -> &str {
    resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("")
}

fn wait_for_log(path: &Path) -> String {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if let Ok(content) = fs::read_to_string(path) {
            if !content.trim().is_empty() {
                return content;
            }
        }
        assert!(Instant::now() < deadline, "access 日志未写入");
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn client_request_id_is_kept_across_upstream_response_and_log() {
    let (upstream_port, _seen) = spawn_echo_backend();
    let addr = next_addr();
    let dir = unique_tmp_dir("request-id-log");
    let log_path = dir.join("access.log");
    spawn_proxy(&addr, &format!("127.0.0.1:{upstream_port}"), &log_path);

    let resp = get(&addr, "X-Request-ID: client-abc.123\r\n");
    assert_eq!(header_value(&resp, "x-request-id"), Some("client-abc.123"));
    assert_eq!(body_of(&resp), "client-abc.123");
    let log = wait_for_log(&log_path);
    assert!(
        log.starts_with("client-abc.123 200 "),
        "access 日志应使用同一请求 ID: {log}"
    );
}

#[test]
fn missing_request_id_is_generated_and_unique() {
    let (upstream_port, seen) = spawn_echo_backend();
    let addr = next_addr();
    let dir = unique_tmp_dir("request-id-gen");
    let log_path = dir.join("access.log");
    spawn_proxy(&addr, &format!("127.0.0.1:{upstream_port}"), &log_path);

    let first = get(&addr, "");
    let second = get(&addr, "");
    let first_id = header_value(&first, "x-request-id").expect("应生成 X-Request-ID");
    let second_id = header_value(&second, "x-request-id").expect("应生成 X-Request-ID");

    assert!(!first_id.is_empty());
    assert_ne!(first_id, second_id, "每个请求的 ID 必须唯一");
    assert_eq!(body_of(&first), first_id, "上游应收到同一个 ID");
    assert_eq!(body_of(&second), second_id);

    let seen = seen.lock().unwrap();
    assert_eq!(seen.as_slice(), [first_id, second_id]);
}

#[test]
fn unsafe_client_request_id_is_replaced() {
    let (upstream_port, _seen) = spawn_echo_backend();
    let addr = next_addr();
    let dir = unique_tmp_dir("request-id-bad");
    let log_path = dir.join("access.log");
    spawn_proxy(&addr, &format!("127.0.0.1:{upstream_port}"), &log_path);

    // 空格与 `!` 不在白名单内：不能直接进日志/上游，必须重新生成。
    let resp = get(&addr, "X-Request-ID: bad id!\r\n");
    let id = header_value(&resp, "x-request-id").expect("应生成 X-Request-ID");
    assert_ne!(id, "bad id!");
    assert!(
        id.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.')),
        "生成值只含白名单字符: {id}"
    );
    assert_eq!(body_of(&resp), id);
}
