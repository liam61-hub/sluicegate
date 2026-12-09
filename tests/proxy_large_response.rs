//! 集成测试：大响应不 OOM（`proxy.max_buffer_size` 溢写临时文件）
//! 与硬上限（`proxy.max_response_size`）。
//!
//! 早先的实现按上游声明的 `Content-Length` 一次性 `read_exact` 到内存，
//! 通过网关下载 1GB 文件就是 1GB 常驻内存 —— 这是最容易被打爆的一条。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, HttpConfig, LocationConfig, ProxyConfig, ServerConfig, UpstreamConfig, UpstreamServer,
};

static PORT: AtomicU16 = AtomicU16::new(19200);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 后端固定返回 `size` 字节的全 `x` 响应体。
fn spawn_big_backend(size: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let size = size;
            thread::spawn(move || {
                let mut buf: Vec<u8> = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    if find_slice(&buf, b"\r\n\r\n").is_some() {
                        break;
                    }
                    match s.read(&mut tmp) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
                );
                if s.write_all(head.as_bytes()).is_err() {
                    return;
                }
                let chunk = vec![b'x'; 64 * 1024];
                let mut left = size;
                while left > 0 {
                    let n = left.min(chunk.len());
                    if s.write_all(&chunk[..n]).is_err() {
                        return;
                    }
                    left -= n;
                }
            });
        }
    });
    addr
}

fn spawn_proxy(backend: &str, max_buffer: &str, max_response: Option<&str>) -> String {
    let addr = next_addr();
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.clone()],
            server_name: None,
            tls: None,
            http2: false,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: None,
                proxy: Some(ProxyConfig {
                    upstream: "backend".to_string(),
                    max_buffer_size: Some(max_buffer.to_string()),
                    max_response_size: max_response.map(|s| s.to_string()),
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
                strategy: Some("round_robin".to_string()),
                servers: vec![UpstreamServer {
                    addr: backend.to_string(),
                    weight: 1,
                    max_fails: 0,
                    fail_timeout: None,
                }],
                health_check: None,
                resolve_interval: None,
            },
        )]),
        http: Some(HttpConfig::default()),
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
    addr
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
                return s;
            }
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 本进程产生的临时响应体文件。
/// 同进程内的三个用例共享 `/tmp/sluicegate-body-<pid>-*` 命名空间；
/// 「小响应不产生临时文件」的断言必须与其他用例串行，否则会被大响应
/// 用例正在写的临时文件误伤（并行跑整套时偶发失败）。
static TEMP_FILES: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn temp_files_guard() -> std::sync::MutexGuard<'static, ()> {
    TEMP_FILES.lock().unwrap_or_else(|e| e.into_inner())
}

fn temp_body_files() -> Vec<PathBuf> {
    let dir = std::env::temp_dir();
    let prefix = format!("sluicegate-body-{}-", std::process::id());
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.starts_with(&prefix))
                .unwrap_or(false)
        })
        .collect()
}

#[test]
fn large_response_spills_to_temp_file_and_is_served_whole() {
    let _guard = temp_files_guard();
    const SIZE: usize = 4 * 1024 * 1024; // 4 MiB
    let backend = spawn_big_backend(SIZE);
    // 内存缓冲只给 64k：必走溢写路径。
    let proxy = spawn_proxy(&backend, "64k", None);

    let mut s = connect_with_retry(&proxy);
    s.write_all(b"GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).unwrap();

    let head_end = find_slice(&resp, b"\r\n\r\n").expect("响应应有头");
    let head = String::from_utf8_lossy(&resp[..head_end]).into_owned();
    let body = &resp[head_end + 4..];

    assert!(head.starts_with("HTTP/1.1 200 "), "状态行: {head}");
    assert!(
        head.contains(&format!("Content-Length: {SIZE}")),
        "Content-Length 应等于上游长度: {head}"
    );
    assert_eq!(body.len(), SIZE, "响应体长度必须完整");
    assert!(body.iter().all(|b| *b == b'x'), "响应体内容必须完整无损");

    // 临时文件必须在响应发完后删除（否则等于每请求漏一个磁盘文件）。
    let leftover = temp_body_files();
    assert!(leftover.is_empty(), "溢写用的临时文件未清理: {leftover:?}");
}

#[test]
fn response_over_hard_limit_returns_502() {
    let _guard = temp_files_guard();
    let backend = spawn_big_backend(512 * 1024); // 512 KiB
    // 上限 64k，且内存缓冲更大 —— 触发的是硬上限而非溢写。
    let proxy = spawn_proxy(&backend, "1m", Some("64k"));

    let mut s = connect_with_retry(&proxy);
    s.write_all(b"GET /big HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);

    assert!(
        resp.starts_with("HTTP/1.1 502 "),
        "超过 max_response_size 应回 502: {resp}"
    );
}

#[test]
fn small_response_stays_in_memory() {
    let _guard = temp_files_guard();
    let backend = spawn_big_backend(1024);
    let proxy = spawn_proxy(&backend, "1m", None);

    let mut s = connect_with_retry(&proxy);
    s.write_all(b"GET /small HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = Vec::new();
    s.read_to_end(&mut resp).unwrap();

    assert_eq!(
        resp.len() - find_slice(&resp, b"\r\n\r\n").unwrap() - 4,
        1024
    );
    assert!(temp_body_files().is_empty(), "小响应不应产生临时文件");
}
