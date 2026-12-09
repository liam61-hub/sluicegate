//! 集成测试：proxy_cache 的安全性（不把私有响应喂给别人）。
//!
//! 共享缓存的 key 只有 `scheme://Host+URI`，不含凭证维度。因此：
//! - 带 `Cookie` / `Authorization` 的**请求**默认不查/不写缓存；
//! - 带 `Set-Cookie` / `Cache-Control: private|no-cache|no-store` /
//!   `Vary: Cookie|Authorization|*` 的**响应**一律不入缓存。
//!
//! 漏掉任何一条，都会变成「登录后看到上一个用户的页面」这类事故。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, HttpConfig, LocationConfig, ProxyCacheConfig, ProxyConfig, ServerConfig,
    UpstreamConfig, UpstreamServer,
};

static PORT: AtomicU16 = AtomicU16::new(18900);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn read_head(s: &mut TcpStream) -> Option<String> {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        if find_slice(&buf, b"\r\n\r\n").is_some() {
            return Some(String::from_utf8_lossy(&buf).into_owned());
        }
        match s.read(&mut tmp) {
            Ok(0) | Err(_) => return None,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
}

/// 后端按路径附加不同的「不可缓存」标记，其余情况回可缓存的普通响应。
fn spawn_backend() -> (String, Arc<AtomicU64>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let hits = Arc::new(AtomicU64::new(0));
    let hits2 = Arc::clone(&hits);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let Some(head) = read_head(&mut s) else {
                continue;
            };
            let path = head
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("/")
                .to_string();
            let n = hits2.fetch_add(1, Ordering::SeqCst) + 1;
            // 会话标识跟着命中次数走：客户端若拿到同一 body，说明命中了缓存。
            let body = format!("hit-{n}");
            let extra = match path.as_str() {
                "/setcookie" => "Set-Cookie: sid=abc; HttpOnly\r\n",
                "/private" => "Cache-Control: private, max-age=60\r\n",
                "/nostore" => "Cache-Control: no-store\r\n",
                "/vary-cookie" => "Vary: Cookie\r\n",
                _ => "",
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n{extra}X-Hit: {n}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = s.write_all(resp.as_bytes());
        }
    });
    (addr, hits)
}

fn spawn_cached_proxy(backend: &str, dir: &str, cache_credentials: Option<bool>) -> String {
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
                    cache: Some("z".to_string()),
                    cache_credentials,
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
                    max_fails: 1,
                    fail_timeout: None,
                }],
                health_check: None,
                resolve_interval: None,
            },
        )]),
        http: Some(HttpConfig {
            proxy_cache: vec![ProxyCacheConfig {
                name: "z".to_string(),
                path: dir.to_string(),
                max_size: None,
                inactive: None,
            }],
            ..Default::default()
        }),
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

fn temp_cache_dir(tag: &str) -> String {
    let dir = std::env::temp_dir().join(format!("ngrs-cache-safety-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir.to_str().unwrap().to_string()
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => return s,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 发 GET（可附加请求头），返回上游命中序号 `X-Hit`。
fn get_hit(addr: &str, path: &str, extra_headers: &str) -> u64 {
    let mut s = connect_with_retry(addr);
    s.write_all(
        format!(
            "GET {path} HTTP/1.1\r\nHost: example.com\r\n{extra_headers}Connection: close\r\n\r\n"
        )
        .as_bytes(),
    )
    .unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp.lines()
        .find(|l| l.to_ascii_lowercase().starts_with("x-hit:"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<u64>().ok())
        })
        .unwrap_or(0)
}

#[test]
fn plain_response_is_cached() {
    // 对照组：可缓存响应确实只回源一次（证明下面的用例不是「缓存根本没生效」）。
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("plain");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/plain", ""), 1);
    assert_eq!(get_hit(&proxy, "/plain", ""), 1, "可缓存响应应命中缓存");
}

#[test]
fn response_with_set_cookie_is_not_cached() {
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("setcookie");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/setcookie", ""), 1);
    assert_eq!(
        get_hit(&proxy, "/setcookie", ""),
        2,
        "带 Set-Cookie 的响应不得进入共享缓存"
    );
}

#[test]
fn cache_control_private_is_not_cached() {
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("private");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/private", ""), 1);
    assert_eq!(
        get_hit(&proxy, "/private", ""),
        2,
        "Cache-Control: private 的响应不得进入共享缓存"
    );
}

#[test]
fn cache_control_no_store_is_not_cached() {
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("nostore");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/nostore", ""), 1);
    assert_eq!(
        get_hit(&proxy, "/nostore", ""),
        2,
        "Cache-Control: no-store 的响应不得进入共享缓存"
    );
}

#[test]
fn vary_cookie_is_not_cached() {
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("vary");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/vary-cookie", ""), 1);
    assert_eq!(
        get_hit(&proxy, "/vary-cookie", ""),
        2,
        "Vary: Cookie 表示响应随凭证变化，不得进入共享缓存"
    );
}

#[test]
fn request_with_credentials_is_not_cached() {
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("cred");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/plain", "Cookie: sid=abc\r\n"), 1);
    assert_eq!(
        get_hit(&proxy, "/plain", "Cookie: sid=abc\r\n"),
        2,
        "带 Cookie 的请求默认不查缓存（否则会命中别人的响应）"
    );
}

#[test]
fn credentials_can_be_opted_in() {
    // 显式 `cache_credentials: true` 时才允许缓存带凭证请求。
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("cred-optin");
    let proxy = spawn_cached_proxy(&backend, &dir, Some(true));

    assert_eq!(get_hit(&proxy, "/plain", "Cookie: sid=abc\r\n"), 1);
    assert_eq!(
        get_hit(&proxy, "/plain", "Cookie: sid=abc\r\n"),
        1,
        "显式放行后应按普通请求缓存"
    );
}

#[test]
fn client_no_cache_bypasses_lookup() {
    let (backend, _hits) = spawn_backend();
    let dir = temp_cache_dir("bypass");
    let proxy = spawn_cached_proxy(&backend, &dir, None);

    assert_eq!(get_hit(&proxy, "/plain", ""), 1);
    assert_eq!(
        get_hit(&proxy, "/plain", "Cache-Control: no-cache\r\n"),
        2,
        "客户端 Cache-Control: no-cache 必须回源"
    );
}
