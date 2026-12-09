//! 集成测试：M2 反向代理 + 负载均衡 + 被动健康检查。
//!
//! 用极简 std TCP 后端（回显收到的 body / 标识自身 label）验证：
//! - 请求转发与后端识别
//! - X-Forwarded-For 头改写
//! - round_robin 轮询
//! - 坏后端摘除（被动健康检查）
//! - POST body 转发

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{
    Config, HealthCheckConfig, LocationConfig, ProxyConfig, ServerConfig, UpstreamConfig,
    UpstreamServer,
};

/// 代理监听端口起始值（静态测试用 18080+，这里用 18100+ 避免冲突）。
static PORT: AtomicU16 = AtomicU16::new(18100);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

fn make_server(addr: &str, weight: u32, max_fails: u32) -> UpstreamServer {
    UpstreamServer {
        addr: addr.to_string(),
        weight,
        max_fails,
        fail_timeout: None,
    }
}

/// 在字节切片中查找子串，返回起始索引。
fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 极简后端：处理单个请求（Connection: close）后关闭连接。
/// 响应体 = 收到的 body（若有），否则为 `label`；并把收到的
/// `X-Forwarded-For` 回显到 `X-Received-Xff` 响应头。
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
    let cl = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let total = header_end + 4 + cl;
    while buf.len() < total {
        match s.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
    }

    let body = if cl > 0 {
        buf[header_end + 4..total].to_vec()
    } else {
        label.clone().into_bytes()
    };
    let xff = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("x-forwarded-for"))
        .and_then(|l| l.split_once(':').map(|(_, v)| v.trim().to_string()))
        .unwrap_or_default();

    let mut resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nX-Backend: {label}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    if !xff.is_empty() {
        let pos = find_slice(&resp, b"Connection: close\r\n").unwrap();
        let injected = format!("X-Received-Xff: {xff}\r\n").into_bytes();
        resp.splice(pos..pos, injected);
    }

    let _ = s.write_all(&resp);
    let _ = s.write_all(&body);
}

/// 启动后端，返回其监听地址（`127.0.0.1:0` 自动分配）。
fn spawn_backend(label: String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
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

/// 启动代理，返回其监听地址。
fn spawn_proxy(upstream_servers: Vec<UpstreamServer>) -> String {
    spawn_proxy_with_hc(upstream_servers, None)
}

/// 启动代理（可带主动健康检查配置），返回其监听地址。
fn spawn_proxy_with_hc(
    upstream_servers: Vec<UpstreamServer>,
    health_check: Option<HealthCheckConfig>,
) -> String {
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
                servers: upstream_servers,
                health_check,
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
    addr
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => return stream,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

fn request_raw(stream: &mut TcpStream, raw: &[u8]) -> String {
    stream.write_all(raw).expect("发送请求失败");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("读取响应失败");
    resp
}

#[test]
fn forwards_request_and_identifies_backend() {
    let backend = spawn_backend("backend-0".to_string());
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);

    let resp = request_raw(
        &mut s,
        b"GET /api/x HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp}");
    assert!(
        resp.contains("X-Backend: backend-0\r\n"),
        "后端标识头: {resp}"
    );
    assert!(resp.ends_with("backend-0"), "响应体: {resp}");
}

#[test]
fn adds_x_forwarded_for_header() {
    let backend = spawn_backend("backend-0".to_string());
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);

    let resp = request_raw(
        &mut s,
        b"GET / HTTP/1.1\r\nHost: x\r\nX-Forwarded-For: 1.2.3.4\r\nConnection: close\r\n\r\n",
    );
    assert!(
        resp.contains("X-Received-Xff: 1.2.3.4, 127.0.0.1\r\n"),
        "应追加客户端 IP 到 XFF: {resp}"
    );
}

#[test]
fn round_robin_balances_across_backends() {
    let addrs: Vec<String> = (0..3)
        .map(|i| spawn_backend(format!("backend-{i}")))
        .collect();
    let proxy = spawn_proxy(addrs.iter().map(|a| make_server(a, 1, 1)).collect());

    let mut bodies = Vec::new();
    for _ in 0..6 {
        let mut s = connect_with_retry(&proxy);
        let resp = request_raw(&mut s, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n");
        let body = resp.split("\r\n\r\n").nth(1).unwrap_or("").to_string();
        bodies.push(body);
    }
    assert_eq!(
        bodies,
        vec![
            "backend-0",
            "backend-1",
            "backend-2",
            "backend-0",
            "backend-1",
            "backend-2"
        ]
    );
}

#[test]
fn removes_failed_backend() {
    let good = spawn_backend("backend-good".to_string());
    // 分配一个端口后立即释放，使该地址连接被拒。
    let bad_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad = bad_listener.local_addr().unwrap().to_string();
    drop(bad_listener);

    let proxy = spawn_proxy(vec![
        make_server(&bad, 1, 1),  // 坏后端，max_fails=1
        make_server(&good, 1, 1), // 健康后端
    ]);

    // 第一个请求命中坏后端（round_robin 从第一个开始），触发摘除；
    // 后续请求应全部命中健康后端。
    let mut first = connect_with_retry(&proxy);
    let _first_resp = request_raw(&mut first, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n");

    for _ in 0..5 {
        let mut s = connect_with_retry(&proxy);
        let resp = request_raw(&mut s, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n");
        assert!(
            resp.starts_with("HTTP/1.1 200 OK\r\n"),
            "应命中健康后端: {resp}"
        );
        assert!(resp.ends_with("backend-good"), "响应体: {resp}");
    }
}

#[test]
fn passes_post_body_to_backend() {
    let backend = spawn_backend("backend-0".to_string());
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);

    let resp = request_raw(
        &mut s,
        b"POST /submit HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\nConnection: close\r\n\r\nping",
    );
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp}");
    assert!(resp.ends_with("ping"), "应回显请求 body: {resp}");
}

#[test]
fn active_health_check_restores_backend() {
    // 先拿到一个端口后立即释放，制造「坏」后端 A 的地址。
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    let bad_a = probe.local_addr().unwrap().to_string();
    drop(probe);

    // 始终健康的 B，避免 A 摘除期间所有请求 502。
    let good_b = spawn_backend("backend-good".to_string());

    // A：max_fails=1 + 长 fail_timeout（60s），被动恢复不会在测试期内发生，
    // 只有主动健康检查能在 fail_timeout 到期前把 A 拉回来。
    let server_a = UpstreamServer {
        addr: bad_a.clone(),
        weight: 1,
        max_fails: 1,
        fail_timeout: Some("60s".into()),
    };
    let proxy = spawn_proxy_with_hc(
        vec![server_a, make_server(&good_b, 1, 1)],
        Some(HealthCheckConfig {
            interval: "200ms".into(),
            timeout: "200ms".into(),
            path: None,
        }),
    );

    // 第一个请求命中 A（round_robin 从 A 开始），连接失败触发摘除。
    let mut first = connect_with_retry(&proxy);
    let _ = request_raw(&mut first, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n");

    // 摘除期间请求应全部走 B。
    for _ in 0..3 {
        let mut s = connect_with_retry(&proxy);
        let resp = request_raw(&mut s, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n");
        assert!(resp.ends_with("backend-good"), "摘除期间应命中 B: {resp}");
    }

    // 在 A 的地址上启动真实后端（恢复）。
    let a_listener = TcpListener::bind(&bad_a).unwrap();
    thread::spawn(move || {
        for stream in a_listener.incoming() {
            match stream {
                Ok(s) => handle_backend_conn(s, "backend-A".to_string()),
                Err(_) => break,
            }
        }
    });

    // 等待主动健康检查周期（interval=200ms）探测并恢复 A。
    thread::sleep(Duration::from_millis(800));

    // A 恢复后应重新参与负载均衡（round_robin 再次命中 A）。
    let mut saw_a = false;
    for _ in 0..4 {
        let mut s = connect_with_retry(&proxy);
        let resp = request_raw(&mut s, b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n");
        if resp.ends_with("backend-A") {
            saw_a = true;
            break;
        }
    }
    assert!(saw_a, "主动健康检查应恢复 A 并重新参与负载均衡");
}

/// RFC 兼容后端：`HEAD` 只回响应头（`Content-Length` 仍按 GET 语义给出）。
///
/// 与 [`spawn_backend`] 的区别：后者对任何方法都回 body，不符合 RFC，
/// 会让"HEAD 是否读 body"的判断失真。
fn spawn_head_backend(label: &'static str, body_len: usize) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut s) = stream else { break };
            let mut buf: Vec<u8> = Vec::new();
            let mut tmp = [0u8; 4096];
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                match s.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                }
            }
            let head = String::from_utf8_lossy(&buf).to_string();
            let mut resp = format!(
                "HTTP/1.1 200 OK\r\nX-Backend: {label}\r\nContent-Length: {body_len}\r\nConnection: close\r\n\r\n"
            )
            .into_bytes();
            if !head.starts_with("HEAD ") {
                resp.extend(std::iter::repeat_n(b'x', body_len));
            }
            let _ = s.write_all(&resp);
        }
    });
    addr
}

/// 回归：代理响应头里 `Content-Length` 只能出现一次。
///
/// 上游响应自带 `Content-Length`，连接层又按实际 body 再输出一份；两者叠加
/// 会产生重复头，wrk / Go 等严格客户端判为非法响应并断连（表现为 0 QPS +
/// 上万 read error），而宽松的手写解析看不出来。
#[test]
fn response_has_exactly_one_content_length() {
    let backend = spawn_backend("backend-0".to_string());
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);

    let resp = request_raw(
        &mut s,
        b"GET / HTTP/1.1\r\nHost: example.com\r\nConnection: close\r\n\r\n",
    );
    let head = resp.split("\r\n\r\n").next().expect("缺少响应头");
    let count = head
        .lines()
        .filter(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .count();
    assert_eq!(count, 1, "响应头应只含一个 Content-Length:\n{head}");
}

/// 回归：HEAD 经代理既不能挂起等待 body，也不能丢失 Content-Length。
///
/// 原先 `read_response` 不区分请求方法：HEAD 的上游响应无 body，却按
/// `Content-Length` 一直读 → 上游 keep-alive 时挂到超时、上游 close 时报
/// "响应体不完整" 回 502。
#[test]
fn head_via_proxy_keeps_content_length_without_waiting_for_body() {
    let backend = spawn_head_backend("head-backend", 4096);
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();

    let started = Instant::now();
    s.write_all(b"HEAD /big.bin HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
        .unwrap();
    let head = read_until_header_end(&mut s);

    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {head}");
    assert!(
        head.contains("Content-Length: 4096\r\n"),
        "HEAD 的 Content-Length 应与 GET 一致: {head}"
    );
    assert_eq!(
        head.lines()
            .filter(|l| l.to_ascii_lowercase().starts_with("content-length"))
            .count(),
        1,
        "重复 Content-Length: {head}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "HEAD 不应按 Content-Length 等待 body"
    );
}

/// 读取响应头直到 `\r\n\r\n`（用于分段到达的临时响应，如 100 Continue）。
fn read_until_header_end(stream: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 1024];
    let deadline = Instant::now() + Duration::from_secs(5);
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        if Instant::now() > deadline {
            panic!("读取响应头超时: {:?}", String::from_utf8_lossy(&buf));
        }
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(e) => panic!("读取响应头失败: {e}"),
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

#[test]
fn chunked_request_body_is_decoded_and_forwarded() {
    let backend = spawn_backend("backend-0".to_string());
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);

    // chunked 编码的 "Hello, chunked!"（分 7 + 8 两段）。
    let raw = concat!(
        "POST /api/upload HTTP/1.1\r\n",
        "Host: example.com\r\n",
        "Transfer-Encoding: chunked\r\n",
        "Connection: close\r\n",
        "\r\n",
        "7\r\nHello, \r\n",
        "8\r\nchunked!\r\n",
        "0\r\n\r\n",
    );
    let resp = request_raw(&mut s, raw.as_bytes());
    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp}");
    assert!(
        resp.ends_with("Hello, chunked!"),
        "后端应收到解码后的完整 body: {resp}"
    );
}

#[test]
fn sends_100_continue_before_reading_body() {
    let backend = spawn_backend("backend-0".to_string());
    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut s = connect_with_retry(&proxy);

    // 只发头（含 Expect: 100-continue），不发 body。
    s.write_all(
        b"POST /submit HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 5\r\nConnection: close\r\n\r\n",
    )
    .unwrap();

    // 服务端应先回 100 Continue，客户端收到后才发送 body。
    let interim = read_until_header_end(&mut s);
    assert!(
        interim.starts_with("HTTP/1.1 100 Continue\r\n"),
        "应先收到 100 Continue: {interim}"
    );

    // 收到临时响应后发送 body。
    s.write_all(b"hello").unwrap();

    let mut rest = String::new();
    s.read_to_string(&mut rest).unwrap();
    assert!(rest.starts_with("HTTP/1.1 200 OK\r\n"), "最终响应: {rest}");
    assert!(rest.ends_with("hello"), "后端应收到完整 body: {rest}");
}

// ---------------------------------------------------------------------------
// WebSocket 升级（M4 起步：对标 nginx 1.3.13+ 默认行为，零配置开启）
// ---------------------------------------------------------------------------

/// 构造客户端→服务端掩码文本帧（RFC 6455：客户端帧必须掩码）。
fn client_text_frame(payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0x81]; // FIN + 文本 opcode
    let len = payload.len();
    if len < 126 {
        f.push(0x80 | len as u8);
    } else if len < 65536 {
        f.push(0x80 | 126);
        f.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        f.push(0x80 | 127);
        f.extend_from_slice(&(len as u64).to_be_bytes());
    }
    let mask = [0x37, 0xfa, 0x21, 0x3d];
    f.extend_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        f.push(b ^ mask[i % 4]);
    }
    f
}

/// 构造服务端→客户端文本帧（服务端帧不掩码）。
fn server_text_frame(payload: &[u8]) -> Vec<u8> {
    let mut f = vec![0x81, payload.len() as u8];
    f.extend_from_slice(payload);
    f
}

/// 精确读取 `n` 字节（用于读帧）。
fn read_exact_n(stream: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut out = vec![0u8; n];
    stream.read_exact(&mut out).expect("读取帧失败");
    out
}

/// 极简 WebSocket 后端：验证升级请求头 → 回 101 → 回显客户端帧 → 主动推一帧。
fn handle_ws_backend_conn(mut s: TcpStream) {
    // 读升级请求头。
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
    assert!(
        head.lines()
            .any(|l| l.eq_ignore_ascii_case("Upgrade: websocket")),
        "后端应收到 Upgrade 头:\n{head}"
    );
    assert!(
        head.lines()
            .any(|l| l.eq_ignore_ascii_case("Connection: Upgrade")),
        "后端应收到 Connection: Upgrade（由代理统一改写）:\n{head}"
    );
    assert!(
        head.lines()
            .any(|l| l.to_ascii_lowercase().starts_with("sec-websocket-key:")),
        "后端应收到 Sec-WebSocket-Key（原样透传）:\n{head}"
    );

    // 回 101；Sec-WebSocket-Accept 用固定值，代理应原样透传（不做协议计算）。
    s.write_all(
        b"HTTP/1.1 101 Switching Protocols\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\
          \r\n",
    )
    .unwrap();

    // 读客户端掩码文本帧 "hello"（2 字节头 + 4 字节掩码 + 5 字节 payload）。
    let frame = read_exact_n(&mut s, 2 + 4 + 5);
    assert_eq!(&frame[..2], &[0x81, 0x80 | 5], "应收到掩码文本帧");

    // 回显 + 主动推送一帧。
    s.write_all(&server_text_frame(b"hello")).unwrap();
    s.write_all(&server_text_frame(b"from-backend")).unwrap();
    s.flush().unwrap();
}

#[test]
fn ws_upgrade_tunnels_bidirectional_frames() {
    // 后端：处理一次升级连接。
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        if let Ok((s, _)) = listener.accept() {
            handle_ws_backend_conn(s);
        }
    });

    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut c = connect_with_retry(&proxy);

    // 1. 标准 WebSocket 握手请求（RFC 6455 示例 Key）。
    c.write_all(
        b"GET /ws HTTP/1.1\r\n\
          Host: example.com\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Version: 13\r\n\
          \r\n",
    )
    .unwrap();

    // 2. 101 响应头原样透传（含 Upgrade / Connection / Sec-WebSocket-Accept）。
    let resp_head = read_until_header_end(&mut c);
    assert!(
        resp_head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
        "状态行: {resp_head}"
    );
    assert!(
        resp_head.contains("Upgrade: websocket\r\n"),
        "Upgrade 头: {resp_head}"
    );
    assert!(
        resp_head.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"),
        "Sec-WebSocket-Accept 应原样透传: {resp_head}"
    );

    // 3. 双向隧道：客户端掩码帧 → 代理转发 → 后端回显帧返回。
    c.write_all(&client_text_frame(b"hello")).unwrap();
    let echoed = read_exact_n(&mut c, 7);
    assert_eq!(
        echoed,
        server_text_frame(b"hello"),
        "客户端帧应被隧道转发并回显"
    );

    // 4. 后端主动推送帧 → 代理转发给客户端。
    let pushed = read_exact_n(&mut c, 14);
    assert_eq!(
        pushed,
        server_text_frame(b"from-backend"),
        "后端主动帧应被隧道转发"
    );
}

#[test]
fn ws_rejected_by_backend_falls_back_to_normal_response() {
    // 后端：拒绝升级（回 400 + body，Connection: close）。
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let backend = listener.local_addr().unwrap().to_string();
    thread::spawn(move || {
        if let Ok((mut s, _)) = listener.accept() {
            let mut buf: Vec<u8> = Vec::new();
            let mut tmp = [0u8; 4096];
            loop {
                if find_slice(&buf, b"\r\n\r\n").is_some() {
                    break;
                }
                match s.read(&mut tmp) {
                    Ok(0) => return,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(_) => return,
                }
            }
            s.write_all(
                b"HTTP/1.1 400 Bad Request\r\n\
                  Content-Length: 7\r\n\
                  Connection: close\r\n\
                  \r\n\
                  bad ws\n",
            )
            .unwrap();
            s.flush().unwrap();
        }
    });

    let proxy = spawn_proxy(vec![make_server(&backend, 1, 1)]);
    let mut c = connect_with_retry(&proxy);

    // 升级请求（Connection: close 使客户端侧连接可正常关闭）。
    let resp = request_raw(
        &mut c,
        b"GET /ws HTTP/1.1\r\n\
          Host: x\r\n\
          Upgrade: websocket\r\n\
          Connection: close\r\n\
          Sec-WebSocket-Key: key\r\n\
          Sec-WebSocket-Version: 13\r\n\
          \r\n",
    );
    assert!(
        resp.starts_with("HTTP/1.1 400 Bad Request\r\n"),
        "上游拒绝时应降级为普通响应: {resp}"
    );
    assert!(resp.ends_with("bad ws\n"), "body 应透传: {resp}");
}
