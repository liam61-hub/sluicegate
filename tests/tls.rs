//! 集成测试：TLS 终止。
//!
//! 用 rcgen 生成自签名证书，验证 HTTPS 握手 + 静态文件服务端到端闭环：
//! - TLS 握手成功，明文 HTTP 请求会被拒绝。
//! - HTTPS 请求返回正确 body 与元数据头。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{Config, LocationConfig, ServerConfig, StaticConfig, TlsConfig};

mod common;
use common::unique_tmp_dir;

/// TLS 集成测试端口起始值（避免与其他测试冲突）。
static PORT: AtomicU16 = AtomicU16::new(18300);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

/// 生成自签名证书并写入 PEM 文件，返回 `(cert_path, key_path)`。
fn make_cert_files() -> (String, String) {
    let rcgen::CertifiedKey { cert, key_pair } =
        rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();

    let dir = unique_tmp_dir("cert");

    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key_pair.serialize_pem()).unwrap();
    (
        cert_path.to_string_lossy().into_owned(),
        key_path.to_string_lossy().into_owned(),
    )
}

/// 创建测试静态根目录并写入 `hello.txt`。
fn make_root() -> PathBuf {
    let root = unique_tmp_dir("root");
    std::fs::write(root.join("hello.txt"), b"Hello, TLS sluicegate!").unwrap();
    root
}

/// 后台线程启动带 TLS 的事件循环。
fn spawn_tls_server(root: &Path, addr: &str, cert: &str, key: &str) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            server_name: None,
            tls: Some(TlsConfig {
                cert: cert.to_string(),
                key: key.to_string(),
            }),
            http2: false,
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec![],
                    autoindex: false,
                    ..Default::default()
                }),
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
}

/// 建立信任自签名证书的 rustls 客户端连接。
fn tls_connect(
    addr: &str,
    cert_pem: &str,
) -> std::io::Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    // 从 PEM 重建根证书（与 rcgen 生成的证书一致）。
    let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .next()
        .expect("应解析出证书");
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der).unwrap();

    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let conn = rustls::ClientConnection::new(Arc::new(config), server_name).unwrap();

    let tcp = TcpStream::connect(addr)?;
    tcp.set_read_timeout(Some(Duration::from_secs(5)))?;
    Ok(rustls::StreamOwned::new(conn, tcp))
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

#[test]
fn tls_serves_static_file() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_tls_server(&root, &addr, &cert, &key);

    // 等待 server 就绪（先尝试 TCP 连通）。
    connect_with_retry(&addr);

    // 用信任该证书的客户端做 HTTPS 请求。
    let cert_pem = std::fs::read_to_string(&cert).unwrap();
    let mut stream = tls_connect(&addr, &cert_pem).expect("TLS 握手失败");

    stream
        .write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();

    assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "状态行: {resp}");
    assert!(
        resp.contains("Content-Type: text/plain; charset=utf-8\r\n"),
        "MIME: {resp}"
    );
    assert!(resp.ends_with("Hello, TLS sluicegate!"), "body: {resp}");
}

#[test]
fn plaintext_request_is_rejected() {
    let root = make_root();
    let addr = next_addr();
    let (cert, key) = make_cert_files();
    spawn_tls_server(&root, &addr, &cert, &key);

    let mut stream = connect_with_retry(&addr);
    // 明文 HTTP 请求发到 TLS 监听：服务端等待 TLS ClientHello，读到明文
    // 会握手失败并关闭连接，故不会返回合法的 HTTP 响应。
    stream
        .write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut buf = Vec::new();
    let _ = stream.read_to_end(&mut buf);

    let text = String::from_utf8_lossy(&buf).to_string();
    assert!(
        !text.starts_with("HTTP/1.1 200"),
        "明文请求不应拿到 200 响应: {text}"
    );
}

/// 生成 SAN 为给定域名的自签名证书并写入 PEM 文件，返回 `(cert_path, key_path)`。
fn make_cert_files_named(names: Vec<String>) -> (String, String) {
    let rcgen::CertifiedKey { cert, key_pair } = rcgen::generate_simple_self_signed(names).unwrap();

    let dir = unique_tmp_dir("cert-named");

    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.pem()).unwrap();
    std::fs::write(&key_path, key_pair.serialize_pem()).unwrap();
    (
        cert_path.to_string_lossy().into_owned(),
        key_path.to_string_lossy().into_owned(),
    )
}

/// 建立信任多个自签名证书、以指定 server_name 发起 SNI 的 rustls 客户端连接。
fn tls_connect_sni(
    addr: &str,
    server_name: &str,
    cert_pems: &[&str],
) -> std::io::Result<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let mut roots = rustls::RootCertStore::empty();
    for cert_pem in cert_pems {
        let cert_der = rustls_pemfile::certs(&mut cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .into_iter()
            .next()
            .expect("应解析出证书");
        roots.add(cert_der).unwrap();
    }

    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from(server_name.to_string()).unwrap();
    let conn = rustls::ClientConnection::new(Arc::new(config), server_name).unwrap();

    let tcp = TcpStream::connect(addr)?;
    tcp.set_read_timeout(Some(Duration::from_secs(5)))?;
    Ok(rustls::StreamOwned::new(conn, tcp))
}

/// 后台线程启动「两个 server 共享同一 listen 地址」的 SNI 多证书事件循环。
fn spawn_sni_server(addr: &str, a: (&str, &str, &str), b: (&str, &str, &str)) {
    // (root, cert, key) 三元组。
    let (root_a, cert_a, key_a) = a;
    let (root_b, cert_b, key_b) = b;

    let server = |name: &str, root: &str, cert: &str, key: &str| ServerConfig {
        listen: vec![addr.to_string()],
        server_name: Some(name.to_string()),
        tls: Some(TlsConfig {
            cert: cert.to_string(),
            key: key.to_string(),
        }),
        http2: false,
        locations: vec![LocationConfig {
            path: "/".to_string(),
            static_config: Some(StaticConfig {
                root: root.to_string(),
                index: vec![],
                autoindex: false,
                ..Default::default()
            }),
            proxy: None,
            return_directive: None,
            rewrite: vec![],
            limit_req: None,
            limit_conn: None,
            stub_status: false,
            ..Default::default()
        }],
    };

    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![
            server("a.test", root_a, cert_a, key_a),
            server("b.test", root_b, cert_b, key_b),
        ],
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
}

/// 用指定 SNI 发起请求并读回响应体，返回 body 文本。
fn https_get_body(addr: &str, server_name: &str, cert_pems: &[&str]) -> String {
    let mut stream = tls_connect_sni(addr, server_name, cert_pems).expect("TLS 握手失败");
    stream
        .write_all(
            format!("GET /hello.txt HTTP/1.1\r\nHost: {server_name}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .unwrap();
    let mut resp = String::new();
    stream.read_to_string(&mut resp).unwrap();
    resp
}

#[test]
fn sni_selects_certificate_and_routes_to_server() {
    // 两个静态根目录，内容不同以区分路由。
    let root_a = make_root();
    std::fs::write(root_a.join("hello.txt"), b"content from A").unwrap();
    let root_b = make_root();
    std::fs::write(root_b.join("hello.txt"), b"content from B").unwrap();

    let (cert_a, key_a) = make_cert_files_named(vec!["a.test".to_string()]);
    let (cert_b, key_b) = make_cert_files_named(vec!["b.test".to_string()]);

    let addr = next_addr();
    spawn_sni_server(
        &addr,
        (&root_a.to_string_lossy(), &cert_a, &key_a),
        (&root_b.to_string_lossy(), &cert_b, &key_b),
    );

    connect_with_retry(&addr);

    let cert_a_pem = std::fs::read_to_string(&cert_a).unwrap();
    let cert_b_pem = std::fs::read_to_string(&cert_b).unwrap();
    let both = [cert_a_pem.as_str(), cert_b_pem.as_str()];

    // SNI = a.test → 证书 A + 内容 A。
    let resp_a = https_get_body(&addr, "a.test", &both);
    assert!(
        resp_a.starts_with("HTTP/1.1 200 OK\r\n"),
        "A 状态行: {resp_a}"
    );
    assert!(resp_a.ends_with("content from A"), "A body: {resp_a}");

    // SNI = b.test → 证书 B + 内容 B。
    // 若证书选择错误（仍发证书 A），client 以 server_name=b.test 校验会失败，
    // 故此处能读到内容 B 即同时证明证书 B 被正确呈现。
    let resp_b = https_get_body(&addr, "b.test", &both);
    assert!(
        resp_b.starts_with("HTTP/1.1 200 OK\r\n"),
        "B 状态行: {resp_b}"
    );
    assert!(resp_b.ends_with("content from B"), "B body: {resp_b}");
}
