//! 集成测试：到上游的 h2 over TLS（ALPN）。
//!
//! 覆盖的语义：
//! - `proxy.http_version: 2` + `proxy.ssl` 时，建连后先做 TLS 握手（ALPN `h2`），
//!   再在加密流上跑 h2 帧层；
//! - `verify: false`（缺省，同 nginx `proxy_ssl_verify off`）：自签证书可直接通；
//! - `verify: true` + `trusted_certificate`：证书链按给定信任锚校验，能通；
//! - `verify: true` + 信任锚不匹配：**502**（不是挂起、不是 500）；
//! - `verify: true` 缺信任锚 → **启动期**校验失败（不是运行期逐个请求 502）；
//! - `ssl` 配在 `http_version: 1` 上 → 启动期校验失败（H1 over TLS 未实现，
//!   不允许静默降级成明文）；
//! - 上游收到的 `:scheme` 必须是 `https`（TLS 路径最容易写错的地方）。
//!
//! 端口段 20600 起，须与其他测试文件全局唯一（见 `tests/try_files.rs` 说明）。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rcgen::{BasicConstraints, CertificateParams, IsCa, KeyPair};
use sluicegate::core::config::{
    Config, LocationConfig, ProxyConfig, ProxyTlsConfig, ServerConfig, StaticConfig,
    UpstreamConfig, UpstreamServer,
};
use tokio_rustls::TlsAcceptor;

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(20600);

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

// ---------------------------------------------------------------- 证书材料

/// 一套「CA + 叶子证书」：叶子证书供上游使用，CA 供网关信任。
struct CertPair {
    ca_pem_path: String,
    leaf_cert_path: String,
    leaf_key_path: String,
}

/// 生成 CA 与由其签发的叶子证书（SAN = `localhost`）。
///
/// 必须走 CA → 叶子两步：webpki（rustls 的校验器）不接受「非 CA 的自签证书」
/// 当信任锚，拿 `generate_simple_self_signed` 的证书直接当 CA 会验不过。
fn make_cert_pair(tag: &str) -> CertPair {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(Vec::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.distinguished_name.push(
        rcgen::DnType::CommonName,
        format!("sluicegate-test-ca-{tag}"),
    );
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let leaf_key = KeyPair::generate().unwrap();
    let leaf_params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
    let leaf_cert = leaf_params.signed_by(&leaf_key, &ca_cert, &ca_key).unwrap();

    let dir = unique_tmp_dir(&format!("tls-{tag}"));
    let ca_pem_path = dir.join("ca.pem");
    let leaf_cert_path = dir.join("leaf.pem");
    let leaf_key_path = dir.join("leaf.key");
    std::fs::write(&ca_pem_path, ca_cert.pem()).unwrap();
    std::fs::write(&leaf_cert_path, leaf_cert.pem()).unwrap();
    std::fs::write(&leaf_key_path, leaf_key.serialize_pem()).unwrap();
    CertPair {
        ca_pem_path: ca_pem_path.to_string_lossy().into_owned(),
        leaf_cert_path: leaf_cert_path.to_string_lossy().into_owned(),
        leaf_key_path: leaf_key_path.to_string_lossy().into_owned(),
    }
}

// ---------------------------------------------------------------- 上游（TLS + h2）

/// 起一个 TLS + h2 上游：回 `scheme=<:scheme>;path=<:path>`，并带
/// `x-upstream-proto: h2-tls`，用于断言「确实走了加密 h2 且 :scheme 正确」。
fn spawn_tls_h2_backend(cert: &CertPair) -> String {
    let certs = rustls_pemfile::certs(&mut std::io::BufReader::new(
        std::fs::File::open(&cert.leaf_cert_path).unwrap(),
    ))
    .collect::<Result<Vec<_>, _>>()
    .unwrap();
    let key = rustls_pemfile::private_key(&mut std::io::BufReader::new(
        std::fs::File::open(&cert.leaf_key_path).unwrap(),
    ))
    .unwrap()
    .unwrap();
    let mut cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    let acceptor = TlsAcceptor::from(Arc::new(cfg));

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    listener.set_nonblocking(true).unwrap();

    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("构建上游 runtime 失败");
        rt.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            loop {
                let (sock, _) = match listener.accept().await {
                    Ok(v) => v,
                    Err(_) => break,
                };
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let stream = match acceptor.accept(sock).await {
                        Ok(s) => s,
                        Err(_) => return,
                    };
                    let mut conn = match h2::server::handshake(stream).await {
                        Ok(c) => c,
                        Err(_) => return,
                    };
                    while let Some(accepted) = conn.accept().await {
                        let (req, mut respond) = match accepted {
                            Ok(v) => v,
                            Err(_) => break,
                        };
                        let scheme = req.uri().scheme_str().unwrap_or("none").to_string();
                        let path = req.uri().path().to_string();
                        let body = format!("scheme={scheme};path={path}");
                        let resp = http::Response::builder()
                            .status(200)
                            .header("content-type", "text/plain")
                            .header("x-upstream-proto", "h2-tls")
                            .body(())
                            .unwrap();
                        let mut send = match respond.send_response(resp, false) {
                            Ok(s) => s,
                            Err(_) => break,
                        };
                        let _ = send.send_data(bytes::Bytes::from(body), true);
                    }
                });
            }
        });
    });
    addr
}

// ---------------------------------------------------------------- 被测服务

fn proxy_location(path: &str, upstream: &str, ssl: Option<ProxyTlsConfig>) -> LocationConfig {
    LocationConfig {
        path: path.to_string(),
        proxy: Some(ProxyConfig {
            upstream: upstream.to_string(),
            http_version: Some(2),
            ssl,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn build_config(addr: &str, locations: Vec<LocationConfig>, backend: &str) -> Config {
    Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            listen: vec![addr.to_string()],
            locations,
            ..Default::default()
        }],
        upstreams: HashMap::from([(
            "tls_backend".to_string(),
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
    }
}

fn spawn_server(addr: &str, locations: Vec<LocationConfig>, backend: &str) {
    let config = build_config(addr, locations, backend);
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

fn static_root() -> std::path::PathBuf {
    let root = unique_tmp_dir("tls-h2-root");
    std::fs::write(root.join("index.html"), b"HOME").unwrap();
    root
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => {
                s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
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

// ---------------------------------------------------------------- 用例

/// `verify: false`（缺省）：自签证书可直接通，且 `:scheme` 是 https。
#[test]
fn tls_h2_without_verification_accepts_self_signed() {
    let cert = make_cert_pair("noverify");
    let backend = spawn_tls_h2_backend(&cert);
    let root = static_root();
    let addr = next_addr();
    let ssl = ProxyTlsConfig {
        verify: false,
        server_name: Some("localhost".to_string()),
        trusted_certificate: None,
    };
    spawn_server(
        &addr,
        vec![
            proxy_location("/api/", "tls_backend", Some(ssl)),
            LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec!["index.html".to_string()],
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        &backend,
    );

    let resp = get(&addr, "/api/hello");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 200 "),
        "自签上游应可通: {resp}"
    );
    assert_eq!(
        header_value(&resp, "x-upstream-proto").as_deref(),
        Some("h2-tls"),
        "应确实走上游的 TLS+h2: {resp}"
    );
    assert_eq!(
        body(&resp),
        "scheme=https;path=/api/hello",
        "`:scheme` 必须是 https 且路径透传: {resp}"
    );
}

/// `verify: true` + 正确信任锚：证书链校验通过。
#[test]
fn tls_h2_with_verification_and_matching_ca_succeeds() {
    let cert = make_cert_pair("match");
    let backend = spawn_tls_h2_backend(&cert);
    let root = static_root();
    let addr = next_addr();
    let ssl = ProxyTlsConfig {
        verify: true,
        server_name: Some("localhost".to_string()),
        trusted_certificate: Some(cert.ca_pem_path.clone()),
    };
    spawn_server(
        &addr,
        vec![
            proxy_location("/api/", "tls_backend", Some(ssl)),
            LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec![],
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        &backend,
    );

    let resp = get(&addr, "/api/ok");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 200 "),
        "信任锚匹配时应通过: {resp}"
    );
    assert_eq!(body(&resp), "scheme=https;path=/api/ok");
}

/// `verify: true` + 不匹配的信任锚：502（上游证书不被信任）。
#[test]
fn tls_h2_with_verification_and_wrong_ca_returns_502() {
    let served = make_cert_pair("served");
    let other = make_cert_pair("other");
    let backend = spawn_tls_h2_backend(&served);
    let root = static_root();
    let addr = next_addr();
    let ssl = ProxyTlsConfig {
        verify: true,
        server_name: Some("localhost".to_string()),
        // 用另一套 CA 去校验：证书链必然不匹配。
        trusted_certificate: Some(other.ca_pem_path.clone()),
    };
    spawn_server(
        &addr,
        vec![
            proxy_location("/api/", "tls_backend", Some(ssl)),
            LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec![],
                    ..Default::default()
                }),
                ..Default::default()
            },
        ],
        &backend,
    );

    let resp = get(&addr, "/api/x");
    assert!(
        status_line(&resp).starts_with("HTTP/1.1 502 "),
        "证书不被信任应回 502: {resp}"
    );
}

/// `verify: true` 缺信任锚 / `ssl` 配在 `http_version: 1` 上：启动期即拒。
#[test]
fn invalid_proxy_tls_config_is_rejected_at_startup() {
    let root = static_root();

    let no_ca = {
        let ssl = ProxyTlsConfig {
            verify: true,
            server_name: Some("localhost".to_string()),
            trusted_certificate: None,
        };
        build_config(
            "127.0.0.1:20699",
            vec![proxy_location("/api/", "tls_backend", Some(ssl))],
            "127.0.0.1:1",
        )
    };
    let err = no_ca
        .validate()
        .err()
        .map(|e| e.to_string())
        .expect("缺信任锚应校验失败");
    assert!(err.contains("trusted_certificate"), "{err}");

    let http1 = {
        let mut loc = proxy_location("/api/", "tls_backend", Some(ProxyTlsConfig::default()));
        if let Some(p) = loc.proxy.as_mut() {
            p.http_version = Some(1);
        }
        let _ = &root;
        build_config("127.0.0.1:20699", vec![loc], "127.0.0.1:1")
    };
    let err = http1
        .validate()
        .err()
        .map(|e| e.to_string())
        .expect("ssl + http_version:1 应校验失败");
    assert!(err.contains("http_version"), "{err}");

    let bad_path = {
        let ssl = ProxyTlsConfig {
            verify: true,
            server_name: Some("localhost".to_string()),
            trusted_certificate: Some("/nonexistent/ca.pem".to_string()),
        };
        build_config(
            "127.0.0.1:20699",
            vec![proxy_location("/api/", "tls_backend", Some(ssl))],
            "127.0.0.1:1",
        )
    };
    let err = bad_path
        .validate()
        .err()
        .map(|e| e.to_string())
        .expect("CA 文件不存在应校验失败");
    assert!(err.contains("trusted_certificate"), "{err}");
}
