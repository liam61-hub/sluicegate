//! TLS 终止模块。
//!
//! 职责：从 PEM 文件加载证书链与私钥，构建 rustls [`TlsAcceptor`]。
//! 证书「热加载」由 SIGHUP 热重载机制天然承接——reload 时重新编译
//! binding 并重建 acceptor，旧连接继续持有旧 acceptor 自然排空。
//!
//! 自 M3 起支持 SNI 多证书：多个 `server` 共享同一 `listen` 地址时，
//! 按 ClientHello 的 server_name 选择证书，未命中回退默认证书。

use std::collections::HashMap;
use std::fs::File;
use std::io::BufReader;
use std::sync::Arc;

use rustls::crypto::ring::sign::any_supported_type;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use tokio_rustls::TlsAcceptor;

use crate::core::config::TlsConfig;

/// TLS 握手中宣告的 ALPN 协议列表（按优先级）。
///
/// 客户端协商到 `h2` 时走 HTTP/2 多路复用管线，否则回退 HTTP/1.x——
/// 对标 nginx 对 TLS 监听默认启用 `http2`，明文监听不提供 h2c。
fn alpn_protocols() -> Vec<Vec<u8>> {
    vec![b"h2".to_vec(), b"http/1.1".to_vec()]
}

/// 构建 rustls acceptor；加载失败返回带上下文的错误串。
///
/// `http2` 为 true 时启用 ALPN 协商（`h2` 优先，`http/1.1` 回退）。
pub fn build_acceptor(config: &TlsConfig, http2: bool) -> Result<TlsAcceptor, String> {
    // 确保 crypto provider 已安装（幂等，重复安装返回 Err 但无副作用）。
    let _ = rustls::crypto::ring::default_provider().install_default();

    let certs = load_certs(&config.cert)?;
    let key = load_key(&config.key)?;

    let mut server = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| format!("构建 TLS 配置失败: {e}"))?;
    if http2 {
        server.alpn_protocols = alpn_protocols();
    }

    Ok(TlsAcceptor::from(Arc::new(server)))
}

/// 构建支持 SNI 多证书的 acceptor。
///
/// `default_config` 作为「无 SNI / server_name 未命中」时的回退证书；
/// `named` 为其余 `(server_name, tls 配置)` 列表。全部证书链与私钥在
/// 启动期加载校验，握手期仅做内存查表，无 I/O。
///
/// `http2` 为 true 时启用 ALPN 协商（`h2` 优先，`http/1.1` 回退）。
pub fn build_sni_acceptor(
    default_config: &TlsConfig,
    named: &[(String, TlsConfig)],
    http2: bool,
) -> Result<TlsAcceptor, String> {
    let _ = rustls::crypto::ring::default_provider().install_default();

    let default = Arc::new(load_certified_key(
        &default_config.cert,
        &default_config.key,
    )?);
    let mut certs = HashMap::new();
    for (name, cfg) in named {
        let key = load_certified_key(&cfg.cert, &cfg.key)?;
        certs.insert(name.clone(), Arc::new(key));
    }

    let resolver = Arc::new(SniResolver { default, certs });
    let mut server = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_cert_resolver(resolver);
    if http2 {
        server.alpn_protocols = alpn_protocols();
    }

    Ok(TlsAcceptor::from(Arc::new(server)))
}

/// SNI 证书解析器：按 ClientHello 的 server_name 查表，未命中回退默认证书。
#[derive(Debug)]
struct SniResolver {
    default: Arc<CertifiedKey>,
    certs: HashMap<String, Arc<CertifiedKey>>,
}

impl ResolvesServerCert for SniResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        let key = client_hello
            .server_name()
            .and_then(|name| self.certs.get(name).cloned())
            .unwrap_or_else(|| Arc::clone(&self.default));
        Some(key)
    }
}

/// 从 PEM 文件加载证书链（服务端证书 + 可选中间证书）。
fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>, String> {
    let file = File::open(path).map_err(|e| format!("读取证书文件 `{path}` 失败: {e}"))?;
    let mut reader = BufReader::new(file);
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut reader)
        .collect::<Result<_, _>>()
        .map_err(|e| format!("解析证书 `{path}` 失败: {e}"))?;
    if certs.is_empty() {
        return Err(format!("证书文件 `{path}` 未包含任何证书"));
    }
    Ok(certs)
}

/// 从 PEM 文件加载私钥（PKCS#8 / PKCS#1 / SEC1 自动识别）。
fn load_key(path: &str) -> Result<PrivateKeyDer<'static>, String> {
    let file = File::open(path).map_err(|e| format!("读取私钥文件 `{path}` 失败: {e}"))?;
    let mut reader = BufReader::new(file);
    let key = rustls_pemfile::private_key(&mut reader)
        .map_err(|e| format!("解析私钥 `{path}` 失败: {e}"))?
        .ok_or_else(|| format!("私钥文件 `{path}` 未包含私钥"))?;
    Ok(key)
}

/// 加载证书链 + 私钥，组装为 rustls [`CertifiedKey`]（SNI 解析器用）。
fn load_certified_key(cert_path: &str, key_path: &str) -> Result<CertifiedKey, String> {
    let certs = load_certs(cert_path)?;
    let key = load_key(key_path)?;
    let signing_key =
        any_supported_type(&key).map_err(|e| format!("私钥 `{key_path}` 不兼容: {e}"))?;
    Ok(CertifiedKey::new(certs, signing_key))
}
