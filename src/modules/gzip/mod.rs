//! gzip 压缩模块。
//!
//! 按 MIME 白名单 + 最小长度阈值，对响应体做 gzip 压缩，注入
//! `Content-Encoding: gzip` 与 `Vary: Accept-Encoding`。仅压缩内存
//! [`Body::Bytes`]（小文件、代理响应、错误页、目录浏览）；`Body::File`
//! 走 sendfile 零拷贝的大文件跳过压缩（对齐 nginx `gzip` 对 sendfile
//! 的取舍，预压缩文件由后续 `gzip_static` 承担）。

use std::io::Write;

use flate2::Compression;
use flate2::write::GzEncoder;

use crate::core::config::GzipConfig;
use crate::core::http::{Body, Request, Response};

/// gzip 压缩器运行时载体。
#[derive(Debug, Clone)]
pub struct Gzip {
    enabled: bool,
    min_length: usize,
    types: Vec<String>,
    level: u32,
}

impl Gzip {
    /// 从配置构造；`None` 表示未启用 gzip。
    pub fn new(config: Option<&GzipConfig>) -> Option<Self> {
        let config = config?;
        if !config.enabled {
            return None;
        }
        Some(Self {
            enabled: true,
            min_length: config.min_length,
            types: config.types.clone(),
            level: config.level.clamp(0, 9),
        })
    }

    /// 判断某个响应是否应被压缩。
    fn should_compress(&self, content_type: &str, length: usize, accepts_gzip: bool) -> bool {
        if !self.enabled || !accepts_gzip || length < self.min_length {
            return false;
        }
        // 无白名单 => 压缩所有类型；有白名单 => 匹配 media type（忽略 charset 等参数）。
        if self.types.is_empty() {
            return true;
        }
        let media_type = content_type.split(';').next().unwrap_or("").trim();
        self.types.iter().any(|t| {
            if t.ends_with('/') {
                media_type.starts_with(t)
            } else {
                media_type.eq_ignore_ascii_case(t)
            }
        })
    }

    /// 压缩响应体（若命中条件），返回压缩后的新响应；不命中则原样返回。
    pub fn apply(&self, req: &Request, response: Response) -> Response {
        // 无 body 或有特殊语义的状态码不压缩：304 无 body；206 是分段响应，
        // 压缩会破坏 `Content-Range` 与分段语义。
        if matches!(response.status(), 304 | 206) {
            return response;
        }

        // 上游/静态已声明过编码（如后端自己 gzip 了）：绝不能再压一遍，
        // 否则会产生两层编码却只标一个 `Content-Encoding`，客户端解出乱码。
        if response
            .headers()
            .iter()
            .any(|(n, _)| n.eq_ignore_ascii_case("content-encoding"))
        {
            return response;
        }

        let accepts_gzip = req
            .header("accept-encoding")
            .map(|v| v.to_ascii_lowercase().contains("gzip"))
            .unwrap_or(false);

        let content_type = response
            .headers()
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case("content-type"))
            .map(|(_, v)| v.clone())
            .unwrap_or_default();

        // 仅压缩内存 body；文件 body（sendfile）跳过。
        let Body::Bytes(data) = response.body_ref() else {
            return response;
        };

        if !self.should_compress(&content_type, data.len(), accepts_gzip) {
            return response;
        }

        let compressed = match gzip_compress(data, self.level) {
            Ok(c) => c,
            Err(_) => return response, // 压缩失败不阻塞响应。
        };

        // `Vary` 是缓存正确性的关键（同一 URL 的压缩/未压缩两份响应），
        // 上游已声明过就不重复追加。
        let has_vary = response.headers().iter().any(|(n, v)| {
            n.eq_ignore_ascii_case("vary") && v.to_ascii_lowercase().contains("accept-encoding")
        });

        let response = response.header("Content-Encoding", "gzip").body(compressed);
        if has_vary {
            response
        } else {
            response.header("Vary", "Accept-Encoding")
        }
    }
}

/// 对字节做 gzip 压缩（带最小头部）。
fn gzip_compress(data: &[u8], level: u32) -> std::io::Result<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::new(level));
    encoder.write_all(data)?;
    encoder.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::config::GzipConfig;
    use crate::core::http::Method;
    use flate2::read::GzDecoder;
    use std::io::Read;

    fn make_req(accept: Option<&str>) -> Request {
        Request::new(
            Method::Get,
            "/".into(),
            1,
            accept
                .map(|v| vec![("Accept-Encoding".to_string(), v.to_string())])
                .unwrap_or_default(),
        )
    }

    fn make_gzip() -> Gzip {
        Gzip::new(Some(&GzipConfig {
            enabled: true,
            min_length: 10,
            types: vec!["text/html".to_string()],
            level: 6,
        }))
        .unwrap()
    }

    fn make_text_response() -> Response {
        Response::ok()
            .header("Content-Type", "text/html; charset=utf-8")
            .body("a".repeat(100))
    }

    #[test]
    fn compresses_html_when_accept_gzip() {
        let gzip = make_gzip();
        let req = make_req(Some("gzip, deflate"));
        let resp = gzip.apply(&req, make_text_response());
        assert!(resp.headers().iter().any(|(n, _)| n == "Content-Encoding"));
        // 压缩后 body 可被 gzip 解压还原。
        let Body::Bytes(data) = resp.body_ref() else {
            panic!("应压缩为 Bytes");
        };
        let mut decoder = GzDecoder::new(&data[..]);
        let mut out = String::new();
        decoder.read_to_string(&mut out).unwrap();
        assert_eq!(out, "a".repeat(100));
    }

    #[test]
    fn skips_when_no_accept_gzip() {
        let gzip = make_gzip();
        let req = make_req(None);
        let resp = gzip.apply(&req, make_text_response());
        assert!(!resp.headers().iter().any(|(n, _)| n == "Content-Encoding"));
    }

    #[test]
    fn skips_when_too_small() {
        let gzip = make_gzip();
        let req = make_req(Some("gzip"));
        let resp = gzip.apply(
            &req,
            Response::ok()
                .header("Content-Type", "text/html")
                .body("tiny"),
        );
        assert!(!resp.headers().iter().any(|(n, _)| n == "Content-Encoding"));
    }

    #[test]
    fn skips_non_whitelisted_mime() {
        let gzip = make_gzip();
        let req = make_req(Some("gzip"));
        let resp = gzip.apply(
            &req,
            Response::ok()
                .header("Content-Type", "application/json")
                .body("x".repeat(100)),
        );
        assert!(!resp.headers().iter().any(|(n, _)| n == "Content-Encoding"));
    }

    #[test]
    fn disabled_gzip_returns_none() {
        assert!(
            Gzip::new(Some(&GzipConfig {
                enabled: false,
                min_length: 0,
                types: vec![],
                level: 6,
            }))
            .is_none()
        );
    }
}
