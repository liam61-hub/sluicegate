//! HTTP 请求解析：基于 `httparse` 的零拷贝请求行/头解析。
//!
//! 只做「请求行 + 头」的解析，body 的跳过由连接循环负责（见 `core::event`）。
//! 解析器无状态：每次对完整字节切片调用，返回请求 + 头结束偏移，剩余字节
//! 由调用方自行管理，避免内部缓冲与连接生命周期耦合。

use super::{Method, Request};
use httparse::Status;

/// 一次解析尝试的结果。
#[derive(Debug)]
pub enum ParseResult {
    /// 已解析出完整请求；元组第二个元素为「头结束处的字节偏移」（不含 body）。
    Complete(Request, usize),
    /// 数据不完整，需要继续读入更多字节。
    Partial,
    /// 协议错误，连接应关闭。
    Error(&'static str),
}

/// 解析一个完整的 HTTP 请求（请求行 + 头），返回请求与头结束偏移。
///
/// 要求 `buf` 至少包含完整的请求行与头；若数据不足返回 [`ParseResult::Partial`]。
pub fn parse(buf: &[u8]) -> ParseResult {
    let mut headers = [httparse::EMPTY_HEADER; 64];
    let mut req = httparse::Request::new(&mut headers);

    match req.parse(buf) {
        Ok(Status::Complete(offset)) => {
            let method = req
                .method
                .map(Method::parse)
                .unwrap_or(Method::Other(String::new()));
            let uri = req.path.unwrap_or("/").to_string();
            let version_minor = req.version.unwrap_or(1);

            // 先取出头数量，避免 `req`（持有 headers 的可变借用）与
            // `headers` 的不可变借用在同一表达式内冲突。
            let header_count = req.headers.len();
            let header_vec = headers[..header_count]
                .iter()
                .map(|h| {
                    (
                        h.name.to_string(),
                        String::from_utf8_lossy(h.value).into_owned(),
                    )
                })
                .collect();

            ParseResult::Complete(Request::new(method, uri, version_minor, header_vec), offset)
        }
        Ok(Status::Partial) => ParseResult::Partial,
        Err(e) => ParseResult::Error(match e {
            httparse::Error::TooManyHeaders => "请求头数量过多",
            httparse::Error::Version => "HTTP 版本不支持",
            _ => "请求解析失败",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_simple_get() {
        let raw = b"GET /index.html HTTP/1.1\r\nHost: example.com\r\n\r\n";
        match parse(raw) {
            ParseResult::Complete(req, offset) => {
                assert_eq!(req.method, Method::Get);
                assert_eq!(req.uri, "/index.html");
                assert_eq!(req.version_minor, 1);
                assert_eq!(req.header("host"), Some("example.com"));
                assert_eq!(offset, raw.len());
            }
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }

    #[test]
    fn returns_partial_for_incomplete() {
        let raw = b"GET / HTTP/1.1\r\nHost: exa";
        assert!(matches!(parse(raw), ParseResult::Partial));
    }

    #[test]
    fn header_lookup_is_case_insensitive() {
        let raw = b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n";
        match parse(raw) {
            ParseResult::Complete(req, _) => {
                assert_eq!(req.header("CONNECTION"), Some("keep-alive"));
                assert!(req.keep_alive());
            }
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }

    #[test]
    fn rejects_bad_request_line() {
        let raw = b"NOT A VALID REQUEST\r\n\r\n";
        assert!(matches!(parse(raw), ParseResult::Error(_)));
    }
}
