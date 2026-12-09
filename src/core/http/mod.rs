//! HTTP 请求/响应模型与解析。
//!
//! - [`Request`]：解析后的请求（方法、URI、版本、头），支持 keep-alive 判定。
//! - [`Response`]：可序列化的响应，头与 body 分离以便连接层按需发送
//!   （如 HEAD 请求省略 body、`Body::File` 走 sendfile 零拷贝）。
//! - [`parser`]：基于 `httparse` 的无状态请求解析。
//! - [`chunked`]：chunked 传输编码解码（请求体）。

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;

pub mod chunked;
pub mod parser;

/// HTTP 方法。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Method {
    Get,
    Head,
    Other(String),
}

impl Method {
    /// 由方法名字符串解析（供 parser 与 h2 请求转换复用）。
    pub(crate) fn parse(s: &str) -> Self {
        match s {
            "GET" => Method::Get,
            "HEAD" => Method::Head,
            other => Method::Other(other.to_string()),
        }
    }
}

/// 解析后的 HTTP 请求。
#[derive(Debug, Clone)]
pub struct Request {
    pub method: Method,
    pub uri: String,
    /// 次要版本号：0 => HTTP/1.0，1 => HTTP/1.1。
    pub version_minor: u8,
    headers: Vec<(String, String)>,
    /// 请求到达网关时使用的协议（`http` / `https`）。
    ///
    /// 由连接层在 TLS 连接上置为 `https`，反代据此填 `X-Forwarded-Proto`；
    /// 缺省 `http`，与「明文监听」的现状一致。
    scheme: String,
}

impl Request {
    /// 构造请求（供测试与内部构造使用）。
    pub fn new(
        method: Method,
        uri: String,
        version_minor: u8,
        headers: Vec<(String, String)>,
    ) -> Self {
        Self {
            method,
            uri,
            version_minor,
            headers,
            scheme: "http".to_string(),
        }
    }

    /// 请求到达时的协议（`http` / `https`）。
    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    /// 由连接层标记协议；TLS 连接置为 `https`。
    pub fn set_scheme(&mut self, scheme: &str) {
        self.scheme = scheme.to_string();
    }

    /// 按名称（大小写不敏感）查找请求头。
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// 设置请求头：已存在同名头（大小写不敏感）则替换，否则追加。
    ///
    /// 连接层用它注入 `X-Request-ID`，保证下游（代理 / access 日志 /
    /// 响应头）看到的是同一个值。
    pub fn set_header(&mut self, name: &str, value: &str) {
        match self
            .headers
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
        {
            Some((_, v)) => *v = value.to_string(),
            None => self.headers.push((name.to_string(), value.to_string())),
        }
    }

    /// 是否为 HEAD 请求。
    pub fn is_head(&self) -> bool {
        self.method == Method::Head
    }

    /// 判断连接是否可复用（keep-alive）。
    ///
    /// HTTP/1.1 默认保持，除非显式 `Connection: close`；
    /// HTTP/1.0 默认关闭，除非显式 `Connection: keep-alive`。
    pub fn keep_alive(&self) -> bool {
        let conn = self.header("connection");
        if self.version_minor == 0 {
            conn.map(|c| c.eq_ignore_ascii_case("keep-alive"))
                .unwrap_or(false)
        } else {
            !conn
                .map(|c| c.eq_ignore_ascii_case("close"))
                .unwrap_or(false)
        }
    }

    /// 解析 `Content-Length`，无该头返回 0。
    pub fn content_length(&self) -> usize {
        self.header("content-length")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(0)
    }

    /// 是否为 chunked 传输编码（`Transfer-Encoding: chunked`，大小写不敏感）。
    pub fn is_chunked(&self) -> bool {
        self.header("transfer-encoding")
            .map(|v| v.to_ascii_lowercase().contains("chunked"))
            .unwrap_or(false)
    }

    /// 是否声明 `Expect: 100-continue`（要求先收到 `100 Continue` 再发 body）。
    pub fn expects_continue(&self) -> bool {
        self.header("expect")
            .map(|v| v.to_ascii_lowercase().contains("100-continue"))
            .unwrap_or(false)
    }

    /// 是否请求 WebSocket 升级（`Upgrade: websocket`，大小写不敏感）。
    ///
    /// 命中后代理层将透传 `Upgrade` / `Connection` / `Sec-WebSocket-*` 头给
    /// 上游；上游回 `101 Switching Protocols` 时连接进入双向字节隧道。
    pub fn is_upgrade(&self) -> bool {
        self.header("upgrade")
            .map(|v| v.to_ascii_lowercase().contains("websocket"))
            .unwrap_or(false)
    }

    /// 请求体的传输方式。
    ///
    /// 按 RFC 7230，`Transfer-Encoding` 优先于 `Content-Length`；
    /// 无任何 body 界定头时视为 `Fixed(0)`。
    pub fn body_kind(&self) -> BodyKind {
        if self.is_chunked() {
            BodyKind::Chunked
        } else {
            BodyKind::Fixed(self.content_length())
        }
    }

    /// 全部请求头（原始顺序，名称未规范化大小写）。
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }
}

/// 请求体的传输方式。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    /// 按 `Content-Length` 定长读取（`0` 表示无 body）。
    Fixed(usize),
    /// chunked 传输编码，需解码。
    Chunked,
}

/// 响应体。
///
/// - [`Body::Bytes`]：内存字节（错误页、目录浏览、gzip 结果等）。
/// - [`Body::File`]：静态文件零拷贝传输，**携带已打开的句柄**（通常来自
///   `open_file_cache`），连接层直接 `sendfile` / `pread`，不再按路径重开。
/// - [`Body::TempFile`]：反向代理的大响应溢写到磁盘后的临时文件；语义同
///   `File`，但按路径打开且**发送完成后由连接层删除**（生命周期只到本次响应）。
#[derive(Debug, Clone)]
pub enum Body {
    Bytes(Vec<u8>),
    File {
        file: Arc<File>,
        offset: u64,
        length: u64,
    },
    TempFile {
        path: PathBuf,
        offset: u64,
        length: u64,
    },
}

impl Body {
    /// 响应体的字节长度（用于 `Content-Length`）。
    pub fn len(&self) -> u64 {
        match self {
            Body::Bytes(b) => b.len() as u64,
            Body::File { length, .. } | Body::TempFile { length, .. } => *length,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// 最小 HTTP 响应。
#[derive(Debug, Clone)]
pub struct Response {
    status: u16,
    reason: &'static str,
    headers: Vec<(String, String)>,
    body: Body,
    /// 显式 `Content-Length`（覆盖 body 实际长度）。
    ///
    /// 仅供 HEAD 这类"有 body 语义但不发 body"的场景：代理透传上游声明的
    /// 长度，而本地 body 为空。普通响应保持 `None`，由 body 长度推出。
    content_length: Option<u64>,
}

impl Response {
    /// 构造指定状态码的响应。
    pub fn new(status: u16) -> Self {
        Self {
            status,
            reason: reason_phrase(status),
            headers: Vec::new(),
            body: Body::Bytes(Vec::new()),
            content_length: None,
        }
    }

    /// 构造 `200 OK` 响应（便捷方法）。
    pub fn ok() -> Self {
        Self::new(200)
    }

    /// 追加响应头（同名头允许重复，语义由上层保证）。
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// 覆盖 `Content-Length`（HEAD 响应透传上游声明长度时使用）。
    pub fn content_length(mut self, len: u64) -> Self {
        self.content_length = Some(len);
        self
    }

    /// 本响应应输出的 `Content-Length`：显式覆盖值优先，否则取 body 实际长度。
    ///
    /// HTTP/1.x 序列化与 h2 路径共用此口径，避免两条路径对同一响应给出
    /// 不同的定界长度。
    pub fn declared_length(&self) -> u64 {
        self.content_length.unwrap_or_else(|| self.body.len())
    }

    /// 设置内存响应体。
    pub fn body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = Body::Bytes(body.into());
        self
    }

    /// 设置零拷贝文件响应体：已打开的句柄 `file` 从 `offset` 起 `length` 字节。
    ///
    /// 句柄由调用方（静态文件模块 / `open_file_cache`）负责打开与复用，
    /// 连接层不再回退到按路径 `open()`。
    pub fn body_file(mut self, file: Arc<File>, offset: u64, length: u64) -> Self {
        self.body = Body::File {
            file,
            offset,
            length,
        };
        self
    }

    /// 设置「发完即删」的临时文件响应体（代理大响应溢写用）。
    pub fn body_temp_file(mut self, path: PathBuf, offset: u64, length: u64) -> Self {
        self.body = Body::TempFile {
            path,
            offset,
            length,
        };
        self
    }

    /// 修改状态码（并同步原因短语）。
    ///
    /// `error_page` 的「保留原始错误码」口径就靠它：兜底页的 body / 头部不动，
    /// 只把状态码改回客户端应看到的那一个（否则会出现「502 状态 + OK 原因短语」
    /// 这种自相矛盾的响应行）。
    pub fn with_status(mut self, status: u16) -> Self {
        self.status = status;
        self.reason = reason_phrase(status);
        self
    }

    /// 批量追加响应头（用于代理透传后端响应头）。
    pub fn extend_headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.headers.extend(headers);
        self
    }

    pub fn status(&self) -> u16 {
        self.status
    }

    /// 全部响应头（只读）。
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    pub fn body_ref(&self) -> &Body {
        &self.body
    }

    /// 序列化响应头部分：状态行 + 头 + `Content-Length` + 空行（不含 body）。
    ///
    /// `Content-Length` 始终输出且只输出一次（body 为空时输出 0），保证
    /// keep-alive 下客户端能正确界定消息边界。调用方自行塞进来的
    /// `Content-Length` / `Transfer-Encoding` 一律丢弃——本实现自身负责
    /// 消息定界，透传上游的同名头会导致重复头（RFC 9112 §6.3 允许的重复
    /// 仅限"完全相同且逗号可合并"的情形，实际客户端如 wrk / Go 会直接判
    /// 响应非法）。
    pub fn head_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(256);
        out.extend_from_slice(format!("HTTP/1.1 {} {}\r\n", self.status, self.reason).as_bytes());
        for (name, value) in &self.headers {
            if is_framing_header(name) {
                continue;
            }
            out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
        }
        let len = self.declared_length();
        out.extend_from_slice(format!("Content-Length: {len}\r\n").as_bytes());
        out.extend_from_slice("\r\n".as_bytes());
        out
    }

    /// 序列化响应头，并在空行前插入 `Connection` 头。
    ///
    /// 连接层负责决定 keep-alive，故此处显式接收 `connection` 值。
    pub fn head_with_connection(&self, connection: &str) -> Vec<u8> {
        let mut head = self.head_bytes();
        // head_bytes 以 `\r\n\r\n` 结尾；去掉空行的 `\r\n`（保留末头的行尾），
        // 再插入 Connection 头与空行。
        head.truncate(head.len() - 2);
        head.extend_from_slice(format!("Connection: {connection}\r\n\r\n").as_bytes());
        head
    }
}

/// 是否为消息定界相关头（由 [`Response::head_bytes`] 统一输出）。
fn is_framing_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("content-length") || name.eq_ignore_ascii_case("transfer-encoding")
}

/// 状态码 → 标准原因短语。
fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        206 => "Partial Content",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        413 => "Payload Too Large",
        414 => "URI Too Long",
        416 => "Range Not Satisfiable",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        _ => "Unknown",
    }
}

/// WebSocket 升级后的隧道通道。
///
/// 上游已返回 `101 Switching Protocols`：`head` 为其原始响应头字节
/// （含 `Sec-WebSocket-Accept` 等，须原样透传），`upstream` 为已连接的
/// 上游 socket，`buffered` 为读完头后已预读的剩余字节（可能是首个帧）。
pub struct Upgrade {
    pub head: Vec<u8>,
    pub upstream: tokio::net::TcpStream,
    pub buffered: Vec<u8>,
}

/// location 处理结果：普通响应，或 WebSocket 升级（需连接层接管双向隧道）。
pub enum ServeOutcome {
    /// 普通响应（静态文件 / 普通代理 / return / stub_status 等）。
    Response(Response),
    /// 升级成功：连接层透传 101 头后进入 `copy_bidirectional` 隧道。
    Upgrade(Upgrade),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ok_response_serializes_status_line_and_length() {
        let head = Response::ok().body("OK").head_bytes();
        let text = String::from_utf8(head).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(text.contains("Content-Length: 2\r\n"));
        assert!(text.ends_with("\r\n\r\n"));
    }

    #[test]
    fn head_bytes_drops_caller_framing_headers() {
        // 调用方塞进来的 Content-Length / Transfer-Encoding 必须被丢弃：
        // 本实现自身负责消息定界，重复的 Content-Length 会让 wrk 等严格
        // 客户端直接判响应非法（历史上反代路径即因此零 QPS）。
        let resp = Response::ok()
            .header("Content-Length", "42")
            .header("Transfer-Encoding", "chunked")
            .body("abc");
        let text = String::from_utf8(resp.head_bytes()).unwrap();
        assert_eq!(text.matches("Content-Length").count(), 1, "{text}");
        assert!(text.contains("Content-Length: 3\r\n"), "{text}");
        assert!(
            !text.to_ascii_lowercase().contains("transfer-encoding"),
            "{text}"
        );
    }

    #[test]
    fn head_bytes_honours_explicit_content_length() {
        // HEAD：本地无 body，但需透传上游声明的长度。
        let resp = Response::ok().content_length(4096);
        let text = String::from_utf8(resp.head_bytes()).unwrap();
        assert!(text.contains("Content-Length: 4096\r\n"), "{text}");
    }

    #[test]
    fn reason_phrase_known_status() {
        assert_eq!(reason_phrase(200), "OK");
        assert_eq!(reason_phrase(404), "Not Found");
        assert_eq!(reason_phrase(206), "Partial Content");
    }

    #[test]
    fn keep_alive_rules() {
        let req = Request::new(Method::Get, "/".into(), 1, vec![]);
        assert!(req.keep_alive());

        let req_close = Request::new(
            Method::Get,
            "/".into(),
            1,
            vec![("Connection".into(), "close".into())],
        );
        assert!(!req_close.keep_alive());

        let req_10 = Request::new(Method::Get, "/".into(), 0, vec![]);
        assert!(!req_10.keep_alive());
    }

    #[test]
    fn body_kind_detection() {
        let mk = |headers: Vec<(&str, &str)>| {
            Request::new(
                Method::Other("POST".into()),
                "/".into(),
                1,
                headers
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .collect(),
            )
        };

        assert_eq!(mk(vec![]).body_kind(), BodyKind::Fixed(0));
        assert_eq!(
            mk(vec![("Content-Length", "42")]).body_kind(),
            BodyKind::Fixed(42)
        );
        assert_eq!(
            mk(vec![("Transfer-Encoding", "chunked")]).body_kind(),
            BodyKind::Chunked
        );
        // Transfer-Encoding 优先于 Content-Length。
        assert_eq!(
            mk(vec![
                ("Transfer-Encoding", "chunked"),
                ("Content-Length", "42"),
            ])
            .body_kind(),
            BodyKind::Chunked
        );
        // 大小写不敏感。
        assert_eq!(
            mk(vec![("transfer-encoding", "CHUNKED")]).body_kind(),
            BodyKind::Chunked
        );
    }

    #[test]
    fn expects_continue_detection() {
        let mk = |headers: Vec<(&str, &str)>| {
            Request::new(
                Method::Other("POST".into()),
                "/".into(),
                1,
                headers
                    .into_iter()
                    .map(|(k, v)| (k.into(), v.into()))
                    .collect(),
            )
        };

        assert!(!mk(vec![]).expects_continue());
        assert!(mk(vec![("Expect", "100-continue")]).expects_continue());
        assert!(mk(vec![("expect", "100-Continue")]).expects_continue());
    }
}
