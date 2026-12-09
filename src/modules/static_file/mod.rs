//! 静态文件服务模块。
//!
//! 职责：URI → 文件路径的安全解析、MIME 映射、目录索引、目录浏览
//! （autoindex）、ETag/Last-Modified 条件请求、Range 断点续传。
//! 文件内容：小于阈值的文件直接读入内存（避免 sendfile 系统调用开销），
//! 大文件走零拷贝 sendfile（见 `platform` 层与连接层的 `send_file`）。

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use tokio::fs;

use crate::core::config::{StaticConfig, parse_duration};
use crate::core::http::{Method, Request, Response};

mod open_cache;

pub use open_cache::{CachedFile, OpenFileCache, StatsSnapshot};

/// 小于该字节数的文件直接读入内存；大于等于则走 sendfile 零拷贝。
///
/// sendfile 对超小文件并不划算（open + sendfile + close 的系统调用开销
/// 高于一次 read），对齐 nginx `output_buffers` 的取舍思路。
const SENDFILE_THRESHOLD: u64 = 16 * 1024;

/// 静态文件服务配置的运行时载体。
#[derive(Debug, Clone)]
pub struct StaticFile {
    root: PathBuf,
    /// 启用 `disable_symlinks` 时用于比对的规范化 root。
    canonical_root: Option<PathBuf>,
    index: Vec<String>,
    autoindex: bool,
    /// `Cache-Control: max-age`；`None` 表示不输出该头。
    expires: Option<Duration>,
    /// 是否拒绝经符号链接逃出 root（对标 nginx `disable_symlinks on`）。
    disable_symlinks: bool,
    /// 打开文件句柄缓存（对标 nginx `open_file_cache`）；`None` 表示未启用，
    /// 每请求照常 `open()`。启用后热路径只剩一次内存查表。
    open_cache: Option<Arc<OpenFileCache>>,
}

impl StaticFile {
    /// 由配置构造运行时载体。
    pub fn from_config(config: &StaticConfig) -> Self {
        let root = PathBuf::from(&config.root);
        // 只在校验开启时才规范化 root（canonicalize 会走一次文件系统）。
        let canonical_root = config
            .disable_symlinks
            .then(|| std::fs::canonicalize(&root).ok())
            .flatten();
        Self {
            root,
            canonical_root,
            index: config.index.clone(),
            autoindex: config.autoindex,
            expires: config.expires.as_deref().and_then(parse_duration),
            disable_symlinks: config.disable_symlinks,
            open_cache: config
                .open_file_cache_params()
                .map(|params| Arc::new(OpenFileCache::new(params))),
        }
    }

    /// 打开文件缓存的计数器快照；未启用缓存时返回 `None`。
    ///
    /// 供 `stub_status` 与测试断言「真的没有每请求 open」用。
    pub fn open_cache_stats(&self) -> Option<StatsSnapshot> {
        self.open_cache.as_ref().map(|cache| cache.stats())
    }

    /// 同一个缓存句柄池的引用，供 `try_files` 的候选探测共用。
    ///
    /// 探测与真正服务必须看**同一份缓存**：否则探测刚 `stat` 过、随即
    /// 服务又 `open` 一次，等于把缓存省下的系统调用又还回去。
    pub(crate) fn open_cache_handle(&self) -> Option<Arc<OpenFileCache>> {
        self.open_cache.as_ref().map(Arc::clone)
    }

    /// 处理一个静态文件请求，返回响应。
    ///
    /// 仅处理 GET / HEAD，其余方法返回 405。
    pub async fn serve(&self, req: &Request) -> Response {
        if !matches!(req.method, Method::Get | Method::Head) {
            return Response::new(405).body("Method Not Allowed\n");
        }

        let uri_path = req.uri.split('?').next().unwrap_or("/");
        let Some(path) = resolve_path(&self.root, uri_path) else {
            return Response::new(403).body("Forbidden\n");
        };
        // 符号链接逃逸（`disable_symlinks` 开启时生效）。
        if !self.within_root(&path) {
            return Response::new(403).body("Forbidden\n");
        }

        match self.lookup(&path, matches!(req.method, Method::Get)).await {
            Lookup::Dir => self.serve_dir(req, &path).await,
            Lookup::File {
                stamp,
                cached,
                bytes,
            } => self.finish(req, &path, stamp, cached, bytes).await,
            Lookup::Missing => Response::new(404).body("Not Found\n"),
        }
    }

    /// 符号链接逃逸校验：`disable_symlinks` 开启时，规范化后的真实路径
    /// 必须仍在 root 之下（防止 root 内被植入了指向 `/etc` 之类的链接）。
    fn within_root(&self, path: &Path) -> bool {
        if !self.disable_symlinks {
            return true;
        }
        let Some(root) = &self.canonical_root else {
            // root 本身不可规范化（不存在/无权限）：一律拒绝，绝不放过。
            return false;
        };
        match std::fs::canonicalize(path) {
            Ok(real) => real.starts_with(root),
            Err(_) => false,
        }
    }

    /// 取一个路径的视图：目录、文件（元信息 + 可选内容 / 缓存句柄）、不存在。
    ///
    /// 缓存启用时优先走纯内存 `try_get`（valid 窗口内的稳定热点完全不进
    /// 线程池、不做系统调用），未命中再进 blocking 线程池 open。
    async fn lookup(&self, path: &Path, want_body: bool) -> Lookup {
        let Some(cache) = &self.open_cache else {
            return match load(path, want_body).await {
                Some(Loaded::Dir) => Lookup::Dir,
                Some(Loaded::File { meta, bytes }) => Lookup::File {
                    stamp: FileStamp::from_meta(&meta),
                    cached: None,
                    bytes,
                },
                None => Lookup::Missing,
            };
        };

        if let Some(entry) = cache.try_get(path) {
            return view(entry);
        }
        match open_via_cache(Arc::clone(cache), path.to_path_buf()).await {
            Ok(entry) => view(entry),
            Err(_) => Lookup::Missing,
        }
    }

    /// 目录处理：优先索引文件，其次目录浏览，否则 403。
    ///
    /// 无 index 且 `autoindex: false` 时回 **403**（对齐 nginx：目录存在但
    /// 不允许列表）。早期实现回 404，会把「目录存在但不让看」伪装成「不存在」，
    /// 与 nginx 行为不一致。
    async fn serve_dir(&self, req: &Request, dir: &Path) -> Response {
        let want_body = matches!(req.method, Method::Get);
        for name in &self.index {
            let candidate = dir.join(name);
            if !self.within_root(&candidate) {
                continue;
            }
            if let Lookup::File {
                stamp,
                cached,
                bytes,
            } = self.lookup(&candidate, want_body).await
            {
                return self.finish(req, &candidate, stamp, cached, bytes).await;
            }
        }
        if self.autoindex {
            return self.render_autoindex(req, dir).await;
        }
        Response::new(403).body("Forbidden\n")
    }

    /// 依 [`plan_response`](Self::plan_response) 的判定取内容，产出最终响应。
    ///
    /// 内容来源二选一：缓存句柄（`pread` / 直接 `sendfile`）或按路径重开；
    /// `preloaded` 是未启用缓存时 [`load`] 已顺带读入的小文件内容。
    async fn finish(
        &self,
        req: &Request,
        path: &Path,
        stamp: FileStamp,
        cached: Option<Arc<CachedFile>>,
        preloaded: Option<Vec<u8>>,
    ) -> Response {
        match self.plan_response(req, path, stamp) {
            Plan::Ready(response) => response,
            // HEAD 不发 body：用显式 Content-Length 回填文件长度，不必为了
            // 「算长度」把整个文件读进内存，也不必为它持有句柄。
            Plan::Head(response) => response.content_length(stamp.len),
            Plan::Content {
                response,
                offset,
                length,
            } => {
                // 小文件读内存（sendfile 对超小文件不划算），大文件零拷贝。
                if length <= SENDFILE_THRESHOLD {
                    if let Some(bytes) = preloaded {
                        return response.body(slice(&bytes, offset, length));
                    }
                    let bytes = match &cached {
                        Some(entry) => read_cached(Arc::clone(entry), offset, length).await,
                        None => read_at(path, offset, length).await,
                    };
                    return response.body(bytes);
                }
                match cached {
                    Some(entry) => response.body_file(entry.arc_file(), offset, length),
                    None => file_body(&response, path, offset, length),
                }
            }
        }
    }

    /// 响应规划：条件请求（304）+ Range（206/416）+ 是否发 body。
    ///
    /// 只依赖 [`FileStamp`]，因此缓存命中路径与按路径重开路径共用同一套
    /// 判定，不会出现「两条路径对同一请求给出不同响应头」的漂移。
    fn plan_response(&self, req: &Request, path: &Path, stamp: FileStamp) -> Plan {
        let etag = stamp.etag();
        let last_modified = stamp.modified.map(httpdate::fmt_http_date);

        // 条件请求：If-None-Match 优先于 If-Modified-Since。
        if let Some(inm) = req.header("if-none-match") {
            if inm.split(',').any(|t| t.trim() == etag) {
                return Plan::Ready(not_modified(etag, last_modified, self.expires));
            }
        } else if let (Some(ims), Some(modified)) =
            (req.header("if-modified-since"), stamp.modified)
        {
            if let Ok(since) = httpdate::parse_http_date(ims) {
                if modified <= since {
                    return Plan::Ready(not_modified(etag, last_modified, self.expires));
                }
            }
        }

        let mut response = Response::new(200)
            .header("Content-Type", mime_for(path))
            .header("Accept-Ranges", "bytes")
            .header("ETag", etag.as_str());
        if let Some(lm) = &last_modified {
            response = response.header("Last-Modified", lm.as_str());
        }
        // `expires`：显式声明缓存寿命，让浏览器/CDN 不必靠启发式猜。
        if let Some(ttl) = self.expires {
            response = response.header(
                "Cache-Control",
                format!("public, max-age={}", ttl.as_secs()),
            );
        }

        // Range 断点续传（单段）。
        match req.header("range").and_then(|r| parse_range(r, stamp.len)) {
            Some(RangeOutcome::Single(start, end)) => {
                let response = response.with_status(206).header(
                    "Content-Range",
                    format!("bytes {start}-{end}/{}", stamp.len),
                );
                Plan::Content {
                    response,
                    offset: start,
                    length: end - start + 1,
                }
            }
            Some(RangeOutcome::Unsatisfiable) => Plan::Ready(
                Response::new(416)
                    .header("Content-Range", format!("bytes */{}", stamp.len))
                    .body("Range Not Satisfiable\n"),
            ),
            None if matches!(req.method, Method::Head) => Plan::Head(response),
            None => Plan::Content {
                response,
                offset: 0,
                length: stamp.len,
            },
        }
    }

    /// 生成目录浏览 HTML。
    async fn render_autoindex(&self, req: &Request, dir: &Path) -> Response {
        let mut entries = Vec::new();
        if let Ok(mut read_dir) = fs::read_dir(dir).await {
            while let Ok(Some(entry)) = read_dir.next_entry().await {
                if let Some(name) = entry.file_name().to_str() {
                    entries.push(name.to_string());
                }
            }
        }
        entries.sort();

        let base = req.uri.split('?').next().unwrap_or("/");
        let base = base.trim_end_matches('/');
        // 请求 URI 完全由客户端控制：进 HTML 前必须转义，否则
        // `/%22%3E%3Cscript%3E` 这类路径就是存储型 XSS 的入口。
        let base_html = html_escape(base);

        let mut html =
            String::from("<!DOCTYPE html>\n<html>\n<head><meta charset=\"utf-8\"><title>Index of ");
        html.push_str(&base_html);
        html.push_str("</title></head>\n<body>\n<h1>Index of ");
        html.push_str(&base_html);
        html.push_str("</h1>\n<ul>\n");

        for name in entries {
            // href 做 URL 编码（空格 / 中文 / `#` / `?` 都会破坏链接），
            // 文本与属性再各自 HTML 转义（文件名里可以有 `<script>`）。
            let href = html_escape(&url_encode(&format!("{base}/{name}")));
            let text = html_escape(&name);
            html.push_str(&format!("<li><a href=\"{href}\">{text}</a></li>\n"));
        }
        html.push_str("</ul>\n</body>\n</html>\n");

        Response::new(200)
            .header("Content-Type", "text/html; charset=utf-8")
            .body(html)
    }
}

/// HTML 文本/属性转义（`& < > " '`）。
fn html_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for c in input.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            _ => out.push(c),
        }
    }
    out
}

/// 保守的 percent-encoding：只保留 RFC 3986 unreserved 字符与 `/`，
/// 其余一律 `%XX`（多字节 UTF-8 按字节编码）。
fn url_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// 构造 304 Not Modified 响应（带上与 200 一致的缓存头）。
fn not_modified(
    etag: String,
    last_modified: Option<String>,
    expires: Option<Duration>,
) -> Response {
    let mut resp = Response::new(304).header("ETag", etag.as_str());
    if let Some(lm) = last_modified {
        resp = resp.header("Last-Modified", lm.as_str());
    }
    if let Some(ttl) = expires {
        resp = resp.header(
            "Cache-Control",
            format!("public, max-age={}", ttl.as_secs()),
        );
    }
    resp
}

/// 将 URI 路径安全地解析为文件系统路径；越界（目录穿越）返回 `None`。
///
/// 策略：对 URI 做 percent-decoding 后逐段拼接，`.` 忽略；`..` 若已在
/// `root` 处再回退（即试图穿越 root）则拒绝，否则回退到上一级目录。
///
/// `try_files` 的候选探测复用同一套解析，保证「探测」与「实际服务」
/// 对同一个 URI 拼出同一条路径（两套实现一旦漂移，就会出现「探测命中
/// 却服务 404」的诡异行为）。
pub(crate) fn resolve_path(root: &Path, uri_path: &str) -> Option<PathBuf> {
    let decoded = percent_decode(uri_path);
    let relative = decoded.trim_start_matches('/');

    let mut path = root.to_path_buf();
    for seg in relative.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                // 已在 root 时无法再回退，视为越界尝试。
                if path == root {
                    return None;
                }
                path.pop();
            }
            s => path.push(s),
        }
    }
    Some(path)
}

/// percent-decoding：`%XX` → 字节；非法序列保留原样。
fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                out.push(hi * 16 + lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// 依据扩展名返回 MIME 类型。
fn mime_for(path: &Path) -> &'static str {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| e.to_ascii_lowercase());
    match ext.as_deref() {
        Some("html") | Some("htm") => "text/html; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("js") | Some("mjs") => "application/javascript; charset=utf-8",
        Some("json") => "application/json",
        Some("png") => "image/png",
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("svg") => "image/svg+xml",
        Some("ico") => "image/x-icon",
        Some("txt") => "text/plain; charset=utf-8",
        Some("md") => "text/markdown; charset=utf-8",
        Some("xml") => "application/xml",
        Some("pdf") => "application/pdf",
        Some("wasm") => "application/wasm",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("ttf") => "font/ttf",
        Some("mp4") => "video/mp4",
        Some("mp3") => "audio/mpeg",
        Some("webp") => "image/webp",
        _ => "application/octet-stream",
    }
}

/// 文件元信息快照：响应头与条件请求只依赖这几个字段。
///
/// 缓存命中路径只有句柄与打开时的快照（没有 `Metadata`），故二者统一到
/// 这个载体上，避免同一份判定逻辑写两遍。
#[derive(Debug, Clone, Copy)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
}

impl FileStamp {
    fn from_meta(meta: &std::fs::Metadata) -> Self {
        Self {
            len: meta.len(),
            modified: meta.modified().ok(),
        }
    }

    /// 基于 mtime(ns) + size 生成 ETag（缓存路径与 stat 路径同口径）。
    fn etag(&self) -> String {
        let nanos = self
            .modified
            .and_then(|t| t.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("\"{nanos:x}-{:x}\"", self.len)
    }
}

/// [`StaticFile::lookup`] 的结果。
enum Lookup {
    Dir,
    File {
        stamp: FileStamp,
        /// 缓存启用且命中时携带的已打开句柄。
        cached: Option<Arc<CachedFile>>,
        /// 未启用缓存时 [`load`] 顺带读入的小文件内容。
        bytes: Option<Vec<u8>>,
    },
    Missing,
}

/// [`StaticFile::plan_response`] 的判定结果。
enum Plan {
    /// 304 / 416 等已完整构造、无需内容来源的响应。
    Ready(Response),
    /// HEAD：body 语义由 `Content-Length` 表达，不实际发送。
    Head(Response),
    /// 需要发送文件内容的 `[offset, offset+length)` 区间。
    Content {
        response: Response,
        offset: u64,
        length: u64,
    },
}

/// 把缓存条目转成 [`Lookup`]：目录交给 autoindex 路径，文件带上句柄。
fn view(entry: Arc<CachedFile>) -> Lookup {
    if entry.is_dir() {
        return Lookup::Dir;
    }
    Lookup::File {
        stamp: FileStamp {
            len: entry.len(),
            modified: entry.modified_time(),
        },
        cached: Some(entry),
        bytes: None,
    }
}

/// 进 blocking 线程池取缓存句柄（`open` / `stat` 不做在 runtime 线程上）。
async fn open_via_cache(
    cache: Arc<OpenFileCache>,
    path: PathBuf,
) -> std::io::Result<Arc<CachedFile>> {
    match tokio::task::spawn_blocking(move || cache.get_or_open(&path)).await {
        Ok(result) => result,
        Err(e) => Err(std::io::Error::other(e)),
    }
}

/// 从缓存句柄 `pread` 一个区间（同样放到 blocking 线程池）。
async fn read_cached(entry: Arc<CachedFile>, offset: u64, length: u64) -> Vec<u8> {
    let want = length as usize;
    tokio::task::spawn_blocking(move || entry.read_range(offset, want).unwrap_or_default())
        .await
        .unwrap_or_default()
}

/// Range 解析结果。
#[derive(Debug, PartialEq, Eq)]
enum RangeOutcome {
    /// 单段：`(start, end)`，均含。
    Single(u64, u64),
    /// 范围无法满足（如 start 越界）。
    Unsatisfiable,
}

/// 解析 `Range: bytes=...` 头；无该头或格式非法返回 `None`。
///
/// 仅支持单段，多段（含逗号）视为不支持返回 `None`（按 200 全量处理）。
fn parse_range(header: &str, file_len: u64) -> Option<RangeOutcome> {
    let spec = header.trim().strip_prefix("bytes=")?;
    if spec.contains(',') {
        return None; // 多段 Range，M1 不支持，回退全量。
    }
    let (start_str, end_str) = spec.split_once('-')?;

    if start_str.is_empty() {
        // 后缀形式：bytes=-N，取最后 N 字节。
        let suffix: u64 = end_str.trim().parse().ok()?;
        if suffix == 0 {
            return Some(RangeOutcome::Unsatisfiable);
        }
        let start = file_len.saturating_sub(suffix);
        return Some(RangeOutcome::Single(start, file_len - 1));
    }

    let start: u64 = start_str.trim().parse().ok()?;
    if start >= file_len {
        return Some(RangeOutcome::Unsatisfiable);
    }
    let end = if end_str.trim().is_empty() {
        file_len - 1
    } else {
        end_str.trim().parse::<u64>().ok()?.min(file_len - 1)
    };
    if end < start {
        return Some(RangeOutcome::Unsatisfiable);
    }
    Some(RangeOutcome::Single(start, end))
}

/// 读取文件指定区间（`start` 起 `length` 字节）到内存，用于小文件/小 Range。
async fn read_at(path: &Path, start: u64, length: u64) -> Vec<u8> {
    let data = fs::read(path).await.unwrap_or_default();
    slice(&data, start, length)
}

/// 构造大文件零拷贝响应：打开句柄随响应交给连接层，避免二次 `open()`。
///
/// 打开失败视为文件已消失，回 `404`（原实现是延迟到发送阶段失败并断开
/// 连接，语义更粗且会给客户端一个残缺的 200）。
fn file_body(response: &Response, path: &Path, offset: u64, length: u64) -> Response {
    match std::fs::File::open(path) {
        Ok(file) => response.clone().body_file(Arc::new(file), offset, length),
        Err(_) => Response::new(404).body("Not Found\n"),
    }
}

/// 从已读入内容中切出区间（越界部分截断）。
fn slice(data: &[u8], start: u64, length: u64) -> Vec<u8> {
    let begin = (start as usize).min(data.len());
    let end = (start.saturating_add(length) as usize).min(data.len());
    data[begin..end].to_vec()
}

/// [`load`] 的结果：目录、文件（含可选内容），或不存在。
enum Loaded {
    Dir,
    File {
        meta: std::fs::Metadata,
        /// 小文件且调用方需要 body 时为 `Some`。
        bytes: Option<Vec<u8>>,
    },
}

/// 一次 blocking 调用取回 `stat` 与小文件内容。
///
/// `tokio::fs` 的每次调用都要把闭包投递到 blocking 线程池、再唤醒 reactor：
/// 原来 `metadata` + `read` 两次调用就是两次完整往返，压测下 futex 占满是
/// 静态路径只有纯内存响应 1/5 的主因。合并成一次后单个请求只剩一次往返。
fn load_blocking(path: PathBuf, want_body: bool) -> Option<Loaded> {
    let meta = std::fs::metadata(&path).ok()?;
    if meta.is_dir() {
        return Some(Loaded::Dir);
    }
    let bytes = if want_body && meta.is_file() && meta.len() <= SENDFILE_THRESHOLD {
        // 与旧行为一致：读失败按空 body 处理。
        Some(std::fs::read(&path).unwrap_or_default())
    } else {
        None
    };
    Some(Loaded::File { meta, bytes })
}

/// [`load_blocking`] 的异步外壳。
async fn load(path: &Path, want_body: bool) -> Option<Loaded> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || load_blocking(path, want_body))
        .await
        .ok()
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_decode_basic() {
        assert_eq!(percent_decode("/a%20b/c"), "/a b/c");
        assert_eq!(percent_decode("%E4%B8%AD"), "中");
        assert_eq!(percent_decode("100%"), "100%");
    }

    #[test]
    fn resolve_path_joins_under_root() {
        let root = Path::new("/var/www");
        assert_eq!(
            resolve_path(root, "/css/app.css").unwrap(),
            Path::new("/var/www/css/app.css")
        );
        // 子目录内回退是允许的。
        assert_eq!(
            resolve_path(root, "/css/../app.css").unwrap(),
            Path::new("/var/www/app.css")
        );
        // 直接越过 root 的回退被拒绝。
        assert!(resolve_path(root, "/../etc/passwd").is_none());
    }

    #[test]
    fn resolve_path_rejects_escape() {
        let root = Path::new("/var/www");
        assert!(resolve_path(root, "/../../etc/passwd").is_none());
    }

    #[test]
    fn mime_lookup_by_extension() {
        assert_eq!(mime_for(Path::new("a.html")), "text/html; charset=utf-8");
        assert_eq!(mime_for(Path::new("a.PNG")), "image/png");
        assert_eq!(mime_for(Path::new("noext")), "application/octet-stream");
    }

    #[test]
    fn range_parsing() {
        assert_eq!(
            parse_range("bytes=0-99", 1000),
            Some(RangeOutcome::Single(0, 99))
        );
        assert_eq!(
            parse_range("bytes=500-", 1000),
            Some(RangeOutcome::Single(500, 999))
        );
        assert_eq!(
            parse_range("bytes=-100", 1000),
            Some(RangeOutcome::Single(900, 999))
        );
        assert_eq!(
            parse_range("bytes=1000-", 1000),
            Some(RangeOutcome::Unsatisfiable)
        );
        assert_eq!(parse_range("bytes=0-1,5-9", 1000), None);
        assert_eq!(parse_range("items=0-1", 1000), None);
    }

    #[test]
    fn escapes_html_specials() {
        assert_eq!(
            html_escape("<script>alert(\"x\")&'</script>"),
            "&lt;script&gt;alert(&quot;x&quot;)&amp;&#x27;&lt;/script&gt;"
        );
        // 正常文件名不应被改动。
        assert_eq!(html_escape("a b-c_d.txt"), "a b-c_d.txt");
    }

    #[test]
    fn url_encodes_unreserved_only() {
        assert_eq!(url_encode("/a b#c?.txt"), "/a%20b%23c%3F.txt");
        // 多字节 UTF-8 按字节编码。
        assert_eq!(url_encode("/中"), "/%E4%B8%AD");
        assert_eq!(url_encode("/a-b_c.d~e/f"), "/a-b_c.d~e/f");
    }
}
