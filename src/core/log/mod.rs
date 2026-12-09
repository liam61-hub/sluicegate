//! 日志：结构化 error 日志初始化 + access 日志落盘。
//!
//! - error 日志：`tracing-subscriber` 输出到 stderr；若配置 `log.error`
//!   路径则同时追加写入该文件，级别由 `RUST_LOG` 环境变量控制（默认 `info`）。
//! - access 日志：追加写入 `access.log`，格式可配（`$remote_addr` /
//!   `$request` / `$status` / `$request_time` 变量）。

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};

use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// error 日志的文件写入器（全局唯一，供 SIGUSR1 重开）。
static ERROR_LOG: OnceLock<SharedFile> = OnceLock::new();

/// 可重开的共享文件写入器。
///
/// tracing 的 `with_writer` 在初始化时就把 writer 固定进 subscriber，故不能
/// 像 access 日志那样持有 `File` 再整体替换。这里把 `File` 放进
/// `Arc<Mutex<_>>`：重开只替换锁内的句柄，subscriber 持有的 writer 不变。
#[derive(Clone)]
pub struct SharedFile {
    file: Arc<Mutex<std::fs::File>>,
    path: Arc<PathBuf>,
}

impl SharedFile {
    fn open(path: &str) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            file: Arc::new(Mutex::new(file)),
            path: Arc::new(PathBuf::from(path)),
        })
    }

    /// 重新打开日志文件：旧句柄被替换后关闭，之后的写入落到新文件。
    fn reopen(&self) -> io::Result<()> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&*self.path)?;
        let mut guard = self.file.lock().unwrap_or_else(|e| e.into_inner());
        *guard = file;
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, std::fs::File> {
        self.file.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// `MakeWriter` 返回的 guard：每次写日志时取锁，避免多线程写乱行。
pub struct SharedFileGuard<'a>(std::sync::MutexGuard<'a, std::fs::File>);

impl Write for SharedFileGuard<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl<'a> MakeWriter<'a> for SharedFile {
    type Writer = SharedFileGuard<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        SharedFileGuard(self.lock())
    }
}

/// 重开 error 日志文件（收到 `SIGUSR1` 时调用）。
///
/// 未配置 `log.error`（或初始化失败回退到 stderr）时返回 `None`。
pub fn reopen_error_log() -> Option<io::Result<()>> {
    ERROR_LOG.get().map(SharedFile::reopen)
}

/// 初始化全局 error 日志订阅器。
///
/// `error_path` 为可选落盘路径：提供则 error 日志同时写入 stderr 与该文件，
/// 打开失败仅告警并回退为 stderr-only。幂等失败：若已初始化（如测试中
/// 多次调用）则忽略重复初始化错误。
pub fn init(error_path: Option<&str>) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    if let Some(path) = error_path {
        match SharedFile::open(path) {
            Ok(file) => {
                let stderr_layer = tracing_subscriber::fmt::layer().with_target(false);
                let file_layer = tracing_subscriber::fmt::layer()
                    .with_writer(file.clone())
                    .with_target(false)
                    .with_ansi(false);
                // 供 SIGUSR1 重开；首次 init 生效，重复调用忽略。
                let _ = ERROR_LOG.set(file);
                let _ = tracing_subscriber::registry()
                    .with(filter)
                    .with(stderr_layer)
                    .with(file_layer)
                    .try_init();
                return;
            }
            Err(e) => {
                eprintln!("警告: 打开 error 日志文件 `{path}` 失败: {e}");
            }
        }
    }

    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();
}

/// access 日志条目。
#[derive(Debug)]
pub struct AccessEntry {
    pub remote_addr: String,
    pub request: String,
    pub status: String,
    pub request_time: String,
    /// 请求 ID：客户端提供（合法时）或网关生成，与上游 `X-Request-ID` 一致。
    pub request_id: String,
}

/// access 日志写入器（追加模式，格式可配）。
pub struct AccessLogger {
    path: String,
    format: String,
    file: Mutex<std::fs::File>,
}

impl AccessLogger {
    /// 打开（或创建）access 日志文件。
    pub fn new(path: &str, format: &str) -> io::Result<Self> {
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        Ok(Self {
            path: path.to_string(),
            format: format.to_string(),
            file: Mutex::new(file),
        })
    }

    /// 重新打开日志文件（收到 `SIGUSR1` 时调用），配合 logrotate 做轮转。
    ///
    /// 只重开不截断：旧 fd 由 `Mutex` 内的 `File` 替换后关闭，新写入落到
    /// 新文件，轮转期间的日志不丢。
    pub fn reopen(&self) -> io::Result<()> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        if let Ok(mut guard) = self.file.lock() {
            *guard = file;
        }
        Ok(())
    }

    /// 写一条 access 日志（按配置格式替换变量）。
    pub fn log(&self, entry: &AccessEntry) {
        // 请求行里可以塞 CR/LF：不处理就能伪造整行日志（log forging）。
        let line = sanitize(&render(&self.format, entry));
        if let Ok(mut file) = self.file.lock() {
            let _ = writeln!(file, "{line}");
        }
    }
}

/// 把控制字符（CR / LF / TAB 等）压成空格，保证一条日志只占一行。
fn sanitize(input: &str) -> String {
    input
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

/// 按格式字符串渲染一条日志（先替换更长的变量，避免 `$request`
/// 误伤 `$request_time` 的前缀）。
fn render(format: &str, entry: &AccessEntry) -> String {
    format
        // `$request_id` 以 `$request` 为前缀，必须先替换。
        .replace("$request_id", &entry.request_id)
        .replace("$request_time", &entry.request_time)
        .replace("$remote_addr", &entry.remote_addr)
        .replace("$request", &entry.request)
        .replace("$status", &entry.status)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_variables_without_prefix_collision() {
        let entry = AccessEntry {
            remote_addr: "1.2.3.4".into(),
            request: "GET / HTTP/1.1".into(),
            status: "200".into(),
            request_time: "0.001".into(),
            request_id: "abc-123".into(),
        };
        let line = render("$remote_addr $request $status $request_time", &entry);
        assert_eq!(line, "1.2.3.4 GET / HTTP/1.1 200 0.001");

        // `$request_id` 不得被 `$request` 的前缀替换误伤。
        let line = render("$request_id $request $status", &entry);
        assert_eq!(line, "abc-123 GET / HTTP/1.1 200");
    }

    #[test]
    fn sanitizes_control_chars_from_request_line() {
        // 客户端可以用 URI 注入 CRLF 伪造日志行，必须压成一行。
        assert_eq!(
            sanitize("GET /a\r\n1.2.3.4 - - forged"),
            "GET /a  1.2.3.4 - - forged"
        );
        assert!(!sanitize("a\r\nb").contains('\n'));
    }
}
