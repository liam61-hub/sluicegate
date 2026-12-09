//! 平台抽象层：系统调用（sendfile 等）的跨平台封装。
//!
//! 统一对外签名，屏蔽 Linux 与 macOS 的 `sendfile(2)` 差异：
//! - Linux：`sendfile(out_fd, in_fd, *offset, count)`，返回传输字节数。
//! - macOS：`sendfile(in_fd, out_fd, offset, *len, hdtr, flags)`，`len` 为 in/out。

pub mod sendfile;

pub use sendfile::sendfile;
