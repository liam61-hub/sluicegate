//! `sendfile(2)` 跨平台封装。
//!
//! 统一签名：`sendfile(out_fd, in_fd, offset, count) -> io::Result<usize>`，
//! 返回实际传输字节数。调用方负责依据返回值推进 `offset`。
//!
//! 语义差异处理：
//! - Linux 在非阻塞 socket 上遇到 EAGAIN 时**不传输任何字节**（返回 -1）。
//! - macOS 在非阻塞 socket 上遇到 EAGAIN 时可能已传输部分字节，此时 `len`
//!   会被内核更新为已传字节数；本封装优先按「部分成功」处理，避免丢数据。

use std::io;
use std::os::fd::RawFd;

/// 将文件 `in_fd` 从 `offset` 起、至多 `count` 字节，零拷贝发送到 `out_fd`。
///
/// 返回实际传输字节数；`offset` 为传值，调用方需自行维护推进。
#[cfg(target_os = "linux")]
pub fn sendfile(out_fd: RawFd, in_fd: RawFd, offset: u64, count: usize) -> io::Result<usize> {
    let mut off = offset as libc::off_t;
    // SAFETY: fd 均由调用方持有且有效；`off` 为合法指针。
    let ret = unsafe { libc::sendfile(out_fd, in_fd, &mut off, count) };
    if ret == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(ret as usize)
}

#[cfg(target_os = "macos")]
pub fn sendfile(out_fd: RawFd, in_fd: RawFd, offset: u64, count: usize) -> io::Result<usize> {
    let mut len = count as libc::off_t;
    // SAFETY: fd 有效；hdtr 传空指针表示无 header/trailer；flags 传 0。
    let ret = unsafe {
        libc::sendfile(
            in_fd,
            out_fd,
            offset as libc::off_t,
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if ret == -1 {
        let e = io::Error::last_os_error();
        // macOS 特有：EAGAIN 时可能已传部分字节，len 被内核更新为已传数。
        if len > 0 {
            return Ok(len as usize);
        }
        return Err(e);
    }
    Ok(len as usize)
}

/// 非 Linux/macOS 平台：返回 `Unsupported`，由上层回退到 read+write。
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub fn sendfile(_out_fd: RawFd, _in_fd: RawFd, _offset: u64, _count: usize) -> io::Result<usize> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "sendfile 仅支持 Linux 与 macOS",
    ))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::unix::net::UnixStream;

    #[test]
    fn transfers_bytes_at_offset() {
        let dir = std::env::temp_dir();
        let path = dir.join(format!("sluicegate-sendfile-{}.txt", std::process::id()));
        std::fs::write(&path, b"0123456789").unwrap();
        let file = std::fs::File::open(&path).unwrap();

        // 用 socketpair 作为传输目标，避免依赖网络。
        let (writer, mut reader) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();

        let in_fd = file.as_raw_fd();
        let out_fd = writer.as_raw_fd();

        // 从偏移 2 传 5 字节 → "23456"。
        let n = sendfile(out_fd, in_fd, 2, 5).unwrap();
        assert_eq!(n, 5);

        let mut buf = [0u8; 5];
        reader.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"23456");

        // 从偏移 8 传 4 字节 → "89"（仅剩 2 字节）。
        let n = sendfile(out_fd, in_fd, 8, 4).unwrap();
        assert_eq!(n, 2);

        let mut buf2 = [0u8; 2];
        reader.read_exact(&mut buf2).unwrap();
        assert_eq!(&buf2, b"89");

        drop(file);
        std::fs::remove_file(&path).unwrap();
    }
}
