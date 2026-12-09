//! HTTP chunked 传输编码解码（请求体）。
//!
//! 纯函数、无状态：对字节切片做增量解码，与 `parser` 模块同风格。
//! 调用方持有缓冲并循环调用：`Partial` 表示数据不足，读入更多字节后重试；
//! 数据一旦完整，`consumed` 即本消息的总消耗偏移（含 chunk 骨架与 trailer），
//! 剩余字节属于管道化（pipelined）的下一个请求。

/// 一次解码尝试的结果。
#[derive(Debug, PartialEq, Eq)]
pub enum Decoded {
    /// 已解码完整 chunked body；`consumed` 为相对输入起点的总消耗字节数。
    Complete { consumed: usize, body: Vec<u8> },
    /// 数据不完整，需要继续读入更多字节后重试。
    Partial,
    /// 编码非法，连接应关闭。
    Error(&'static str),
}

/// 解码 chunked 编码的 `buf`，返回解码结果。
///
/// 语法：`size[;ext]\r\n data \r\n ... 0\r\n [trailer...] \r\n`，
/// 其中 `size` 为十六进制，trailer 以空行结束。
pub fn decode_chunked(buf: &[u8]) -> Decoded {
    let mut pos = 0usize;
    let mut body: Vec<u8> = Vec::new();
    loop {
        // 1. chunk 大小行（允许 `;` 后的扩展，忽略之）。
        let line = match read_crlf_line(buf, &mut pos) {
            Some(l) => l,
            None => return Decoded::Partial,
        };
        let size_str = String::from_utf8_lossy(line);
        let hex = size_str.split(';').next().unwrap_or("").trim();
        let size = match usize::from_str_radix(hex, 16) {
            Ok(s) => s,
            Err(_) => return Decoded::Error("chunk 大小非法"),
        };

        if size == 0 {
            // 2. 结束 chunk：消费可选 trailer 头，直到空行。
            loop {
                let line = match read_crlf_line(buf, &mut pos) {
                    Some(l) => l,
                    None => return Decoded::Partial,
                };
                if line.is_empty() {
                    break;
                }
            }
            return Decoded::Complete {
                consumed: pos,
                body,
            };
        }

        // 3. chunk 数据 + 结尾 CRLF。
        if buf.len() < pos + size {
            return Decoded::Partial;
        }
        body.extend_from_slice(&buf[pos..pos + size]);
        pos += size;
        if buf.len() < pos + 2 {
            return Decoded::Partial;
        }
        if &buf[pos..pos + 2] != b"\r\n" {
            return Decoded::Error("chunk 数据后缺少 CRLF");
        }
        pos += 2;
    }
}

/// 从 `buf[pos..]` 读取一行（以 `\r\n` 结尾，返回不含行尾的切片）；
/// 数据不足返回 `None` 且不推进 `pos`。
fn read_crlf_line<'a>(buf: &'a [u8], pos: &mut usize) -> Option<&'a [u8]> {
    let rest = &buf[*pos..];
    let idx = find_crlf(rest)?;
    let line = &rest[..idx];
    *pos += idx + 2;
    Some(line)
}

/// 查找首个 `\r\n` 的起始偏移；未找到返回 `None`。
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_single_chunk() {
        let raw = b"5\r\nHello\r\n0\r\n\r\n";
        match decode_chunked(raw) {
            Decoded::Complete { consumed, body } => {
                assert_eq!(body, b"Hello");
                assert_eq!(consumed, raw.len());
            }
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }

    #[test]
    fn decodes_multiple_chunks() {
        let raw = b"5\r\nHello\r\n6\r\n world\r\n6\r\n! Bye!\r\n0\r\n\r\n";
        match decode_chunked(raw) {
            Decoded::Complete { consumed, body } => {
                assert_eq!(body, b"Hello world! Bye!");
                assert_eq!(consumed, raw.len());
            }
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }

    #[test]
    fn ignores_chunk_extension() {
        let raw = b"5;ext=value\r\nHello\r\n0\r\n\r\n";
        match decode_chunked(raw) {
            Decoded::Complete { body, .. } => assert_eq!(body, b"Hello"),
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }

    #[test]
    fn consumes_trailer_headers() {
        let raw = b"3\r\nabc\r\n0\r\nX-Trailer: v\r\nX-Other: w\r\n\r\n";
        match decode_chunked(raw) {
            Decoded::Complete { consumed, body } => {
                assert_eq!(body, b"abc");
                assert_eq!(consumed, raw.len(), "trailer 也应计入消耗");
            }
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }

    #[test]
    fn partial_when_incomplete() {
        // 数据只到一半 chunk。
        assert_eq!(decode_chunked(b"5\r\nHel"), Decoded::Partial);
        // 缺结尾的 0 chunk。
        assert_eq!(decode_chunked(b"5\r\nHello\r\n"), Decoded::Partial);
        // chunk 数据缺 CRLF。
        assert_eq!(decode_chunked(b"5\r\nHello"), Decoded::Partial);
        // trailer 未结束。
        assert_eq!(decode_chunked(b"0\r\nX-T: v\r\n"), Decoded::Partial);
    }

    #[test]
    fn error_on_bad_hex() {
        assert_eq!(
            decode_chunked(b"zz\r\nabc\r\n"),
            Decoded::Error("chunk 大小非法")
        );
        assert_eq!(
            decode_chunked(b"\r\nabc\r\n"),
            Decoded::Error("chunk 大小非法")
        );
    }

    #[test]
    fn error_on_missing_chunk_crlf() {
        // chunk 数据后不是 CRLF。
        assert_eq!(
            decode_chunked(b"3\r\nabcXX0\r\n\r\n"),
            Decoded::Error("chunk 数据后缺少 CRLF")
        );
    }

    #[test]
    fn empty_body() {
        match decode_chunked(b"0\r\n\r\n") {
            Decoded::Complete { consumed, body } => {
                assert!(body.is_empty());
                assert_eq!(consumed, 5);
            }
            other => panic!("期望 Complete，得到 {other:?}"),
        }
    }
}
