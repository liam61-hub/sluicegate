//! 集成测试公共辅助。
//!
//! 每个 `tests/*.rs` 是**独立二进制**，`mod common;` 会被分别编译进去，
//! 因此这里的静态计数器天然按二进制隔离，正是需要的粒度。

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// 创建进程内唯一的临时目录（不存在则创建），返回其路径。
///
/// 不能用「pid + 纳秒时间戳」：同一二进制内的测试并行执行，而 WSL 下
/// `SystemTime` 精度只有毫秒级，两个线程可能取到相同时间戳 → 落到同一
/// 目录 → 后写者覆盖先写者的 cert/key → rustls 报 `KeyMismatch`，或
/// 配置/静态根被另一测试改写（表现为随机某个测试失败、单跑却通过）。
/// 单调计数器无此问题。
pub fn unique_tmp_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "sluicegate-{tag}-{}-{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}
