//! 打开文件句柄缓存（对标 nginx `open_file_cache` 指令组）。
//!
//! 静态服务的主要系统调用开销来自每请求的 `open()`（WSL2 实测约 139µs，
//! 占 `open+stat+read+close` 总耗时的 3/4）。本模块缓存「路径 → 已打开
//! 句柄 + 元数据快照」，命中路径只剩一次 `pread`（或直接 `sendfile`）。
//!
//! 语义对齐 nginx：
//! - `valid`：窗口内命中不做任何系统调用；过期后用一次 `stat` 比对
//!   `dev/ino/size/mtime`，未变化则续期，变化则重开。
//! - `inactive`：条目多久未被访问即淘汰。
//! - `max`：条目上限，超出先清 `inactive`，再按 LRU 淘汰。
//! - `min_uses`：访问次数达标才真正保留句柄（缺省 1，即首次即缓存）。
//! - `errors`：开启后缓存打开失败的结果（负缓存），避免热点 404 反复
//!   打穿到磁盘。
//!
//! 一致性取舍（与 nginx 相同）：`valid` 窗口内不做 `stat`，长度/ETag 是
//! 打开时的快照；文件被 `rename`/删除后句柄仍指向旧 inode（继续服务旧内容，
//! 磁盘空间延迟到条目淘汰才释放），而原地 `truncate` 写入的数据会通过共享
//! 句柄立即可见——此时内容与 `Content-Length` 可能短暂不一致，发布新版本
//! 请用「写临时文件 + rename」。

use std::collections::HashMap;
use std::fs::{File, Metadata};
use std::io;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use crate::core::config::OpenFileCacheParams;

/// 缓存条目持有的文件句柄与打开时的元数据快照。
///
/// 句柄以 `pread`（不吃文件游标）方式读取，可被多个连接同时共享；
/// 零拷贝 `sendfile` 同样不依赖文件游标，故 `Arc<CachedFile>` 可以
/// 安全地在并发请求间克隆。
///
/// 内部句柄本身是 `Arc<File>`：既让响应体（[`crate::core::http::Body::File`]）
/// 能零系统调用地拿走共享句柄，也避免为每个响应 `dup` 一次。
#[derive(Debug)]
pub struct CachedFile {
    file: Arc<File>,
    len: u64,
    /// `(mtime 秒, mtime 纳秒)`，与 `len` 一起构成轻量 ETag 依据。
    modified: (i64, i64),
    dev: u64,
    ino: u64,
    /// `File::open` 对目录同样成功，故需显式记住类型让调用方分流。
    is_dir: bool,
}

impl CachedFile {
    fn from_meta(file: File, meta: &Metadata) -> Self {
        Self {
            file: Arc::new(file),
            len: meta.len(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            dev: meta.dev(),
            ino: meta.ino(),
            is_dir: meta.is_dir(),
        }
    }

    /// 底层句柄（供 `sendfile` 零拷贝直接取 fd）。
    pub fn file(&self) -> &File {
        &self.file
    }

    /// 共享句柄克隆（零系统调用），交给响应体随连接层 `sendfile`。
    pub fn arc_file(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }

    /// 是否为目录：缓存只保留普通文件，目录由调用方回落常规路径。
    pub fn is_dir(&self) -> bool {
        self.is_dir
    }

    /// 打开时记录的文件长度。
    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// 打开时的修改时间（秒, 纳秒）。
    pub fn modified(&self) -> (i64, i64) {
        self.modified
    }

    /// 打开时的修改时间，转成可直接 `httpdate::fmt_http_date` 的形式。
    ///
    /// 1970 年之前的时间不可表达，返回 `None`（响应就只带 ETag）。
    pub fn modified_time(&self) -> Option<SystemTime> {
        let (sec, nsec) = self.modified;
        let sec = u64::try_from(sec).ok()?;
        Some(SystemTime::UNIX_EPOCH + Duration::from_secs(sec) + Duration::from_nanos(nsec as u64))
    }

    /// `stat` 结果是否仍指向这份内容（`dev/ino/len/mtime` 全一致）。
    pub fn matches(&self, meta: &Metadata) -> bool {
        self.dev == meta.dev()
            && self.ino == meta.ino()
            && self.len == meta.len()
            && self.modified == (meta.mtime(), meta.mtime_nsec())
    }

    /// 从 `offset` 起读至多 `len` 字节（`pread`，不改文件游标）。
    ///
    /// 文件被并发截断时按实际可读字节返回（调用方以 `Content-Length`
    /// 为准，少发的部分由连接层报错断开，与旧行为一致）。
    pub fn read_range(&self, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut buf = vec![0u8; len];
        let mut done = 0;
        while done < len {
            match self.file.read_at(&mut buf[done..], offset + done as u64) {
                Ok(0) => break,
                Ok(n) => done += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        buf.truncate(done);
        Ok(buf)
    }
}

/// 缓存条目的三种状态。
enum Outcome {
    /// 已保留句柄。
    Open(Arc<CachedFile>),
    /// 打开失败的结果（仅 `errors: true` 时写入）。
    Failed {
        kind: io::ErrorKind,
        message: String,
    },
    /// 计数占位：访问次数尚未达到 `min_uses`，不保留句柄。
    Counting,
}

struct Entry {
    outcome: Outcome,
    /// 累计访问次数（`min_uses` 判定用）。
    uses: u32,
    /// 上次校验 / 打开时间：`valid` 从这里起算。
    validated: Instant,
    /// 最近一次被访问时间：`inactive` 与 LRU 淘汰依据。
    last_used: Instant,
}

/// 缓存计数器快照（`stub_status` 与测试共用）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StatsSnapshot {
    /// `valid` 窗口内直接命中（零系统调用）。
    pub hits: u64,
    /// 过期后 `stat` 校验通过、复用原句柄。
    pub revalidated: u64,
    /// 未命中：真正执行了 `open()`。
    pub misses: u64,
    /// 负缓存命中（打开失败的结果被复用）。
    pub negative_hits: u64,
    /// 淘汰条目数（`max` / `inactive`）。
    pub evictions: u64,
}

#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    revalidated: AtomicU64,
    misses: AtomicU64,
    negative_hits: AtomicU64,
    evictions: AtomicU64,
}

/// 打开文件句柄缓存。
///
/// 全部状态由一把 `std::sync::Mutex` 保护：临界区只做 `HashMap` 查改与
/// `Arc` 克隆，不含任何文件系统调用（`stat`/`open` 都在锁外完成），
/// 因此不会阻塞运行时线程。
pub struct OpenFileCache {
    max: usize,
    valid: Duration,
    inactive: Duration,
    min_uses: u32,
    errors: bool,
    map: Mutex<HashMap<PathBuf, Entry>>,
    counters: Counters,
}

/// 查表结果：把「锁内判定」与「锁外系统调用」分开。
enum Looked {
    /// 无条目（或已因 inactive 被清掉）。
    Miss,
    /// 条目存在但未保留句柄（`min_uses` 未达标）。
    Counting,
    /// 条目已过 `valid`，需要 `stat` 校验。
    Stale(Arc<CachedFile>),
}

impl std::fmt::Debug for OpenFileCache {
    /// 只打印参数与条目数：整张表逐个条目输出在日志里既无用又吵。
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenFileCache")
            .field("max", &self.max)
            .field("valid", &self.valid)
            .field("inactive", &self.inactive)
            .field("min_uses", &self.min_uses)
            .field("errors", &self.errors)
            .field("entries", &self.len())
            .finish()
    }
}

impl OpenFileCache {
    pub fn new(params: OpenFileCacheParams) -> Self {
        Self {
            max: params.max.max(1),
            valid: params.valid,
            inactive: params.inactive,
            min_uses: params.min_uses.max(1),
            errors: params.errors,
            map: Mutex::new(HashMap::new()),
            counters: Counters::default(),
        }
    }

    /// 计数器快照。
    pub fn stats(&self) -> StatsSnapshot {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        StatsSnapshot {
            hits: get(&self.counters.hits),
            revalidated: get(&self.counters.revalidated),
            misses: get(&self.counters.misses),
            negative_hits: get(&self.counters.negative_hits),
            evictions: get(&self.counters.evictions),
        }
    }

    /// 当前条目数（测试与指标用）。
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// 纯内存快查：仅当条目新鲜且已保留句柄时返回。
    ///
    /// 不做任何系统调用、不进 blocking 线程池，也不会因为未命中而改变
    /// 缓存的淘汰状态 —— 静态服务热路径（`valid` 窗口内的稳定文件）靠它
    /// 把每请求开销压到一次 `HashMap` 查找。返回 `None` 时调用方应回落
    /// [`get_or_open`](Self::get_or_open)。
    pub fn try_get(&self, path: &Path) -> Option<Arc<CachedFile>> {
        let now = Instant::now();
        let mut map = self.lock();
        let entry = map.get_mut(path)?;
        if now.saturating_duration_since(entry.last_used) > self.inactive {
            return None;
        }
        entry.last_used = now;
        if now.saturating_duration_since(entry.validated) > self.valid {
            return None;
        }
        let Outcome::Open(cached) = &entry.outcome else {
            return None;
        };
        entry.uses += 1;
        self.counters.hits.fetch_add(1, Ordering::Relaxed);
        Some(Arc::clone(cached))
    }

    /// 取（或打开）`path` 的缓存句柄。
    ///
    /// 错误语义与 `File::open` 一致；`errors: true` 时失败结果会在
    /// `valid` 窗口内被复用（负缓存）。
    pub fn get_or_open(&self, path: &Path) -> io::Result<Arc<CachedFile>> {
        let now = Instant::now();

        // 阶段一：查表（持锁，但不做任何系统调用）。
        let looked = {
            let mut map = self.lock();
            match map.get_mut(path) {
                Some(entry) if now.saturating_duration_since(entry.last_used) > self.inactive => {
                    map.remove(path);
                    self.counters.evictions.fetch_add(1, Ordering::Relaxed);
                    Looked::Miss
                }
                Some(entry) => {
                    entry.last_used = now;
                    let fresh = now.saturating_duration_since(entry.validated) <= self.valid;
                    match &entry.outcome {
                        Outcome::Open(cached) if fresh => {
                            entry.uses += 1;
                            self.counters.hits.fetch_add(1, Ordering::Relaxed);
                            return Ok(Arc::clone(cached));
                        }
                        Outcome::Open(cached) => Looked::Stale(Arc::clone(cached)),
                        Outcome::Failed { kind, message } if fresh => {
                            entry.uses += 1;
                            self.counters.negative_hits.fetch_add(1, Ordering::Relaxed);
                            return Err(io::Error::new(*kind, message.clone()));
                        }
                        Outcome::Failed { .. } => Looked::Miss,
                        Outcome::Counting => Looked::Counting,
                    }
                }
                None => Looked::Miss,
            }
        };

        // 阶段二：系统调用（不持锁）。
        match looked {
            Looked::Stale(cached) => {
                // 过期校验：一次 `stat` 换掉一次 `open`。
                if let Ok(meta) = std::fs::metadata(path) {
                    if cached.matches(&meta) {
                        self.revalidate(path, now);
                        return Ok(cached);
                    }
                }
                self.open_and_publish(path, now)
            }
            Looked::Miss | Looked::Counting => self.open_and_publish(path, now),
        }
    }

    /// 过期条目 `stat` 校验通过：续期。
    fn revalidate(&self, path: &Path, now: Instant) {
        self.counters.revalidated.fetch_add(1, Ordering::Relaxed);
        let mut map = self.lock();
        if let Some(entry) = map.get_mut(path) {
            entry.validated = now;
            entry.last_used = now;
            entry.uses += 1;
        }
    }

    fn open_and_publish(&self, path: &Path, now: Instant) -> io::Result<Arc<CachedFile>> {
        self.counters.misses.fetch_add(1, Ordering::Relaxed);
        match File::open(path) {
            Ok(file) => {
                let meta = file.metadata()?;
                let cached = Arc::new(CachedFile::from_meta(file, &meta));
                // 目录不入缓存：autoindex 需要独立的 `read_dir`，缓存句柄没有
                // 复用价值，还会挤占 `max` 名额。调用方据 `is_dir()` 分流。
                if !cached.is_dir() {
                    self.publish_open(path, &cached, now);
                }
                Ok(cached)
            }
            Err(e) => {
                if self.errors {
                    self.publish_error(path, &e, now);
                } else {
                    // 打开失败：丢掉旧条目，避免继续持有已失效的句柄。
                    self.lock().remove(path);
                }
                Err(e)
            }
        }
    }

    fn publish_open(&self, path: &Path, cached: &Arc<CachedFile>, now: Instant) {
        let mut map = self.lock();
        let uses = map.get(path).map(|e| e.uses + 1).unwrap_or(1);
        if uses < self.min_uses {
            // 未达标：只留计数，不保留句柄（与 nginx `min_uses` 一致）。
            map.insert(
                path.to_path_buf(),
                Entry {
                    outcome: Outcome::Counting,
                    uses,
                    validated: now,
                    last_used: now,
                },
            );
            return;
        }
        if !map.contains_key(path) {
            self.make_room(&mut map, now);
        }
        map.insert(
            path.to_path_buf(),
            Entry {
                outcome: Outcome::Open(Arc::clone(cached)),
                uses,
                validated: now,
                last_used: now,
            },
        );
    }

    fn publish_error(&self, path: &Path, error: &io::Error, now: Instant) {
        let mut map = self.lock();
        if !map.contains_key(path) {
            self.make_room(&mut map, now);
        }
        map.insert(
            path.to_path_buf(),
            Entry {
                outcome: Outcome::Failed {
                    kind: error.kind(),
                    message: error.to_string(),
                },
                uses: 1,
                validated: now,
                last_used: now,
            },
        );
    }

    /// 容量控制：先清 `inactive`，仍超限则按 `last_used` 升序淘汰。
    fn make_room(&self, map: &mut HashMap<PathBuf, Entry>, now: Instant) {
        if map.len() < self.max {
            return;
        }
        let before = map.len();
        map.retain(|_, e| now.saturating_duration_since(e.last_used) <= self.inactive);
        while map.len() >= self.max {
            let victim = map
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone());
            match victim {
                Some(key) => {
                    map.remove(&key);
                }
                None => break,
            }
        }
        let evicted = before.saturating_sub(map.len()) as u64;
        self.counters
            .evictions
            .fetch_add(evicted, Ordering::Relaxed);
    }

    /// 清空缓存（热重载后旧实例随 `StaticFile` 一起释放，无需显式调用；
    /// 保留给测试与运维排查）。
    pub fn clear(&self) {
        self.lock().clear();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<PathBuf, Entry>> {
        // 缓存本身不含需要「毒化即中止」的跨请求不变式：持有者 panic 后
        // 继续使用旧数据只会退化为重开文件，故忽略 poison。
        self.map.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::thread::sleep;

    fn params(max: usize, valid: Duration, inactive: Duration) -> OpenFileCacheParams {
        OpenFileCacheParams {
            max,
            valid,
            inactive,
            min_uses: 1,
            errors: false,
        }
    }

    fn tmpdir(tag: &str) -> PathBuf {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "sluicegate-ofc-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn reuses_handle_within_valid_window() {
        let dir = tmpdir("hit");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"hello").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        let first = cache.get_or_open(&path).unwrap();
        let second = cache.get_or_open(&path).unwrap();

        assert!(Arc::ptr_eq(&first, &second), "窗口内应复用同一句柄");
        assert_eq!(second.len(), 5);
        assert_eq!(second.read_range(1, 3).unwrap(), b"ell");
        let s = cache.stats();
        assert_eq!(s.misses, 1);
        assert_eq!(s.hits, 1);
    }

    #[test]
    fn zero_valid_revalidates_with_stat() {
        let dir = tmpdir("valid0");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"hello").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::ZERO, Duration::from_secs(60)));
        let first = cache.get_or_open(&path).unwrap();
        sleep(Duration::from_millis(2));
        let second = cache.get_or_open(&path).unwrap();

        // 文件没变：一次 stat 校验后复用句柄。
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(cache.stats().revalidated, 1);
        assert_eq!(cache.stats().misses, 1);
    }

    #[test]
    fn detects_rewritten_file_after_valid_window() {
        let dir = tmpdir("rewrite");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"hello").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::ZERO, Duration::from_secs(60)));
        let first = cache.get_or_open(&path).unwrap();
        sleep(Duration::from_millis(2));

        // 原地改写（长度也变），mtime/len 都会变。
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&path)
            .unwrap();
        f.write_all(b"hello world!").unwrap();
        f.sync_all().unwrap();
        drop(f);

        let second = cache.get_or_open(&path).unwrap();
        assert!(!Arc::ptr_eq(&first, &second), "内容变化后必须重开");
        assert_eq!(second.len(), 12);
        assert_eq!(second.read_range(0, 12).unwrap(), b"hello world!");
    }

    #[test]
    fn serves_old_inode_within_valid_window_after_rename() {
        let dir = tmpdir("stale");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"old").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        assert_eq!(
            cache.get_or_open(&path).unwrap().read_range(0, 3).unwrap(),
            b"old"
        );

        // 原子替换（rename）换掉 inode：命中窗口内旧句柄仍指向旧文件，
        // 这与 nginx `open_file_cache` 的行为一致。
        let replacement = dir.join("a.new");
        std::fs::write(&replacement, b"new!").unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        assert_eq!(
            cache.get_or_open(&path).unwrap().read_range(0, 3).unwrap(),
            b"old"
        );
    }

    #[test]
    fn missing_file_is_a_miss_and_drops_entry() {
        let dir = tmpdir("missing");
        let path = dir.join("gone.txt");
        std::fs::write(&path, b"x").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::ZERO, Duration::from_secs(60)));
        cache.get_or_open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        let err = cache.get_or_open(&path).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        // 旧句柄对应的条目已被新结果取代，不会无限增长。
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn negative_cache_reuses_open_failure() {
        let dir = tmpdir("neg");
        let path = dir.join("nope.txt");

        let mut p = params(8, Duration::from_secs(60), Duration::from_secs(60));
        p.errors = true;
        let cache = OpenFileCache::new(p);
        assert!(cache.get_or_open(&path).is_err());
        assert!(cache.get_or_open(&path).is_err());
        let s = cache.stats();
        assert_eq!(s.misses, 1);
        assert_eq!(s.negative_hits, 1);

        // 关闭负缓存：每次都要真的 open。
        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        assert!(cache.get_or_open(&path).is_err());
        assert!(cache.get_or_open(&path).is_err());
        assert_eq!(cache.stats().misses, 2);
        assert_eq!(cache.len(), 0);
    }

    #[test]
    fn max_size_evicts_lru() {
        let dir = tmpdir("max");
        let cache =
            OpenFileCache::new(params(2, Duration::from_secs(60), Duration::from_secs(600)));
        let mut paths = Vec::new();
        for i in 0..3 {
            let p = dir.join(format!("f{i}.txt"));
            std::fs::write(&p, b"x").unwrap();
            paths.push(p);
        }
        for p in &paths {
            cache.get_or_open(p).unwrap();
        }
        assert_eq!(cache.len(), 2, "条目数不得超过 max");
        assert!(cache.stats().evictions >= 1);
    }

    #[test]
    fn min_uses_defers_handle_retention() {
        let dir = tmpdir("minuses");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"x").unwrap();

        let mut p = params(8, Duration::from_secs(60), Duration::from_secs(60));
        p.min_uses = 3;
        let cache = OpenFileCache::new(p);
        cache.get_or_open(&path).unwrap();
        assert_eq!(cache.stats().misses, 1);
        assert_eq!(cache.len(), 1);
        cache.get_or_open(&path).unwrap();
        assert_eq!(cache.stats().misses, 2);
        cache.get_or_open(&path).unwrap(); // 第 3 次达标，开始保留句柄
        assert_eq!(cache.stats().misses, 3);
        cache.get_or_open(&path).unwrap();
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().misses, 3);
    }

    #[test]
    fn inactive_entries_are_dropped_on_access() {
        let dir = tmpdir("inactive");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"x").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::ZERO));
        cache.get_or_open(&path).unwrap();
        sleep(Duration::from_millis(2));
        cache.get_or_open(&path).unwrap();
        // inactive=0：每次访问前条目都已过期，必须重新 open。
        assert_eq!(cache.stats().misses, 2);
        assert_eq!(cache.stats().hits, 0);
    }

    #[test]
    fn read_range_handles_offset_and_truncation() {
        let dir = tmpdir("range");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"0123456789").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        let f = cache.get_or_open(&path).unwrap();
        assert_eq!(f.read_range(2, 5).unwrap(), b"23456");
        // 越过 EOF：按实际可读字节返回。
        assert_eq!(f.read_range(8, 10).unwrap(), b"89");
        assert_eq!(f.read_range(20, 4).unwrap(), b"");
    }

    #[test]
    fn directories_are_opened_but_not_cached() {
        let dir = tmpdir("isdir");
        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));

        let entry = cache.get_or_open(&dir).unwrap();
        assert!(entry.is_dir(), "目录应被识别，供调用方回落");
        assert_eq!(cache.len(), 0, "目录不得占用条目名额");

        // 再访问仍是一次真实 open（miss），不会出现「目录命中」。
        cache.get_or_open(&dir).unwrap();
        assert_eq!(cache.stats().hits, 0);
        assert_eq!(cache.stats().misses, 2);
    }

    #[test]
    fn regular_file_is_not_dir() {
        let dir = tmpdir("isdir-file");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"x").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        assert!(!cache.get_or_open(&path).unwrap().is_dir());
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn arc_file_shares_the_same_handle() {
        let dir = tmpdir("arcfile");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"hello").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        let entry = cache.get_or_open(&path).unwrap();
        // 响应体拿走共享句柄后仍指向同一份 fd（不额外 dup）。
        let shared = entry.arc_file();
        assert!(Arc::ptr_eq(&shared, &entry.arc_file()));
        assert_eq!(
            std::os::unix::fs::MetadataExt::ino(&shared.metadata().unwrap()),
            std::os::unix::fs::MetadataExt::ino(&entry.file().metadata().unwrap())
        );
    }

    #[test]
    fn modified_time_matches_file_mtime() {
        let dir = tmpdir("mtime");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"x").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        let entry = cache.get_or_open(&path).unwrap();
        let on_disk = std::fs::metadata(&path).unwrap().modified().unwrap();
        assert_eq!(entry.modified_time(), Some(on_disk));
    }

    #[test]
    fn try_get_hits_only_within_valid_window() {
        let dir = tmpdir("tryget");
        let path = dir.join("a.txt");
        std::fs::write(&path, b"hello").unwrap();

        let cache = OpenFileCache::new(params(8, Duration::ZERO, Duration::from_secs(60)));
        // 未预热：快查必然空手，且不得留下条目。
        assert!(cache.try_get(&path).is_none());
        assert_eq!(cache.len(), 0);
        assert_eq!(cache.stats().hits, 0);

        cache.get_or_open(&path).unwrap();
        // valid=0：窗口已过，快查要放行给 stat 校验。
        assert!(cache.try_get(&path).is_none());

        let cache = OpenFileCache::new(params(8, Duration::from_secs(60), Duration::from_secs(60)));
        let opened = cache.get_or_open(&path).unwrap();
        let quick = cache.try_get(&path).expect("窗口内应直接命中");
        assert!(Arc::ptr_eq(&opened, &quick), "快查应复用同一句柄");
        assert_eq!(cache.stats().hits, 1);
        // 快查不产生 miss，也不做系统调用。
        assert_eq!(cache.stats().misses, 1);
    }

    #[test]
    fn try_get_misses_on_directories_and_negative_cache() {
        let dir = tmpdir("tryget-miss");
        let missing = dir.join("nope.txt");

        let mut p = params(8, Duration::from_secs(60), Duration::from_secs(60));
        p.errors = true;
        let cache = OpenFileCache::new(p);
        assert!(cache.get_or_open(&missing).is_err());
        assert!(cache.try_get(&missing).is_none(), "负缓存不走快查");
        assert!(cache.get_or_open(&dir).unwrap().is_dir());
        assert!(cache.try_get(&dir).is_none(), "目录不入缓存");
    }
}
