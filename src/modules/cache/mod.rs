//! proxy_cache：磁盘缓存 + 内存索引（对标 nginx `ngx_http_proxy_cache_module`）。
//!
//! - **磁盘**：缓存目录下按 key 的 FNV-1a 64 位哈希分目录
//!   （`<dir>/<hash 前 2 位 hex>/<完整 16 位 hex>`），单文件存响应头 + body，
//!   头部带 magic/版本/状态码/存储时间/有效期，跨进程重启可重建索引。
//! - **内存索引**：`hash → CacheEntry`（文件路径、状态码、长度、存储/访问
//!   时间、有效期），命中先查索引、再读磁盘；启动时扫描目录重建索引。
//! - **淘汰**：`inactive`（未访问超时，惰性检查 + 命中即删）、
//!   `max_size`（写入后总占用超限，按最近访问 LRU 删除最旧）。
//! - **并发**：同一 key 并发回源写缓存时，`inflight` 标记让后到者跳过写入
//!   （写入本身是「临时文件 + rename」原子替换，内容幂等）。

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::core::config::{ProxyCacheConfig, parse_duration, parse_size};

/// 缓存文件 magic（8 字节）。
const MAGIC: &[u8; 8] = b"NGCRS001";

/// 文件头长度：magic(8) + status u32(4) + stored u64(8) + valid u64(8)
/// + body_len u64(8) + headers_count u32(4) = 40 字节。
const HEADER_LEN: usize = 40;

/// 缺省 `inactive`：条目未访问 10 分钟后失效（对齐 nginx 默认）。
const DEFAULT_INACTIVE: Duration = Duration::from_secs(600);

/// 磁盘上的缓存条目元数据（文件头解析结果）。
#[derive(Debug, Clone)]
struct CacheEntry {
    /// 缓存文件绝对路径。
    file: PathBuf,
    /// body 字节数。
    content_length: u64,
    /// 写入时刻（unix 秒）。
    stored_at: SystemTime,
    /// 最近访问时刻。
    last_access: SystemTime,
    /// 有效期秒数；0 表示永久（靠 inactive / max_size 淘汰）。
    valid_secs: u64,
}

/// 缓存的完整响应（读磁盘解析结果）。
#[derive(Debug, Clone)]
pub struct CacheFile {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// 缓存命中结果：文件路径 + 元数据（供调用方读盘）。
#[derive(Debug, Clone)]
pub struct CacheHit {
    pub file: PathBuf,
}

/// 缓存区运行时结构（磁盘目录 + 内存索引）。
pub struct CacheZone {
    name: String,
    dir: PathBuf,
    max_size: u64,
    inactive: Duration,
    /// 内存索引：key 哈希 → 条目。
    entries: Mutex<HashMap<u64, CacheEntry>>,
    /// 正在回源写缓存的 key 哈希（防同 key 并发重复写）。
    inflight: Mutex<HashSet<u64>>,
    /// 当前磁盘占用（字节）。
    total_size: AtomicU64,
}

/// FNV-1a 64 位哈希（跨进程稳定，重启后 key → 文件映射不变）。
fn fnv1a(key: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in key.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

/// key 哈希 → 磁盘路径：`<dir>/<前 2 位 hex>/<16 位 hex>`。
fn file_path_for(dir: &Path, hash: u64) -> PathBuf {
    dir.join(format!("{:02x}", (hash >> 8) & 0xff))
        .join(format!("{hash:016x}"))
}

/// 序列化缓存文件：`HEADER + headers + body`。
fn encode_cache(
    status: u16,
    headers: &[(String, String)],
    body: &[u8],
    stored_secs: u64,
    valid_secs: u64,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + 64 + body.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(status as u32).to_le_bytes());
    out.extend_from_slice(&stored_secs.to_le_bytes());
    out.extend_from_slice(&valid_secs.to_le_bytes());
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.extend_from_slice(&(headers.len() as u32).to_le_bytes());
    for (name, value) in headers {
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        out.extend_from_slice(value.as_bytes());
    }
    out.extend_from_slice(body);
    out
}

/// 解析缓存文件字节 → 完整响应；magic/长度非法返回 `None`。
fn decode_cache(bytes: &[u8]) -> Option<CacheFile> {
    if bytes.len() < HEADER_LEN || &bytes[..8] != MAGIC {
        return None;
    }
    let status = u32::from_le_bytes(bytes[8..12].try_into().ok()?) as u16;
    let _stored_secs = u64::from_le_bytes(bytes[12..20].try_into().ok()?);
    let _valid_secs = u64::from_le_bytes(bytes[20..28].try_into().ok()?);
    let body_len = u64::from_le_bytes(bytes[28..36].try_into().ok()?);
    let header_count = u32::from_le_bytes(bytes[36..40].try_into().ok()?);

    let mut pos = HEADER_LEN;
    let mut headers = Vec::new();
    for _ in 0..header_count {
        let name_len = u32::from_le_bytes(bytes.get(pos..pos + 4)?.try_into().ok()?) as usize;
        pos += 4;
        let name = String::from_utf8(bytes.get(pos..pos + name_len)?.to_vec()).ok()?;
        pos += name_len;
        let value_len = u32::from_le_bytes(bytes.get(pos..pos + 4)?.try_into().ok()?) as usize;
        pos += 4;
        let value = String::from_utf8(bytes.get(pos..pos + value_len)?.to_vec()).ok()?;
        pos += value_len;
        headers.push((name, value));
    }
    let body = bytes.get(pos..pos + body_len as usize)?.to_vec();
    Some(CacheFile {
        status,
        headers,
        body,
    })
}

/// 读取文件头部元数据（40 字节），用于启动扫描重建索引。
fn read_cache_meta(file: &Path) -> Option<CacheEntry> {
    let mut f = fs::File::open(file).ok()?;
    use std::io::Read;
    let mut head = [0u8; HEADER_LEN];
    f.read_exact(&mut head).ok()?;
    if &head[..8] != MAGIC {
        return None;
    }
    let status = u32::from_le_bytes(head[8..12].try_into().ok()?) as u16;
    let _ = status; // 索引不存状态码（读盘时解析），仅校验头部合法。
    let stored_secs = u64::from_le_bytes(head[12..20].try_into().ok()?);
    let valid_secs = u64::from_le_bytes(head[20..28].try_into().ok()?);
    let body_len = u64::from_le_bytes(head[28..36].try_into().ok()?);
    let _header_count = u32::from_le_bytes(head[36..40].try_into().ok()?);

    Some(CacheEntry {
        file: file.to_path_buf(),
        content_length: body_len,
        stored_at: UNIX_EPOCH + Duration::from_secs(stored_secs),
        last_access: UNIX_EPOCH + Duration::from_secs(stored_secs),
        valid_secs,
    })
}

impl CacheZone {
    /// 由配置打开缓存区：创建目录 + 扫描重建内存索引。
    pub fn open(cfg: &ProxyCacheConfig) -> io::Result<Arc<Self>> {
        let dir = PathBuf::from(&cfg.path);
        fs::create_dir_all(&dir)?;
        let zone = Arc::new(Self {
            name: cfg.name.clone(),
            dir,
            max_size: cfg.max_size.as_deref().and_then(parse_size).unwrap_or(0),
            inactive: cfg
                .inactive
                .as_deref()
                .and_then(parse_duration)
                .unwrap_or(DEFAULT_INACTIVE),
            entries: Mutex::new(HashMap::new()),
            inflight: Mutex::new(HashSet::new()),
            total_size: AtomicU64::new(0),
        });
        zone.scan()?;
        Ok(zone)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// 当前缓存条目数（供 stub_status 扩展 / 调试）。
    pub fn entry_count(&self) -> usize {
        self.entries.lock().unwrap().len()
    }

    /// 启动扫描：遍历目录读取文件头重建索引；损坏文件直接删除。
    fn scan(&self) -> io::Result<()> {
        let mut entries = self.entries.lock().unwrap();
        let mut total: u64 = 0;
        for sub in fs::read_dir(&self.dir)? {
            let sub = sub?;
            if !sub.file_type()?.is_dir() {
                continue;
            }
            for file in fs::read_dir(sub.path())? {
                let file = file?;
                match read_cache_meta(&file.path()) {
                    Some(meta) => {
                        let hash = parse_hash_from_name(&file.path())?;
                        total += meta.content_length;
                        entries.insert(hash, meta);
                    }
                    None => {
                        // 未知/损坏文件：清理，避免残留。
                        let _ = fs::remove_file(file.path());
                    }
                }
            }
        }
        self.total_size.store(total, Ordering::Relaxed);
        Ok(())
    }

    /// 缓存命中查找：未命中、超过 `inactive` 或 `cache_valid` 有效期均视为
    /// miss（过期条目顺带删除）；命中则刷新最近访问时间。
    pub fn lookup(&self, key: &str, now: SystemTime) -> Option<CacheHit> {
        let hash = fnv1a(key);
        let mut entries = self.entries.lock().unwrap();
        let expired = entries
            .get(&hash)
            .map(|e| is_expired(e, now, self.inactive))?;
        if expired {
            if let Some(e) = entries.remove(&hash) {
                self.total_size
                    .fetch_sub(e.content_length, Ordering::Relaxed);
                let _ = fs::remove_file(&e.file);
            }
            return None;
        }
        if let Some(e) = entries.get_mut(&hash) {
            e.last_access = now;
        }
        Some(CacheHit {
            file: file_path_for(&self.dir, hash),
        })
    }

    /// 读取命中文件并解析为完整响应（命中后由调用方调用）。
    pub fn load_file(&self, hit: &CacheHit) -> io::Result<CacheFile> {
        let bytes = fs::read(&hit.file)?;
        decode_cache(&bytes)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "缓存文件损坏"))
    }

    /// 写入缓存：`valid_secs` 为有效期秒数（0 = 永久）。同 key 并发回源时
    /// 后到者跳过写入（返回 `false` 表示未写入）。
    pub fn store(
        &self,
        key: &str,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
        valid_secs: u64,
        now: SystemTime,
    ) -> io::Result<bool> {
        let hash = fnv1a(key);
        {
            let mut inflight = self.inflight.lock().unwrap();
            if inflight.contains(&hash) {
                return Ok(false);
            }
            inflight.insert(hash);
        }
        let result = self.store_impl(hash, status, headers, body, valid_secs, now);
        self.inflight.lock().unwrap().remove(&hash);
        result
    }

    fn store_impl(
        &self,
        hash: u64,
        status: u16,
        headers: &[(String, String)],
        body: &[u8],
        valid_secs: u64,
        now: SystemTime,
    ) -> io::Result<bool> {
        let stored_secs = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        let bytes = encode_cache(status, headers, body, stored_secs, valid_secs);

        let file = file_path_for(&self.dir, hash);
        if let Some(parent) = file.parent() {
            fs::create_dir_all(parent)?;
        }
        // 临时文件 + rename：原子替换，避免读到半写文件。
        let tmp = file.with_extension(format!("tmp{}", std::process::id()));
        fs::write(&tmp, &bytes)?;
        fs::rename(&tmp, &file)?;

        let mut entries = self.entries.lock().unwrap();
        if let Some(old) = entries.remove(&hash) {
            self.total_size
                .fetch_sub(old.content_length, Ordering::Relaxed);
        }
        let content_length = body.len() as u64;
        entries.insert(
            hash,
            CacheEntry {
                file: file.clone(),
                content_length,
                stored_at: now,
                last_access: now,
                valid_secs,
            },
        );
        self.total_size.fetch_add(content_length, Ordering::Relaxed);

        // max_size 超出：按最近访问 LRU 淘汰最旧条目。
        if self.max_size > 0 {
            self.evict_locked(&mut entries);
        }
        Ok(true)
    }

    /// 按最近访问 LRU 淘汰，直到总占用不超过 `max_size`（需持有 entries 锁）。
    fn evict_locked(&self, entries: &mut HashMap<u64, CacheEntry>) {
        while self.total_size.load(Ordering::Relaxed) > self.max_size {
            let Some((&hash, _)) = entries.iter().min_by_key(|(_, e)| e.last_access) else {
                break;
            };
            if let Some(e) = entries.remove(&hash) {
                self.total_size
                    .fetch_sub(e.content_length, Ordering::Relaxed);
                let _ = fs::remove_file(&e.file);
            }
        }
    }
}

/// 条目是否过期：超过 `inactive` 或 `cache_valid` 有效期（Duration 精确比较）。
fn is_expired(e: &CacheEntry, now: SystemTime, inactive: Duration) -> bool {
    let since = |t: SystemTime| now.duration_since(t).unwrap_or_default();
    if e.valid_secs > 0 && since(e.stored_at) > Duration::from_secs(e.valid_secs) {
        return true;
    }
    since(e.last_access) > inactive
}

/// 从缓存文件名解析哈希（`<dir>/<2hex>/<16hex>`）。
fn parse_hash_from_name(path: &Path) -> io::Result<u64> {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "缓存文件名非法"))?;
    u64::from_str_radix(name, 16)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "缓存文件名非法"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(name: &str, dir: &str) -> ProxyCacheConfig {
        ProxyCacheConfig {
            name: name.to_string(),
            path: dir.to_string(),
            max_size: None,
            inactive: None,
        }
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("ngrs-cache-test-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn fnv1a_is_deterministic() {
        assert_eq!(fnv1a("example.com/api"), fnv1a("example.com/api"));
        assert_ne!(fnv1a("example.com/a"), fnv1a("example.com/b"));
    }

    #[test]
    fn encode_decode_roundtrip() {
        let headers = vec![
            ("Content-Type".to_string(), "application/json".to_string()),
            ("X-Server".to_string(), "sluicegate".to_string()),
        ];
        let bytes = encode_cache(200, &headers, b"hello world", 1700000000, 60);
        let file = decode_cache(&bytes).unwrap();
        assert_eq!(file.status, 200);
        assert_eq!(file.headers, headers);
        assert_eq!(file.body, b"hello world");
        assert!(decode_cache(b"garbage").is_none());
        assert!(decode_cache(&bytes[..20]).is_none());
    }

    #[test]
    fn lookup_miss_then_store_then_hit() {
        let dir = temp_dir("roundtrip");
        let zone = CacheZone::open(&cfg("z", dir.to_str().unwrap())).unwrap();
        let now = SystemTime::now();

        assert!(zone.lookup("k1", now).is_none(), "未写入应 miss");

        zone.store("k1", 200, &[("X-A".into(), "1".into())], b"body", 60, now)
            .unwrap();

        let hit = zone.lookup("k1", now).expect("写入后应命中");
        let file = zone.load_file(&hit).unwrap();
        assert_eq!(file.status, 200);
        assert_eq!(file.headers, vec![("X-A".into(), "1".into())]);
        assert_eq!(file.body, b"body");
        assert_eq!(zone.entry_count(), 1);

        // 磁盘文件确实存在（目录分两级）。
        let hash = fnv1a("k1");
        assert!(file_path_for(&zone.dir, hash).exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn valid_secs_expiry_evicts() {
        let dir = temp_dir("valid");
        let zone = CacheZone::open(&cfg("z", dir.to_str().unwrap())).unwrap();
        let now = SystemTime::now();
        zone.store("k", 200, &[], b"x", 10, now).unwrap();
        // 15 秒后：超过 valid_secs=10 → miss 且条目被删除。
        let later = now + Duration::from_secs(15);
        assert!(zone.lookup("k", later).is_none());
        assert_eq!(zone.entry_count(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn inactive_expiry_evicts() {
        let dir = temp_dir("inactive");
        let zone = CacheZone::open(&cfg("z", dir.to_str().unwrap())).unwrap();
        let now = SystemTime::now();
        zone.store("k", 200, &[], b"x", 0, now).unwrap();
        // 未访问超过默认 inactive=10m → miss。
        let later = now + Duration::from_secs(601);
        assert!(zone.lookup("k", later).is_none());
        assert_eq!(zone.entry_count(), 0);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn max_size_evicts_lru() {
        let dir = temp_dir("maxsize");
        let mut c = cfg("z", dir.to_str().unwrap());
        c.max_size = Some("30".to_string()); // 30 字节上限：容纳 1 个 20B 条目 + 淘汰
        let zone = CacheZone::open(&c).unwrap();
        let now = SystemTime::now();

        // 两个各 20 字节的条目：k1 写入（20 ≤ 30 保留）；
        // k2 写入后总占用 40 > 30 → 淘汰最近访问最旧的 k1。
        zone.store("k1", 200, &[], b"aaaaaaaaaaaaaaaaaaaa", 0, now)
            .unwrap();
        zone.store(
            "k2",
            200,
            &[],
            b"bbbbbbbbbbbbbbbbbbbb",
            0,
            now + Duration::from_secs(1),
        )
        .unwrap();

        assert!(zone.lookup("k1", now).is_none(), "k1 应被 LRU 淘汰");
        assert!(
            zone.lookup("k2", now + Duration::from_secs(2)).is_some(),
            "k2 应保留"
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_store_same_key_writes_once() {
        let dir = temp_dir("inflight");
        let zone = CacheZone::open(&cfg("z", dir.to_str().unwrap())).unwrap();
        let now = SystemTime::now();
        // 模拟并发：预先占住 inflight，store 应跳过。
        zone.inflight.lock().unwrap().insert(fnv1a("k"));
        let wrote = zone.store("k", 200, &[], b"x", 0, now).unwrap();
        assert!(!wrote, "inflight 中应跳过写入");
        assert!(zone.lookup("k", now).is_none());
        let _ = fs::remove_dir_all(&dir);
    }
}
