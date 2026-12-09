//! `try_files` 模块：content 阶段之前的候选探测。
//!
//! 语义对齐 nginx `try_files`：按配置顺序探测候选，第一个存在的候选决定
//! 最终 URI（内部跳转；等于当前 URI 时原地服务）；最后一项是兜底——
//! `=CODE` 直接返回该状态码，`@name` 内部跳转到命名 location（通常指向
//! 反向代理），否则无条件内部跳转到该路径（找不到再由后续阶段回 404，或
//! 由 `error_page` 接手）。
//!
//! 与 nginx 的两点差异（均已在启动期校验，不留静默分支）：
//!
//! 1. 无尾斜杠的候选要求是**普通文件**。nginx 的 `open()` 会把目录也当命中，
//!    但那样 `$uri` 会命中目录却不带尾斜杠，后续又走一遍目录索引，行为不直观；
//!    本实现要求目录必须显式写 `$uri/`。
//! 2. 变量只支持 `$uri`。其它变量没有取值来源，静默当字面量处理等于
//!    「配了没配」，故启动期直接拒绝。
//!
//! 性能：探测要用到 location 的 `open_file_cache`（若启用）。缓存命中时
//! 判定完全在内存里，且探测预热过的句柄会被随后的 serve 直接复用；未命中
//! 时用一次 `stat` 判定（比 `open` 便宜一个数量级，失败路径不被拖慢），
//! 命中普通文件再顺手把句柄塞进缓存。

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::modules::static_file::{OpenFileCache, resolve_path};

/// 候选探测结果。
#[derive(Debug, PartialEq, Eq)]
pub enum TryOutcome {
    /// 首个候选即当前 URI 且存在：按原 URI 继续正常服务。
    Pass,
    /// 内部跳转到新 URI（原查询串会保留）。
    Redirect(String),
    /// 兜底 `@name`：内部跳转到命名 location（不带查询串，命名 location
    /// 没有 URI 语义，原 URI 保持不变）。
    Named(String),
    /// 兜底 `=CODE`：直接返回该状态码。
    Status(u16),
}

/// 编译后的 `try_files` 规则。
#[derive(Debug, Clone)]
pub struct TryFiles {
    entries: Vec<Entry>,
    /// 候选路径的拼接基准（同 location 的 `static.root`）。
    ///
    /// `None` 表示该 location 没有 `static`（只可能有 `@name` / `=CODE`
    /// 兜底）。此时任何路径候选都判为未命中——绝不能退化成用 `/` 之类
    /// 的默认根去 `stat` 真实文件系统。
    root: Option<PathBuf>,
    /// 同 location 的打开文件缓存（未启用为 `None`）。
    cache: Option<Arc<OpenFileCache>>,
}

#[derive(Debug, Clone)]
enum Entry {
    /// 路径模板（含 `$uri`），`want_dir` 表示结尾有 `/`（只接受目录）。
    Template { template: String, want_dir: bool },
    /// 命名 location（不含 `@`）。
    Named(String),
    /// 兜底状态码。
    Status(u16),
}

impl TryFiles {
    /// 由配置编译；空列表返回 `None`（等价于未配置）。
    ///
    /// 语法与依赖（`@name` 目标存在、路径候选需要 `static.root`）已由
    /// [`Config::validate`] 保证。`root` 传 `None` 表示该 location 没有
    /// `static`，此时路径候选一律未命中。
    /// `cache` 传入同 location 的 `open_file_cache` 句柄池（未启用则 `None`）。
    ///
    /// [`Config::validate`]: crate::core::config::Config::validate
    pub fn from_config(
        entries: &[String],
        root: Option<&Path>,
        cache: Option<Arc<OpenFileCache>>,
    ) -> Option<Self> {
        if entries.is_empty() {
            return None;
        }
        let entries = entries
            .iter()
            .map(|raw| {
                let entry = raw.trim();
                if let Some(code) = entry.strip_prefix('=') {
                    return Entry::Status(code.trim().parse().unwrap_or(404));
                }
                if let Some(name) = entry.strip_prefix('@') {
                    return Entry::Named(name.to_string());
                }
                Entry::Template {
                    template: entry.to_string(),
                    want_dir: entry.ends_with('/'),
                }
            })
            .collect();
        Some(Self {
            entries,
            root: root.map(Path::to_path_buf),
            cache,
        })
    }

    /// 对当前 URI（可含查询串）执行候选探测。
    pub async fn resolve(&self, uri: &str) -> TryOutcome {
        let (path, query) = match uri.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (uri, None),
        };
        let last = self.entries.len().saturating_sub(1);
        // 单次请求内的路径判定备忘：`$uri` 与 `$uri/` 经 `resolve_path`
        // 归一化后常常是同一条路径（尾斜杠会被折叠），不备忘就会把同一个
        // `stat` 做两遍——SPA 深链接每请求都走这条路径。
        let mut probed: Vec<(PathBuf, Option<Kind>)> = Vec::new();

        for (i, entry) in self.entries.iter().enumerate() {
            match entry {
                // 校验保证 `Status` / `Named` 只出现在最后一项。
                Entry::Status(code) => return TryOutcome::Status(*code),
                Entry::Named(name) => return TryOutcome::Named(name.clone()),
                Entry::Template { template, want_dir } => {
                    // `$uri/` 在 URI 本身以 `/` 结尾时会拼出 `//`，直接比对
                    // 会「看着一样却判不相等」并多跳一次，故先归一化。
                    let candidate = normalize_slashes(&template.replace("$uri", path));
                    if self.exists(&candidate, *want_dir, &mut probed).await {
                        if candidate == path {
                            return TryOutcome::Pass;
                        }
                        return TryOutcome::Redirect(with_query(&candidate, query));
                    }
                    if i == last {
                        // 兜底路径：无论是否存在都跳过去，由后续阶段决定结果。
                        return TryOutcome::Redirect(with_query(&candidate, query));
                    }
                }
            }
        }
        TryOutcome::Pass
    }

    /// 候选是否命中（尾斜杠要求目录，否则要求普通文件）。
    ///
    /// `probed` 是本次请求内的备忘：同一路径只 `stat` 一次。
    async fn exists(
        &self,
        uri_path: &str,
        want_dir: bool,
        probed: &mut Vec<(PathBuf, Option<Kind>)>,
    ) -> bool {
        // 无 `static.root` 时没有任何可信的拼接基准，一律判未命中。
        let Some(root) = &self.root else {
            return false;
        };
        // `resolve_path` 已做 percent-decoding 与目录穿越拦截。
        let Some(path) = resolve_path(root, uri_path) else {
            return false;
        };
        let kind = self.kind_of(&path, probed).await;
        match kind {
            Some(Kind::File) => !want_dir,
            Some(Kind::Dir) => want_dir,
            None => false,
        }
    }

    /// 判定路径类型（文件 / 目录 / 不存在），带本次请求内的备忘。
    async fn kind_of(
        &self,
        path: &Path,
        probed: &mut Vec<(PathBuf, Option<Kind>)>,
    ) -> Option<Kind> {
        if let Some((_, kind)) = probed.iter().find(|(p, _)| p == path) {
            return *kind;
        }
        let kind = self.probe(path).await;
        probed.push((path.to_path_buf(), kind));
        kind
    }

    /// 真正做判定：缓存命中等价于「普通文件」；未命中用一次 `stat`。
    async fn probe(&self, path: &Path) -> Option<Kind> {
        let Some(cache) = &self.cache else {
            let meta = tokio::fs::metadata(path).await.ok()?;
            return Some(Kind::of(&meta));
        };

        // 1. 纯内存快查：`valid` 窗口内的稳定热点零系统调用。
        //    缓存只保留普通文件（目录不入缓存），命中必定是文件。
        if cache.try_get(path).is_some() {
            return Some(Kind::File);
        }
        // 2. 未命中：一次 `stat`（失败路径只需这一次系统调用，比走 `open`
        //    便宜一个数量级——SPA 的深链接每个请求都会在 `$uri` 上失败）。
        let meta = tokio::fs::metadata(path).await.ok()?;
        let kind = Kind::of(&meta);
        if kind == Kind::File {
            // 3. 命中普通文件：顺手把句柄塞进缓存，随后的 serve 直接命中，
            //    这次 `open` 不是额外开销，而是把 serve 的那次提前做掉。
            let cache = Arc::clone(cache);
            let path = path.to_path_buf();
            let _ = tokio::task::spawn_blocking(move || cache.get_or_open(&path)).await;
        }
        Some(kind)
    }
}

/// 路径类型（只区分 `try_files` 关心的两种情况）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    File,
    Dir,
}

impl Kind {
    fn of(meta: &std::fs::Metadata) -> Self {
        if meta.is_dir() { Self::Dir } else { Self::File }
    }
}

/// 把原查询串挂到跳转目标上（nginx 内部跳转会保留查询串）。
fn with_query(target: &str, query: Option<&str>) -> String {
    match query {
        Some(q) if !target.contains('?') => format!("{target}?{q}"),
        _ => target.to_string(),
    }
}

/// 折叠连续 `/`（仅用于候选串归一化：`$uri` + `/` 这类拼接产物）。
fn normalize_slashes(path: &str) -> String {
    if !path.contains("//") {
        return path.to_string();
    }
    let mut out = String::with_capacity(path.len());
    let mut prev_slash = false;
    for ch in path.chars() {
        if ch == '/' {
            if prev_slash {
                continue;
            }
            prev_slash = true;
        } else {
            prev_slash = false;
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dir(tag: &str) -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "sluicegate-tryfiles-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn block_on<F: std::future::Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(f)
    }

    fn entries(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn empty_list_is_disabled() {
        assert!(TryFiles::from_config(&[], Some(Path::new("/tmp")), None).is_none());
    }

    #[test]
    fn passes_when_first_candidate_is_current_uri() {
        let root = dir("pass");
        std::fs::write(root.join("a.txt"), b"x").unwrap();
        let tf =
            TryFiles::from_config(&entries(&["$uri", "/index.html"]), Some(&root), None).unwrap();
        assert_eq!(block_on(tf.resolve("/a.txt")), TryOutcome::Pass);
        // 命中第一个候选时不影响查询串。
        assert_eq!(block_on(tf.resolve("/a.txt?x=1")), TryOutcome::Pass);
    }

    #[test]
    fn falls_back_to_last_candidate_with_query_preserved() {
        let root = dir("fallback");
        std::fs::write(root.join("index.html"), b"x").unwrap();
        let tf =
            TryFiles::from_config(&entries(&["$uri", "/index.html"]), Some(&root), None).unwrap();
        assert_eq!(
            block_on(tf.resolve("/missing?x=1")),
            TryOutcome::Redirect("/index.html?x=1".into())
        );
    }

    #[test]
    fn directory_candidate_requires_trailing_slash() {
        let root = dir("dir");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        let tf = TryFiles::from_config(
            &entries(&["$uri", "$uri/", "/index.html"]),
            Some(&root),
            None,
        )
        .unwrap();
        // 无尾斜杠的 `$uri` 只认普通文件 → 目录不命中，落到 `$uri/`。
        assert_eq!(
            block_on(tf.resolve("/sub")),
            TryOutcome::Redirect("/sub/".into())
        );
        // 已是 `/sub/` 时 `$uri/` 与原 URI 相同 → 原地服务。
        assert_eq!(block_on(tf.resolve("/sub/")), TryOutcome::Pass);
    }

    #[test]
    fn status_fallback_returns_code() {
        let root = dir("status");
        let tf = TryFiles::from_config(&entries(&["$uri", "=404"]), Some(&root), None).unwrap();
        assert_eq!(block_on(tf.resolve("/missing")), TryOutcome::Status(404));
    }

    #[test]
    fn escape_attempt_never_hits() {
        let root = dir("escape");
        let tf = TryFiles::from_config(&entries(&["$uri", "=403"]), Some(&root), None).unwrap();
        // 目录穿越被 `resolve_path` 拦住 → 视为不命中，走兜底状态码。
        assert_eq!(
            block_on(tf.resolve("/../../etc/passwd")),
            TryOutcome::Status(403)
        );
    }

    /// 末项 `@name`：命中即内部跳转到命名 location，且不带查询串。
    #[test]
    fn named_fallback_targets_named_location() {
        let root = dir("named");
        let tf = TryFiles::from_config(&entries(&["$uri", "@backend"]), Some(&root), None).unwrap();
        assert_eq!(
            block_on(tf.resolve("/spa/deep/link?a=1")),
            TryOutcome::Named("backend".into())
        );
        // 文件存在时仍走静态，不触发 `@name`。
        std::fs::write(root.join("a.txt"), b"x").unwrap();
        assert_eq!(block_on(tf.resolve("/a.txt")), TryOutcome::Pass);
    }

    /// 没有 `static.root`（location 只有 `@name` / `=CODE` 兜底）时，
    /// 路径候选一律未命中——不能退化成拿默认根去 `stat` 真实文件系统。
    #[test]
    fn path_candidates_miss_without_static_root() {
        std::fs::write(
            std::env::temp_dir().join("sluicegate-no-root-probe.txt"),
            b"x",
        )
        .unwrap();
        let tf = TryFiles::from_config(&entries(&["$uri", "/tmp", "=404"]), None, None).unwrap();
        assert_eq!(block_on(tf.resolve("/etc/passwd")), TryOutcome::Status(404));
    }

    /// 接上 `open_file_cache` 后：探测命中会顺手把句柄塞进缓存，
    /// 随后再探测同一路径必须零系统调用（`hits` 增长）。
    #[test]
    fn probing_populates_shared_open_file_cache() {
        let root = dir("cache");
        std::fs::write(root.join("a.txt"), b"x").unwrap();
        let cache = Arc::new(OpenFileCache::new(
            crate::core::config::OpenFileCacheParams {
                max: 8,
                valid: std::time::Duration::from_secs(60),
                inactive: std::time::Duration::from_secs(60),
                min_uses: 1,
                errors: false,
            },
        ));
        let tf = TryFiles::from_config(
            &entries(&["$uri", "/index.html"]),
            Some(&root),
            Some(Arc::clone(&cache)),
        )
        .unwrap();

        assert_eq!(block_on(tf.resolve("/a.txt")), TryOutcome::Pass);
        let after_miss = cache.stats();
        assert_eq!(after_miss.hits, 0, "首次探测必须走系统调用");
        assert_eq!(after_miss.misses, 1, "命中普通文件应把句柄预热进缓存");

        assert_eq!(block_on(tf.resolve("/a.txt")), TryOutcome::Pass);
        let after_hit = cache.stats();
        assert_eq!(after_hit.hits, 1, "第二次探测应命中内存缓存");
        assert_eq!(after_hit.misses, 1, "不应再产生 open");
    }

    /// 目录候选不消费缓存：缓存只存普通文件，`$uri/` 走 `stat` 判定。
    #[test]
    fn directory_candidate_bypasses_cache() {
        let root = dir("cache-dir");
        std::fs::create_dir_all(root.join("sub")).unwrap();
        let cache = Arc::new(OpenFileCache::new(
            crate::core::config::OpenFileCacheParams {
                max: 8,
                valid: std::time::Duration::from_secs(60),
                inactive: std::time::Duration::from_secs(60),
                min_uses: 1,
                errors: false,
            },
        ));
        let tf = TryFiles::from_config(
            &entries(&["$uri", "$uri/"]),
            Some(&root),
            Some(Arc::clone(&cache)),
        )
        .unwrap();

        assert_eq!(
            block_on(tf.resolve("/sub")),
            TryOutcome::Redirect("/sub/".into())
        );
        let stats = cache.stats();
        assert_eq!(stats.hits, 0, "目录不应命中文件缓存");
        assert_eq!(stats.misses, 0, "目录不应被写入文件缓存");
    }
}
