//! 配置系统：YAML → 类型化配置，加载期全量校验。
//!
//! M0 聚焦「最小可校验闭环」：能加载规划中的完整 YAML，并对
//! `servers` / `listen` 等启动必需项做非空校验，错误信息带定位上下文。
//! `location` / `upstream` 的字段级严格化留待对应里程碑（M1/M2）补齐。

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::net::IpAddr;
use std::path::Path;
use std::time::Duration;

use serde::Deserialize;

/// 请求体缺省上限（1m）：与 nginx `client_max_body_size` 的缺省值一致。
pub const DEFAULT_CLIENT_MAX_BODY_SIZE: usize = 1024 * 1024;

/// keep-alive 空闲连接缺省超时（75s）：与 nginx `keepalive_timeout` 缺省值一致。
pub const DEFAULT_KEEPALIVE_TIMEOUT_SECS: u64 = 75;
/// 读请求头缺省超时（60s）：与 nginx `client_header_timeout` 缺省值一致。
pub const DEFAULT_CLIENT_HEADER_TIMEOUT_SECS: u64 = 60;
/// 读请求体缺省超时（60s）：与 nginx `client_body_timeout` 缺省值一致。
pub const DEFAULT_CLIENT_BODY_TIMEOUT_SECS: u64 = 60;
/// 写响应缺省超时（60s）：与 nginx `send_timeout` 缺省值一致。
pub const DEFAULT_SEND_TIMEOUT_SECS: u64 = 60;
/// 请求头缺省上限（32k）：与 nginx `large_client_header_buffers 4 8k` 的总量一致。
pub const DEFAULT_CLIENT_HEADER_SIZE: usize = 32 * 1024;
/// 优雅退出缺省排空上限（10s）：nginx `worker_shutdown_timeout` 缺省关闭，
/// 网关场景下必须有一个上限，否则滚动发布会被慢连接无限拖住。
pub const DEFAULT_SHUTDOWN_TIMEOUT_SECS: u64 = 10;

/// 顶层配置，对应 `sluicegate.yaml`。
#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// 事件循环 worker 线程数；缺省由 tokio 决定（= CPU 核数）。
    #[serde(default)]
    pub worker_threads: Option<usize>,
    /// 单 worker 最大并发连接数（当前仅作记录，未强制）。
    #[serde(default)]
    pub worker_connections: Option<usize>,
    /// 虚拟服务器列表，启动必需，至少一项。
    #[serde(default)]
    pub servers: Vec<ServerConfig>,
    /// 上游服务池，key 为 upstream 名。字段级校验留待 M2。
    #[serde(default)]
    pub upstreams: HashMap<String, UpstreamConfig>,
    /// HTTP 通用配置（keepalive / gzip 等），M0 仅解析不生效。
    #[serde(default)]
    pub http: Option<HttpConfig>,
    /// 日志配置，M0 仅解析，初始化见 `core::log`。
    #[serde(default)]
    pub log: Option<LogConfig>,
}

/// 单个 server 块。
///
/// 同 [`LocationConfig`]，`Default` 仅供测试字面量增量扩展使用。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ServerConfig {
    /// 监听地址，如 `0.0.0.0:80`，至少一项。
    #[serde(default)]
    pub listen: Vec<String>,
    /// 虚拟主机名，M0 仅解析不参与匹配。
    #[serde(default)]
    pub server_name: Option<String>,
    /// location 规则（M1 起类型化；`proxy` 字段留待 M2 严格化）。
    #[serde(default)]
    pub locations: Vec<LocationConfig>,
    /// TLS 终止配置；存在则该 server 的全部 `listen` 走 HTTPS。
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    /// 是否启用 HTTP/2（h2，经 TLS ALPN 协商）；`true` 时须同时配置 `tls`。
    #[serde(default)]
    pub http2: bool,
}

/// 单个 location 块。
///
/// 实现 `Default` 是给测试用的便利：新增字段时只需在字面量末尾补
/// `..Default::default()`，不必逐个测试同步全字段（历史上每次加字段都要
/// 改十几个测试文件）。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct LocationConfig {
    /// 匹配路径：前缀匹配，`~ ` / `~* ` 开头的正则，或 `@name` 命名 location。
    ///
    /// `@name` 只供内部跳转（`try_files` 末项）使用，不参与正常 URI 路由
    /// （对齐 nginx：命名 location 不能被请求直接命中）。
    pub path: String,
    /// 静态文件服务配置（`static` 为 Rust 保留字，故字段名用 `static_config`）。
    #[serde(rename = "static")]
    pub static_config: Option<StaticConfig>,
    /// 反向代理配置（M2）。
    #[serde(default)]
    pub proxy: Option<ProxyConfig>,
    /// `return` 指令：直接返回状态码 / 重定向。
    #[serde(rename = "return")]
    pub return_directive: Option<ReturnConfig>,
    /// `rewrite` 规则列表，按序匹配。
    #[serde(default)]
    pub rewrite: Vec<RewriteConfig>,
    /// `limit_req` 令牌桶限流。
    #[serde(default)]
    pub limit_req: Option<LimitReqConfig>,
    /// `limit_conn` 并发连接数上限。
    #[serde(default)]
    pub limit_conn: Option<u32>,
    /// `stub_status`：命中该 location 时返回运行时指标文本（对标 nginx）。
    #[serde(default)]
    pub stub_status: bool,
    /// `try_files`：按序探测候选路径，命中即内部跳转；最后一项作为兜底。
    ///
    /// 候选相对同 location 的 `static.root` 解析，支持 `$uri` 变量与结尾
    /// `/`（只有尾斜杠的候选才接受目录）。最后一项可以是 `/path`（内部
    /// 跳转，找不到就 404）、`@name`（跳到命名 location，常用于兜底到
    /// 反向代理）或 `=CODE`（直接返回该状态码）。
    #[serde(default)]
    pub try_files: Vec<String>,
    /// `allow` / `deny` 访问控制规则，**按书写顺序求值，首条匹配即生效**。
    ///
    /// 语义对标 nginx 的 `allow` / `deny` 指令序列：两条指令在配置文件里的
    /// 先后就是优先级，因此这里用**序列**而不是 `allow: [] / deny: []` 两个
    /// 列表——映射表的两个键无法表达交错顺序（`allow 10.1.2.0/24` 写在
    /// `deny 10.0.0.0/8` 之前时，前者必须胜出）。
    ///
    /// 全部规则都不命中 → 放行（等价于 nginx 规则表末尾的隐式 `allow all`）。
    #[serde(default)]
    pub access: Vec<AccessRuleConfig>,
    /// `error_page`：状态码 → 跳转目标（`/path` 或 `@name`）。
    ///
    /// 目标可写 `=CODE` 前缀强制状态码，或单独的 `=` 沿用跳转后请求的状态码；
    /// 不带前缀时**保留原始错误码**（nginx 缺省行为：`error_page 404 /404.html`
    /// 返回的仍是 404，只是 body 换成了 404.html 的内容）。
    #[serde(default)]
    pub error_page: BTreeMap<u16, String>,
}

/// `allow` / `deny` 的单条规则。
///
/// YAML 写法刻意贴近 nginx 指令，一眼能看出顺序与方向：
///
/// ```yaml
/// access:
///   - allow 10.1.2.0/24
///   - deny 10.0.0.0/8
///   - deny all
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AccessRuleConfig {
    /// `allow <CIDR | all>`
    Allow(String),
    /// `deny <CIDR | all>`
    Deny(String),
}

impl<'de> Deserialize<'de> for AccessRuleConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        let s = raw.trim();
        let (kind, value) = s
            .split_once(char::is_whitespace)
            .map(|(k, v)| (k, v.trim()))
            .unwrap_or((s, ""));
        if value.is_empty() {
            return Err(serde::de::Error::custom(format!(
                "`{raw}` 缺少地址（示例 `allow 10.0.0.0/8`、`deny all`）"
            )));
        }
        match kind.to_ascii_lowercase().as_str() {
            "allow" => Ok(AccessRuleConfig::Allow(value.to_string())),
            "deny" => Ok(AccessRuleConfig::Deny(value.to_string())),
            other => Err(serde::de::Error::custom(format!(
                "未知规则 `{other}`（只支持 `allow` / `deny`）"
            ))),
        }
    }
}

impl AccessRuleConfig {
    /// 该规则是放行（`true`）还是拒绝（`false`）。
    pub fn is_allow(&self) -> bool {
        matches!(self, AccessRuleConfig::Allow(_))
    }

    /// 规则里的地址表达式（CIDR 或 `all`）。
    pub fn value(&self) -> &str {
        match self {
            AccessRuleConfig::Allow(v) | AccessRuleConfig::Deny(v) => v,
        }
    }
}

/// 解析后的 IPv4 / IPv6 网段（`allow` / `deny` 的地址部分）。
///
/// 语法与 nginx 一致：`all`、`10.0.0.0/8`、`::1/128`；裸地址按单主机处理
/// （`192.168.1.5` 等价于 `192.168.1.5/32`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IpCidr {
    base: IpAddr,
    prefix: u8,
}

impl IpCidr {
    /// 解析 CIDR；`all` 不在此处表示（由调用方单独处理）。
    pub fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        if s.is_empty() {
            return Err("地址为空".to_string());
        }
        if s.eq_ignore_ascii_case("all") {
            return Err("`all` 不是网段，请用 AccessTarget 解析".to_string());
        }
        let (addr_part, prefix_part) = match s.split_once('/') {
            Some((a, p)) => (a.trim(), Some(p.trim())),
            None => (s, None),
        };
        let base: IpAddr = addr_part
            .parse()
            .map_err(|_| format!("`{s}` 的地址部分不是合法 IP"))?;
        let max = if base.is_ipv4() { 32 } else { 128 };
        let prefix = match prefix_part {
            Some(p) => {
                let n: u8 = p.parse().map_err(|_| format!("`{s}` 的前缀长度不是数字"))?;
                if n > max {
                    return Err(format!("`{s}` 的前缀长度超过 {max}"));
                }
                n
            }
            // 裸地址按单主机处理（对齐 nginx：`allow 192.168.1.5;`）。
            None => max,
        };
        Ok(Self { base, prefix })
    }

    /// 该网段是否包含 `ip`。
    ///
    /// IPv4 规则同样匹配 IPv4-mapped IPv6 对端地址（`::ffff:1.2.3.4`）——
    /// 双栈监听下 `peer.ip()` 可能给出映射形式，不归一化会导致规则静默失效。
    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = normalize_mapped(ip);
        match (self.base, ip) {
            (IpAddr::V4(net), IpAddr::V4(addr)) => {
                let mask = v4_mask(self.prefix);
                u32::from_be_bytes(net.octets()) & mask == u32::from_be_bytes(addr.octets()) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(addr)) => {
                let mask = v6_mask(self.prefix);
                u128::from_be_bytes(net.octets()) & mask
                    == u128::from_be_bytes(addr.octets()) & mask
            }
            _ => false,
        }
    }
}

/// 把 IPv4-mapped IPv6（`::ffff:a.b.c.d`）归一成 IPv4，其余原样返回。
pub fn normalize_mapped(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => IpAddr::V4(v4),
            None => ip,
        },
        IpAddr::V4(_) => ip,
    }
}

fn v4_mask(prefix: u8) -> u32 {
    if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    }
}

fn v6_mask(prefix: u8) -> u128 {
    if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    }
}

/// `error_page` 命中后返回给客户端的状态码口径。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorPageStatus {
    /// 保留原始错误码（缺省）。
    Keep,
    /// 沿用跳转后请求的状态码（目标写成 `= /path`）。
    Follow,
    /// 强制指定状态码（目标写成 `=200 /path`）。
    Force(u16),
}

/// 解析后的 `error_page` 目标。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ErrorPageTarget {
    /// 状态码口径。
    pub status: ErrorPageStatus,
    /// 跳转目标：`/path` 或 `@name`（保留前缀字符）。
    pub target: String,
}

/// 解析 `error_page` 的值：`[@][=CODE] <目标>`。
///
/// 合法写法与 nginx 一致：
///
/// ```text
/// /404.html        → 保留原始错误码
/// = /fallback      → 用跳转后的状态码
/// =200 /ok.html    → 强制 200
/// @fallback        → 保留原始错误码，跳到命名 location
/// = @fallback      → 用命名 location 实际产出的状态码
/// ```
pub fn parse_error_page_target(raw: &str) -> Result<ErrorPageTarget, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("目标为空（示例 `@fallback` 或 `/404.html`）".to_string());
    }
    let (status, rest) = match s.strip_prefix('=') {
        Some(after) => {
            let after = after.trim_start();
            let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
            if digits.is_empty() {
                (ErrorPageStatus::Follow, after.trim_start())
            } else {
                let code: u16 = digits
                    .parse()
                    .map_err(|_| format!("状态码非法: `{digits}`"))?;
                if !(100..=599).contains(&code) {
                    return Err(format!("状态码越界: `{code}`（应在 100..=599）"));
                }
                (
                    ErrorPageStatus::Force(code),
                    after[digits.len()..].trim_start(),
                )
            }
        }
        None => (ErrorPageStatus::Keep, s),
    };
    if rest.is_empty() {
        return Err(format!("`{s}` 缺少跳转目标"));
    }
    if !(rest.starts_with('/') || rest.starts_with('@')) {
        return Err(format!(
            "目标 `{rest}` 须以 `/`（URI 内部跳转）或 `@`（命名 location）开头"
        ));
    }
    Ok(ErrorPageTarget {
        status,
        target: rest.to_string(),
    })
}

/// `return` 指令配置。
#[derive(Debug, Clone, Deserialize)]
pub struct ReturnConfig {
    /// 返回状态码（3xx 时 `body` 作为 `Location`，否则作为响应体）。
    pub status: u16,
    /// 重定向目标 URL 或响应体文本。
    #[serde(default)]
    pub body: Option<String>,
}

/// `rewrite` 规则：正则替换 URI。
#[derive(Debug, Clone, Deserialize)]
pub struct RewriteConfig {
    /// 正则模式（匹配 URI 路径）。
    pub pattern: String,
    /// 替换模板（支持 `$1`..`$9` 反向引用）。
    pub replacement: String,
    /// `true` => 302 重定向；`false` => 内部重写（重新路由，默认）。
    #[serde(default)]
    pub redirect: bool,
}

/// `limit_req` 令牌桶限流配置。
#[derive(Debug, Clone, Deserialize)]
pub struct LimitReqConfig {
    /// 每秒补充的令牌数（r/s）。
    pub rate: u32,
    /// 桶容量（允许的突发）。
    #[serde(default)]
    pub burst: u32,
}

/// 反向代理配置。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ProxyConfig {
    /// 指向 `upstreams` 中的 upstream 名。
    pub upstream: String,
    /// 到上游的建连超时，如 `30s`；缺省 60s。
    ///
    /// 历史字段名（等价于 `connect_timeout`），保留以兼容既有配置。
    #[serde(default)]
    pub timeout: Option<String>,
    /// 建连超时（对标 nginx `proxy_connect_timeout`），覆盖 `timeout`。
    #[serde(default)]
    pub connect_timeout: Option<String>,
    /// 读上游响应超时（对标 nginx `proxy_read_timeout`，缺省 60s）。
    ///
    /// 语义：**单次**读操作无进展即超时（不是整段响应总时长），故大文件
    /// 只要持续有数据就不会被误杀。
    #[serde(default)]
    pub read_timeout: Option<String>,
    /// 写上游请求超时（对标 nginx `proxy_send_timeout`，缺省 60s），同样是
    /// 单次写操作无进展的超时。
    #[serde(default)]
    pub send_timeout: Option<String>,
    /// 失败重试次数（对标 nginx `proxy_next_upstream_tries`，缺省 1）。
    ///
    /// 只在「复用连接已失效」或「幂等方法（GET/HEAD/OPTIONS）未拿到响应」时
    /// 重试，避免非幂等请求被重复提交。
    #[serde(default)]
    pub retries: Option<u32>,
    /// 响应体在内存中的缓冲上限，如 `1m`（缺省 1m）。
    ///
    /// 超过后把响应体溢写到临时文件并以 sendfile 送出，避免「一次大文件
    /// 下载 = 一份大内存」把网关打爆（对标 nginx `proxy_buffers` +
    /// `proxy_max_temp_file_size` 的合并简化）。
    #[serde(default)]
    pub max_buffer_size: Option<String>,
    /// 响应体硬上限，如 `100m`；`0`/缺省表示不限制。
    ///
    /// 超过直接中断回源并回 `502`，用于给「上游返回超大响应」兜底。
    #[serde(default)]
    pub max_response_size: Option<String>,
    /// 缓存 zone 名（`http.proxy_cache` 中定义）；启用后 GET/HEAD 可命中缓存。
    #[serde(default)]
    pub cache: Option<String>,
    /// 是否允许缓存「带凭证」（`Cookie` / `Authorization`）的请求，缺省 `false`。
    ///
    /// 缺省不缓存是安全侧选择：缓存 key 不含 Cookie/Authorization，若放行，
    /// 同一个 URL 下 A 用户的私有响应会被 B 用户命中。
    #[serde(default)]
    pub cache_credentials: Option<bool>,
    /// 状态码 → 有效期（如 `200: 10m`）；未配置时默认缓存 200/301/302
    /// （永久有效，靠 inactive / max_size 淘汰）。
    #[serde(default)]
    pub cache_valid: Option<HashMap<String, String>>,
    /// 到上游的 HTTP 版本：`1`（缺省，HTTP/1.1 keep-alive）或 `2`（h2c，
    /// 明文 prior-knowledge；对标 `proxy_http_version` 的扩展）。
    ///
    /// 选 `2` 时网关与上游复用同一条 h2 连接并多路复用请求；要求上游支持
    /// 明文 h2（prior knowledge），不支持 `Upgrade`（WebSocket）与 h2c 探测。
    #[serde(default)]
    pub http_version: Option<u8>,
    /// 到上游启用 TLS（对标 nginx `proxy_ssl_*` 指令组）。
    ///
    /// 目前**只支持与 `http_version: 2` 一起用**（上游 h2 over TLS，gRPC 等场景的
    /// 主流形态）；HTTP/1.1 over TLS 尚未实现，配在 `http_version: 1` 上会在
    /// 启动期被拒，而不是静默走明文。
    #[serde(default)]
    pub ssl: Option<ProxyTlsConfig>,
}

/// 到上游的 TLS 配置（对标 nginx `proxy_ssl_verify` / `proxy_ssl_name` /
/// `proxy_ssl_trusted_certificate`）。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ProxyTlsConfig {
    /// 是否校验证书链（对标 `proxy_ssl_verify`，缺省 **`false`**）。
    ///
    /// 缺省关闭与 nginx 一致：内网上游普遍是自签证书，默认开启会让所有请求
    /// 直接 502。要在生产校验，请同时提供 `trusted_certificate`。
    #[serde(default)]
    pub verify: bool,
    /// TLS 的 SNI 与证书校验主机名（对标 `proxy_ssl_name`）。
    ///
    /// 缺省取 upstream 服务器地址里的 host——注意**不要**指望它等于 `Host`
    /// 请求头承载的业务域名（那通常是客户端访问的域名，与上游证书无关）。
    #[serde(default)]
    pub server_name: Option<String>,
    /// 信任的 CA 证书文件（PEM，对标 `proxy_ssl_trusted_certificate`）。
    ///
    /// `verify: true` 时必填：本项目未内置系统根证书库，信任锚必须显式给出。
    #[serde(default)]
    pub trusted_certificate: Option<String>,
}

/// 静态文件服务配置。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct StaticConfig {
    /// 静态资源根目录。
    pub root: String,
    /// 目录默认索引文件，按顺序查找。
    #[serde(default)]
    pub index: Vec<String>,
    /// 是否启用目录浏览。
    #[serde(default)]
    pub autoindex: bool,
    /// `Cache-Control: max-age` 时长（对标 nginx `expires`），如 `30d`、`1h`。
    ///
    /// 缺省不输出 `Cache-Control`：浏览器会按 `Last-Modified` 启发式缓存。
    #[serde(default)]
    pub expires: Option<String>,
    /// 是否拒绝经符号链接逃出 `root`（对标 nginx `disable_symlinks on`，
    /// 缺省 `false` 与 nginx 缺省一致）。
    ///
    /// 开启后每个请求多做一次 `canonicalize`，仅在共享上传目录等
    /// 「不可信内容可写」的场景下需要。
    #[serde(default)]
    pub disable_symlinks: bool,
    /// 文件描述符缓存（对标 nginx `open_file_cache` 指令组），缺省关闭。
    ///
    /// 静态服务的每请求 `open()` 是主要系统调用开销（实测 WSL2 上约
    /// 139µs/次，占总耗时 3/4 以上），缓存 fd 后该开销只在未命中和校验
    /// 失败时出现。
    #[serde(default)]
    pub open_file_cache: Option<OpenFileCacheConfig>,
}

/// `static.open_file_cache`：打开文件句柄缓存。
///
/// 语义对齐 nginx：`valid` 窗口内直接复用 fd 不做任何系统调用；窗口过期后
/// 用一次 `stat` 比对 `dev/ino/size/mtime`，未变化则续期，变化则重开。
#[derive(Debug, Clone, Deserialize)]
pub struct OpenFileCacheConfig {
    /// 最大条目数；`0` 表示关闭（与 nginx `open_file_cache max=0` 一致）。
    #[serde(default = "default_open_file_cache_max")]
    pub max: usize,
    /// 条目有效期，如 `60s`（对标 nginx `open_file_cache_valid`，缺省 60s）。
    ///
    /// 窗口内不校验：文件被原地改写后，最迟 `valid` 后才可见（nginx 同样如此）。
    #[serde(default = "default_open_file_cache_valid")]
    pub valid: String,
    /// 条目多久未被访问即淘汰，如 `20s`（对标 `open_file_cache_inactive`）。
    #[serde(default = "default_open_file_cache_inactive")]
    pub inactive: String,
    /// 进入缓存前的最少访问次数（对标 `open_file_cache_min_uses`，缺省 1）。
    #[serde(default = "default_open_file_cache_min_uses")]
    pub min_uses: u32,
    /// 是否缓存打开失败的结果（负缓存，对标 `open_file_cache_errors`）。
    #[serde(default)]
    pub errors: bool,
}

fn default_open_file_cache_max() -> usize {
    1000
}

fn default_open_file_cache_valid() -> String {
    "60s".to_string()
}

fn default_open_file_cache_inactive() -> String {
    "20s".to_string()
}

fn default_open_file_cache_min_uses() -> u32 {
    1
}

/// `open_file_cache` 的类型化运行时参数（配置字符串已解析、缺省已回落）。
#[derive(Debug, Clone, Copy)]
pub struct OpenFileCacheParams {
    pub max: usize,
    pub valid: Duration,
    pub inactive: Duration,
    pub min_uses: u32,
    pub errors: bool,
}

impl StaticConfig {
    /// 解析出的缓存参数；`None` 表示未启用（未配置该块，或 `max: 0`）。
    ///
    /// 非法时长由 [`Config::validate`] 在启动期拦截，这里退化为缺省值。
    pub fn open_file_cache_params(&self) -> Option<OpenFileCacheParams> {
        let c = self.open_file_cache.as_ref()?;
        if c.max == 0 {
            return None;
        }
        Some(OpenFileCacheParams {
            max: c.max,
            valid: parse_duration(&c.valid).unwrap_or(Duration::from_secs(60)),
            inactive: parse_duration(&c.inactive).unwrap_or(Duration::from_secs(20)),
            min_uses: c.min_uses.max(1),
            errors: c.errors,
        })
    }
}

/// TLS 终止配置（M3）。
#[derive(Debug, Clone, Deserialize)]
pub struct TlsConfig {
    /// 证书链文件路径（PEM，含服务端证书，可含中间证书）。
    pub cert: String,
    /// 私钥文件路径（PEM，PKCS#8 或 PKCS#1）。
    pub key: String,
}

/// 上游服务池。
#[derive(Debug, Clone, Deserialize)]
pub struct UpstreamConfig {
    /// 负载均衡策略：round_robin | weighted | least_conn | ip_hash，缺省 round_robin。
    #[serde(default)]
    pub strategy: Option<String>,
    /// 后端服务器列表，至少一项。
    #[serde(default)]
    pub servers: Vec<UpstreamServer>,
    /// 主动健康检查（周期探测），缺省关闭。
    #[serde(default)]
    pub health_check: Option<HealthCheckConfig>,
    /// 动态 DNS 解析间隔（如 `30s`）：配置后，`servers` 中带域名的后端
    /// （非 IP 字面量）会周期性重新解析并热更新后端列表（对标 nginx
    /// `resolver` 动态解析；本实现用系统解析器，缺省不启用）。
    #[serde(default)]
    pub resolve_interval: Option<String>,
}

/// 主动健康检查配置。
#[derive(Debug, Clone, Deserialize)]
pub struct HealthCheckConfig {
    /// 探测间隔，如 `5s`。
    pub interval: String,
    /// 单次探测超时，如 `1s`。
    pub timeout: String,
    /// 可选 HTTP 探测路径（如 `/health`）；缺省为纯 TCP 连接探测。
    #[serde(default)]
    pub path: Option<String>,
}

/// 单个后端服务器。
#[derive(Debug, Clone, Deserialize)]
pub struct UpstreamServer {
    pub addr: String,
    /// 权重（weighted 策略用），缺省 1。
    #[serde(default = "default_weight")]
    pub weight: u32,
    /// 被动健康检查：连续失败多少次后摘除，0 表示不摘除，缺省 1。
    #[serde(default = "default_max_fails")]
    pub max_fails: u32,
    /// 摘除后多久尝试恢复，如 `10s`，缺省 10s。
    #[serde(default)]
    pub fail_timeout: Option<String>,
}

fn default_weight() -> u32 {
    1
}

fn default_max_fails() -> u32 {
    1
}

/// HTTP 通用配置。
#[derive(Debug, Clone, Default, Deserialize)]
pub struct HttpConfig {
    /// keep-alive 空闲超时；缺省 75s（对齐 nginx `keepalive_timeout`）。
    #[serde(default)]
    pub keepalive_timeout: Option<String>,
    /// 读请求头超时（对标 nginx `client_header_timeout`，缺省 60s）。
    ///
    /// 语义：从收到请求头的第一个字节起计时，整段头必须在该时间内读完；
    /// 超时回 `408` 并关闭连接。这是 slowloris（慢速慢头）的第一道闸。
    #[serde(default)]
    pub client_header_timeout: Option<String>,
    /// 读请求体超时（对标 nginx `client_body_timeout`，缺省 60s）。
    ///
    /// 语义：单次「读无进展」的超时，连续超时即断开连接。
    #[serde(default)]
    pub client_body_timeout: Option<String>,
    /// 写响应超时（对标 nginx `send_timeout`，缺省 60s），防客户端不读导致
    /// 写操作永久阻塞（slow-read）。
    #[serde(default)]
    pub send_timeout: Option<String>,
    /// 请求头总大小上限（对标 nginx `large_client_header_buffers 4 8k`，缺省 32k）。
    ///
    /// 超限回 `431 Request Header Fields Too Large` 并关闭连接，避免超大
    /// 请求头把连接缓冲区撑爆。
    #[serde(default)]
    pub client_header_size: Option<String>,
    /// 优雅退出时等待在途连接排空的上限（对标 nginx `worker_shutdown_timeout`，
    /// 缺省 10s）：到期仍有连接未结束则强制退出。
    #[serde(default)]
    pub shutdown_timeout: Option<String>,
    /// gzip 压缩配置。
    #[serde(default)]
    pub gzip: Option<GzipConfig>,
    /// proxy_cache 缓存区定义（磁盘目录 + 内存索引）。
    #[serde(default)]
    pub proxy_cache: Vec<ProxyCacheConfig>,
    /// 请求体上限（对标 nginx `client_max_body_size`），如 `1m` / `8m`。
    ///
    /// 缺省 1m（与 nginx 一致）；显式配置 `0` 表示不限制。超限时 HTTP/1.x
    /// 回 `413` 并关闭连接，HTTP/2 回 `413` 并结束该 stream。
    #[serde(default)]
    pub client_max_body_size: Option<String>,
}

/// proxy_cache 缓存区配置（对标 nginx `proxy_cache_path` 的
/// `path` + `max_size` + `inactive`；keys_zone 简化为 zone 名 + 内存索引）。
#[derive(Debug, Clone, Deserialize)]
pub struct ProxyCacheConfig {
    /// zone 名，供 location 的 `proxy.cache` 引用。
    pub name: String,
    /// 缓存目录（不存在会自动创建）。
    pub path: String,
    /// 最大磁盘占用，如 `100m`；缺省不限制，超出按最近访问 LRU 淘汰。
    #[serde(default)]
    pub max_size: Option<String>,
    /// 条目未访问多久后失效删除，如 `60m`；缺省 10m。
    #[serde(default)]
    pub inactive: Option<String>,
}

/// gzip 压缩配置。
#[derive(Debug, Clone, Deserialize)]
pub struct GzipConfig {
    /// 是否启用，缺省 true（配了 gzip 块即启用）。
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// 最小压缩字节数，小于则不压缩，缺省 1024。
    #[serde(default = "default_min_length")]
    pub min_length: usize,
    /// 参与压缩的 MIME 类型白名单。
    #[serde(default)]
    pub types: Vec<String>,
    /// 压缩级别 0-9，缺省 6。
    #[serde(default = "default_gzip_level")]
    pub level: u32,
}

fn default_true() -> bool {
    true
}

fn default_min_length() -> usize {
    1024
}

fn default_gzip_level() -> u32 {
    6
}

/// 日志配置。
#[derive(Debug, Clone, Deserialize)]
pub struct LogConfig {
    #[serde(default)]
    pub access: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
}

/// 配置加载与校验错误。
#[derive(Debug)]
pub enum ConfigError {
    /// 读取配置文件失败（路径不存在、无权限等）。
    Io(std::io::Error),
    /// YAML 语法或字段类型错误，`serde_yaml` 错误自带行列定位。
    Yaml(serde_yaml::Error),
    /// 加载期语义校验失败（如 servers 为空）。
    Validation(String),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Io(e) => write!(f, "无法读取配置文件: {e}"),
            ConfigError::Yaml(e) => write!(f, "配置解析失败: {e}"),
            ConfigError::Validation(msg) => write!(f, "配置校验失败: {msg}"),
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ConfigError::Io(e) => Some(e),
            ConfigError::Yaml(e) => Some(e),
            ConfigError::Validation(_) => None,
        }
    }
}

impl Config {
    /// 读取 `http` 下某个时长字段，缺省回落到 nginx 缺省值。
    ///
    /// 非法值由 [`Self::validate`] 在启动期拦截，这里退化为缺省值即可。
    fn http_duration(
        &self,
        pick: impl Fn(&HttpConfig) -> Option<&String>,
        default_secs: u64,
    ) -> Duration {
        self.http
            .as_ref()
            .and_then(pick)
            .and_then(|s| parse_duration(s))
            .unwrap_or(Duration::from_secs(default_secs))
    }

    /// keep-alive 空闲超时（缺省 75s）。
    pub fn keepalive_timeout(&self) -> Duration {
        self.http_duration(
            |h| h.keepalive_timeout.as_ref(),
            DEFAULT_KEEPALIVE_TIMEOUT_SECS,
        )
    }

    /// 读请求头超时（缺省 60s）。
    pub fn client_header_timeout(&self) -> Duration {
        self.http_duration(
            |h| h.client_header_timeout.as_ref(),
            DEFAULT_CLIENT_HEADER_TIMEOUT_SECS,
        )
    }

    /// 读请求体超时（缺省 60s）。
    pub fn client_body_timeout(&self) -> Duration {
        self.http_duration(
            |h| h.client_body_timeout.as_ref(),
            DEFAULT_CLIENT_BODY_TIMEOUT_SECS,
        )
    }

    /// 写响应超时（缺省 60s）。
    pub fn send_timeout(&self) -> Duration {
        self.http_duration(|h| h.send_timeout.as_ref(), DEFAULT_SEND_TIMEOUT_SECS)
    }

    /// 请求头总大小上限（字节，缺省 32k）。
    pub fn client_header_size(&self) -> usize {
        self.http
            .as_ref()
            .and_then(|h| h.client_header_size.as_deref())
            .and_then(parse_size)
            .map(|b| b.min(usize::MAX as u64) as usize)
            .filter(|b| *b > 0)
            .unwrap_or(DEFAULT_CLIENT_HEADER_SIZE)
    }

    /// 优雅退出排空上限（缺省 10s）。
    pub fn shutdown_timeout(&self) -> Duration {
        self.http_duration(
            |h| h.shutdown_timeout.as_ref(),
            DEFAULT_SHUTDOWN_TIMEOUT_SECS,
        )
    }

    /// 生效的请求体上限（字节）；`None` 表示不限制。
    ///
    /// `http.client_max_body_size` 未配置时取 nginx 缺省 1m；显式 `0` 关闭限制。
    /// 非法值由 [`Self::validate`] 拦截，此处退化为缺省值。
    pub fn client_max_body_limit(&self) -> Option<usize> {
        match self
            .http
            .as_ref()
            .and_then(|h| h.client_max_body_size.as_deref())
        {
            Some(s) => parse_size(s)
                .filter(|b| *b > 0)
                .map(|b| b.min(usize::MAX as u64) as usize),
            None => Some(DEFAULT_CLIENT_MAX_BODY_SIZE),
        }
    }

    /// 从文件加载并校验配置。
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let content = std::fs::read_to_string(path).map_err(ConfigError::Io)?;
        let config: Config = serde_yaml::from_str(&content).map_err(ConfigError::Yaml)?;
        config.validate()?;
        Ok(config)
    }

    /// 加载期全量校验，错误信息含定位上下文。
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.servers.is_empty() {
            return Err(ConfigError::Validation(
                "至少需要一个 `servers` 条目".to_string(),
            ));
        }
        // 同一监听地址上不允许出现重复的 `server_name`（否则请求该走哪个
        // server 块只能靠配置顺序，属于隐性陷阱）。
        let mut names: HashMap<(String, String), usize> = HashMap::new();
        for (i, server) in self.servers.iter().enumerate() {
            if server.listen.is_empty() {
                return Err(ConfigError::Validation(format!(
                    "servers[{i}] 缺少 `listen` 地址"
                )));
            }
            if let Some(name) = server.server_name.as_deref().map(str::trim) {
                if !name.is_empty() {
                    for addr in &server.listen {
                        let key = (addr.clone(), name.to_ascii_lowercase());
                        if let Some(prev) = names.insert(key, i) {
                            return Err(ConfigError::Validation(format!(
                                "servers[{i}] 与 servers[{prev}] 在同一监听地址上重复声明 server_name `{name}`"
                            )));
                        }
                    }
                }
            }
            if let Some(tls) = &server.tls {
                if tls.cert.trim().is_empty() || tls.key.trim().is_empty() {
                    return Err(ConfigError::Validation(format!(
                        "servers[{i}].tls 需同时提供 `cert` 与 `key` 路径"
                    )));
                }
            }
            // HTTP/2 仅支持经 TLS ALPN 协商（对标浏览器主流场景），故要求配 `tls`。
            if server.http2 && server.tls.is_none() {
                return Err(ConfigError::Validation(format!(
                    "servers[{i}] 启用 `http2` 须同时配置 `tls`（HTTP/2 经 TLS ALPN 协商）"
                )));
            }
            let mut seen_paths: HashMap<&str, usize> = HashMap::new();
            // 命名 location 名单：`try_files` 末项 `@name` 必须在此集合内，
            // 否则那条兜底永远不会命中（表现为「配了等于没配」）。
            let named_locations: HashSet<&str> = server
                .locations
                .iter()
                .filter_map(|l| l.path.strip_prefix('@'))
                .collect();
            for (j, loc) in server.locations.iter().enumerate() {
                if loc.path.trim().is_empty() {
                    return Err(ConfigError::Validation(format!(
                        "servers[{i}].locations[{j}] 的 `path` 不能为空"
                    )));
                }
                if let Some(prev) = seen_paths.insert(loc.path.as_str(), j) {
                    return Err(ConfigError::Validation(format!(
                        "servers[{i}] 中 location `{}` 重复（locations[{prev}] 与 locations[{j}]）",
                        loc.path
                    )));
                }
                // `@name` 是命名 location：只能被内部跳转命中，名字须非空且
                // 不含 `/`（否则与 URI 前缀 location 混淆，读者会以为它能被
                // 请求直接访问）。
                if let Some(name) = loc.path.strip_prefix('@') {
                    if name.is_empty() || name.contains('/') {
                        return Err(ConfigError::Validation(format!(
                            "servers[{i}].locations[{j}] 的命名 location `{}` 非法（应形如 `@backend`，`@` 后为非空名字且不含 `/`）",
                            loc.path
                        )));
                    }
                }
                if loc.static_config.is_some() && loc.proxy.is_some() {
                    return Err(ConfigError::Validation(format!(
                        "servers[{i}].locations[{j}] 不能同时配置 `static` 与 `proxy`"
                    )));
                }
                if !loc.try_files.is_empty() {
                    // 候选路径要靠 static.root 拼出文件系统路径，没有 root 时
                    // 整条指令无法生效，不能静默忽略。纯 `@name` / `=CODE`
                    // 兜底不探测文件系统，故不要求 `static`。
                    if loc.static_config.is_none() && try_files_needs_static(&loc.try_files) {
                        return Err(ConfigError::Validation(format!(
                            "servers[{i}].locations[{j}] 配置 `try_files` 须同时配置 `static`（候选按 static.root 解析）"
                        )));
                    }
                    validate_try_files(&loc.try_files, &named_locations).map_err(|msg| {
                        ConfigError::Validation(format!(
                            "servers[{i}].locations[{j}].try_files {msg}"
                        ))
                    })?;
                }
                if !loc.access.is_empty() {
                    validate_access(&loc.access).map_err(|msg| {
                        ConfigError::Validation(format!("servers[{i}].locations[{j}].access {msg}"))
                    })?;
                }
                if !loc.error_page.is_empty() {
                    validate_error_page(&loc.error_page, &named_locations).map_err(|msg| {
                        ConfigError::Validation(format!(
                            "servers[{i}].locations[{j}].error_page {msg}"
                        ))
                    })?;
                }
                if let Some(sc) = &loc.static_config {
                    if sc.root.trim().is_empty() {
                        return Err(ConfigError::Validation(format!(
                            "servers[{i}].locations[{j}].static.root 不能为空"
                        )));
                    }
                    if let Some(e) = &sc.expires {
                        if parse_duration(e).is_none() {
                            return Err(ConfigError::Validation(format!(
                                "servers[{i}].locations[{j}].static.expires 值非法: `{e}`（示例 `30d`）"
                            )));
                        }
                    }
                    if let Some(c) = &sc.open_file_cache {
                        for (name, value) in [("valid", &c.valid), ("inactive", &c.inactive)] {
                            if parse_duration(value).is_none() {
                                return Err(ConfigError::Validation(format!(
                                    "servers[{i}].locations[{j}].static.open_file_cache.{name} 值非法: `{value}`（示例 `60s`）"
                                )));
                            }
                        }
                        if c.min_uses == 0 {
                            return Err(ConfigError::Validation(format!(
                                "servers[{i}].locations[{j}].static.open_file_cache.min_uses 至少为 1"
                            )));
                        }
                    }
                }
                if let Some(proxy) = &loc.proxy {
                    if !self.upstreams.contains_key(&proxy.upstream) {
                        return Err(ConfigError::Validation(format!(
                            "servers[{i}].locations[{j}].proxy.upstream 引用了不存在的 upstream `{}`",
                            proxy.upstream
                        )));
                    }
                    if let Some(v) = proxy.http_version {
                        if v != 1 && v != 2 {
                            return Err(ConfigError::Validation(format!(
                                "servers[{i}].locations[{j}].proxy.http_version 仅支持 1 或 2，实际 `{v}`"
                            )));
                        }
                    }
                    if let Some(tls) = &proxy.ssl {
                        validate_proxy_tls(tls, proxy.http_version).map_err(|msg| {
                            ConfigError::Validation(format!(
                                "servers[{i}].locations[{j}].proxy.ssl {msg}"
                            ))
                        })?;
                    }
                    if let Some(t) = &proxy.timeout {
                        if parse_duration(t).is_none() {
                            return Err(ConfigError::Validation(format!(
                                "servers[{i}].locations[{j}].proxy.timeout 值非法: `{t}`"
                            )));
                        }
                    }
                    // 代理侧超时三件套 + 重试次数。
                    for (name, value) in [
                        ("connect_timeout", &proxy.connect_timeout),
                        ("read_timeout", &proxy.read_timeout),
                        ("send_timeout", &proxy.send_timeout),
                    ] {
                        if let Some(v) = value {
                            if parse_duration(v).is_none() {
                                return Err(ConfigError::Validation(format!(
                                    "servers[{i}].locations[{j}].proxy.{name} 值非法: `{v}`"
                                )));
                            }
                        }
                    }
                    // 响应体缓冲/上限：大小字符串。
                    for (name, value) in [
                        ("max_buffer_size", &proxy.max_buffer_size),
                        ("max_response_size", &proxy.max_response_size),
                    ] {
                        if let Some(v) = value {
                            if parse_size(v).is_none() {
                                return Err(ConfigError::Validation(format!(
                                    "servers[{i}].locations[{j}].proxy.{name} 值非法: `{v}`（示例 `1m`）"
                                )));
                            }
                        }
                    }
                    // proxy_cache：zone 必须存在；cache_valid 的状态码与时长须合法。
                    if let Some(zone) = &proxy.cache {
                        if !self
                            .http
                            .as_ref()
                            .is_some_and(|h| h.proxy_cache.iter().any(|c| &c.name == zone))
                        {
                            return Err(ConfigError::Validation(format!(
                                "servers[{i}].locations[{j}].proxy.cache 引用了不存在的缓存 zone `{zone}`"
                            )));
                        }
                    }
                    if let Some(valid) = &proxy.cache_valid {
                        for (code, dur) in valid {
                            if code.parse::<u16>().is_err() {
                                return Err(ConfigError::Validation(format!(
                                    "servers[{i}].locations[{j}].proxy.cache_valid 状态码非法: `{code}`"
                                )));
                            }
                            if parse_duration(dur).is_none() {
                                return Err(ConfigError::Validation(format!(
                                    "servers[{i}].locations[{j}].proxy.cache_valid[`{code}`] 时长非法: `{dur}`"
                                )));
                            }
                        }
                    }
                }
            }
        }
        // proxy_cache zone：name 非空唯一、path 非空、max_size/inactive 合法。
        if let Some(http) = &self.http {
            // 时长类字段：启动期必须拒绝非法值（否则会静默退化为缺省值，
            // 运维以为自己配了 5s 超时、实际跑的是 60s）。
            let durations: [(&str, &Option<String>); 5] = [
                ("keepalive_timeout", &http.keepalive_timeout),
                ("client_header_timeout", &http.client_header_timeout),
                ("client_body_timeout", &http.client_body_timeout),
                ("send_timeout", &http.send_timeout),
                ("shutdown_timeout", &http.shutdown_timeout),
            ];
            for (name, value) in durations {
                if let Some(v) = value {
                    if parse_duration(v).is_none() {
                        return Err(ConfigError::Validation(format!(
                            "http.{name} 值非法: `{v}`（示例 `60s` / `500ms`）"
                        )));
                    }
                }
            }
            if let Some(s) = &http.client_header_size {
                if parse_size(s).is_none() {
                    return Err(ConfigError::Validation(format!(
                        "http.client_header_size 值非法: `{s}`（示例 `32k`）"
                    )));
                }
            }
            if let Some(s) = &http.client_max_body_size {
                if parse_size(s).is_none() {
                    return Err(ConfigError::Validation(format!(
                        "http.client_max_body_size 值非法: `{s}`（示例 `1m`；`0` 表示不限制）"
                    )));
                }
            }
            let mut seen_zones: HashMap<&str, usize> = HashMap::new();
            for (k, zone) in http.proxy_cache.iter().enumerate() {
                if zone.name.trim().is_empty() {
                    return Err(ConfigError::Validation(format!(
                        "http.proxy_cache[{k}].name 不能为空"
                    )));
                }
                if zone.path.trim().is_empty() {
                    return Err(ConfigError::Validation(format!(
                        "http.proxy_cache[`{}`].path 不能为空",
                        zone.name
                    )));
                }
                if let Some(prev) = seen_zones.insert(zone.name.as_str(), k) {
                    return Err(ConfigError::Validation(format!(
                        "http.proxy_cache zone 名重复: `{}`（[{prev}] 与 [{k}]）",
                        zone.name
                    )));
                }
                if let Some(s) = &zone.max_size {
                    if parse_size(s).is_none() {
                        return Err(ConfigError::Validation(format!(
                            "http.proxy_cache[`{}`].max_size 值非法: `{s}`",
                            zone.name
                        )));
                    }
                }
                if let Some(d) = &zone.inactive {
                    if parse_duration(d).is_none() {
                        return Err(ConfigError::Validation(format!(
                            "http.proxy_cache[`{}`].inactive 值非法: `{d}`",
                            zone.name
                        )));
                    }
                }
            }
        }
        for (name, upstream) in &self.upstreams {
            if upstream.servers.is_empty() {
                return Err(ConfigError::Validation(format!(
                    "upstream `{name}` 至少需要一个 servers 条目"
                )));
            }
            if let Some(hc) = &upstream.health_check {
                if parse_duration(&hc.interval).is_none() {
                    return Err(ConfigError::Validation(format!(
                        "upstream `{name}`.health_check.interval 值非法: `{}`",
                        hc.interval
                    )));
                }
                if parse_duration(&hc.timeout).is_none() {
                    return Err(ConfigError::Validation(format!(
                        "upstream `{name}`.health_check.timeout 值非法: `{}`",
                        hc.timeout
                    )));
                }
            }
            if let Some(ri) = &upstream.resolve_interval {
                if parse_duration(ri).is_none() {
                    return Err(ConfigError::Validation(format!(
                        "upstream `{name}`.resolve_interval 值非法: `{ri}`"
                    )));
                }
            }
            for (k, s) in upstream.servers.iter().enumerate() {
                if let Some(ft) = &s.fail_timeout {
                    if parse_duration(ft).is_none() {
                        return Err(ConfigError::Validation(format!(
                            "upstream `{name}`.servers[{k}].fail_timeout 值非法: `{ft}`"
                        )));
                    }
                }
            }
            if let Some(st) = &upstream.strategy {
                match st.as_str() {
                    "round_robin" | "weighted" | "least_conn" | "ip_hash" => {}
                    other => {
                        return Err(ConfigError::Validation(format!(
                            "upstream `{name}` 未知策略 `{other}`"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

/// 解析时长字符串（如 `10s`、`500ms`、`1m`、`2h`、`30d`），返回 [`Duration`]。
///
/// 支持的单元：ms / s / m / h / d。非法输入返回 `None`。
pub fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    let split_at = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num, unit) = s.split_at(split_at);
    if num.is_empty() {
        return None;
    }
    let value: f64 = num.parse().ok()?;
    if value < 0.0 {
        return None;
    }
    let secs = match unit {
        "ms" => value / 1000.0,
        "s" | "" => value,
        "m" => value * 60.0,
        "h" => value * 3600.0,
        "d" => value * 86400.0,
        _ => return None,
    };
    Some(Duration::from_secs_f64(secs))
}

/// 解析大小字符串（如 `10k`、`100m`、`1g`），返回字节数。
///
/// 支持单元：k / m / g（1024 进制），不带单元按字节。非法输入返回 `None`。
pub fn parse_size(s: &str) -> Option<u64> {
    let s = s.trim();
    let split_at = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split_at);
    if num.is_empty() {
        return None;
    }
    let value: u64 = num.parse().ok()?;
    let bytes = match unit.to_ascii_lowercase().as_str() {
        "" => value,
        "k" => value * 1024,
        "m" => value * 1024 * 1024,
        "g" => value * 1024 * 1024 * 1024,
        _ => return None,
    };
    Some(bytes)
}

/// `try_files` 是否包含需要探测文件系统的候选。
///
/// 只有 `@name`（命名 location）与 `=CODE`（状态码）不碰文件系统；其余
/// 候选都要靠 `static.root` 拼路径，故这类 location 必须配 `static`。
fn try_files_needs_static(entries: &[String]) -> bool {
    entries.iter().any(|raw| {
        let entry = raw.trim();
        !(entry.starts_with('=') || entry.starts_with('@'))
    })
}

/// 校验到上游的 TLS 配置。
///
/// 三条硬约束，全部在启动期拒绝（运行期才发现等于线上每个请求都 502）：
/// 1. 只支持与 `http_version: 2` 一起用；
/// 2. `verify: true` 必须给信任锚（本项目不内置系统根证书库）；
/// 3. 信任锚文件必须可读且真能解析出 PEM 证书。
fn validate_proxy_tls(tls: &ProxyTlsConfig, http_version: Option<u8>) -> Result<(), String> {
    if http_version != Some(2) {
        return Err(
            "目前只支持与 `http_version: 2` 一起使用（到上游的 TLS 仅实现 h2；\
             HTTP/1.1 over TLS 未实现，不会静默降级成明文）"
                .to_string(),
        );
    }
    if let Some(name) = &tls.server_name {
        let name = name.trim();
        if name.is_empty() {
            return Err("server_name 不能为空字符串".to_string());
        }
        if rustls::pki_types::ServerName::try_from(name.to_string()).is_err() {
            return Err(format!("server_name `{name}` 不是合法的主机名或 IP"));
        }
    }
    if !tls.verify {
        return Ok(());
    }
    let Some(path) = tls.trusted_certificate.as_deref() else {
        return Err(
            "`verify: true` 必须同时提供 `trusted_certificate`（本项目不内置系统根证书库）"
                .to_string(),
        );
    };
    let pem =
        std::fs::read(path).map_err(|e| format!("trusted_certificate 无法读取 `{path}`: {e}"))?;
    let mut rd = std::io::BufReader::new(&pem[..]);
    let count = rustls_pemfile::certs(&mut rd).filter(|c| c.is_ok()).count();
    if count == 0 {
        return Err(format!(
            "trusted_certificate `{path}` 中没有可解析的 PEM 证书"
        ));
    }
    Ok(())
}

/// 校验 `allow` / `deny` 规则：每项要么是 `all`，要么是合法 CIDR。
///
/// 与 `try_files` 同样的理由：写错的网段会被当成永不匹配的规则，表现为
/// 「配了 `deny` 却谁都没拦住」，必须在启动期拒绝而不是静默放过。
fn validate_access(rules: &[AccessRuleConfig]) -> Result<(), String> {
    for (k, rule) in rules.iter().enumerate() {
        let raw = rule.value().trim();
        if raw.is_empty() {
            return Err(format!("第 {} 项为空", k + 1));
        }
        if raw.eq_ignore_ascii_case("all") {
            continue;
        }
        IpCidr::parse(raw).map_err(|msg| format!("第 {} 项 {msg}", k + 1))?;
    }
    Ok(())
}

/// 校验 `error_page`：状态码落在 300..=599，目标可解析，`@name` 必须存在。
///
/// `@name` 指向不存在的命名 location 是最典型的静默失效（报错页永远不出来，
/// 客户端拿到赤裸的 502/404 文本），故启动期即拒绝。
fn validate_error_page(pages: &BTreeMap<u16, String>, named: &HashSet<&str>) -> Result<(), String> {
    for (code, raw) in pages {
        if !(300..=599).contains(code) {
            return Err(format!(
                "`{code}` 不是错误状态码（error_page 只接受 300..=599）"
            ));
        }
        let parsed = parse_error_page_target(raw).map_err(|msg| format!("`{code}` {msg}"))?;
        if let Some(name) = parsed.target.strip_prefix('@') {
            if name.is_empty() {
                return Err(format!("`{code}` 的命名 location `@` 缺少名字"));
            }
            if !named.contains(name) {
                return Err(format!(
                    "`{code}` 引用了不存在的命名 location `@{name}`（本 server 内已定义：{}）",
                    describe_named(named)
                ));
            }
        }
    }
    Ok(())
}

/// 校验 `try_files` 候选列表（语法 + 变量白名单 + 命名 location 引用）。
///
/// 这条指令的失败模式很隐蔽：写错的候选会被当成字面路径、永远不命中，
/// 表现为「配置看着生效、实际全走兜底」。故启动期一律拒绝。
///
/// `named` 是本 server 内全部命名 location 的名字（不含 `@`），末项 `@name`
/// 必须能在其中找到——否则兜底指向一个不存在的目标，同样属于静默失效。
fn validate_try_files(entries: &[String], named: &HashSet<&str>) -> Result<(), String> {
    let last = entries.len().saturating_sub(1);
    for (k, raw) in entries.iter().enumerate() {
        let entry = raw.trim();
        if entry.is_empty() {
            return Err(format!("第 {} 项为空", k + 1));
        }
        if let Some(code) = entry.strip_prefix('=') {
            if k != last {
                return Err(format!(
                    "`={code}` 只能作为最后一项（当前是第 {} 项）",
                    k + 1
                ));
            }
            match code.trim().parse::<u16>() {
                Ok(c) if (100..=599).contains(&c) => {}
                _ => return Err(format!("状态码非法: `{entry}`（示例 `=404`）")),
            }
            continue;
        }
        if let Some(name) = entry.strip_prefix('@') {
            // 与 nginx 一致：命名 location 只能作为末项兜底（中间项无法
            // 「探测」，它没有文件系统语义）。
            if k != last {
                return Err(format!(
                    "`{entry}` 只能作为最后一项（当前是第 {} 项）",
                    k + 1
                ));
            }
            if name.is_empty() {
                return Err(format!("第 {} 项 `@` 缺少命名 location 名字", k + 1));
            }
            if !named.contains(name) {
                return Err(format!(
                    "第 {} 项 `{entry}` 引用了不存在的命名 location（本 server 内已定义：{}）",
                    k + 1,
                    describe_named(named)
                ));
            }
            continue;
        }
        if !(entry.starts_with('/') || entry.starts_with("$uri")) {
            return Err(format!(
                "第 {} 项 `{entry}` 须以 `/`、`$uri`、`@` 或 `=` 开头",
                k + 1
            ));
        }
        // 变量白名单：仅 `$uri`。其它变量（如 `$request_uri`）在本实现里
        // 没有取值来源，若静默当字面量处理就是「配了等于没配」。
        let mut rest = entry;
        while let Some(pos) = rest.find('$') {
            let tail = &rest[pos + 1..];
            let name_len = tail
                .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
                .unwrap_or(tail.len());
            let name = &tail[..name_len];
            if name != "uri" {
                return Err(format!(
                    "第 {} 项 `{entry}` 含不支持的变量 `${name}`（仅支持 `$uri`）",
                    k + 1
                ));
            }
            rest = &tail[name_len..];
        }
    }
    Ok(())
}

/// 把已定义的命名 location 排成 `@a, @b` 形式，供报错提示用。
fn describe_named(named: &HashSet<&str>) -> String {
    if named.is_empty() {
        return "（无）".to_string();
    }
    let mut names: Vec<String> = named.iter().map(|n| format!("@{n}")).collect();
    names.sort();
    names.join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 仓库内的示例配置必须始终可用：字段改名 / 新增必填项导致的漂移
    /// 会在这里立刻暴露，而不是等用户抄了示例起不来才发现。
    #[test]
    fn shipped_example_configs_load_and_validate() {
        for path in ["conf/sluicegate.yaml", "bench/ecs/smoke.yaml"] {
            let full = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
            let cfg =
                Config::load(&full).unwrap_or_else(|e| panic!("{path} 应能加载并通过校验: {e}"));
            assert!(!cfg.servers.is_empty(), "{path} 应有 servers");
        }
    }

    #[test]
    fn rejects_empty_servers() {
        let config: Config = serde_yaml::from_str("servers: []").unwrap();
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_server_without_listen() {
        let config: Config =
            serde_yaml::from_str("servers:\n  - server_name: example.com\n").unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("listen"));
    }

    #[test]
    fn accepts_full_plan_config() {
        let yaml = r#"
worker_threads: 4
worker_connections: 10240
servers:
  - listen: ["0.0.0.0:80"]
    server_name: example.com
    locations:
      - path: /
        static:
          root: /var/www/html
upstreams:
  backend_api:
    strategy: least_conn
    servers:
      - addr: 127.0.0.1:8080
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        assert!(config.validate().is_ok());
        assert_eq!(config.servers.len(), 1);
        assert_eq!(config.upstreams.len(), 1);
    }

    #[test]
    fn parse_duration_units() {
        assert_eq!(parse_duration("10s"), Some(Duration::from_secs(10)));
        assert_eq!(parse_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("1m"), Some(Duration::from_secs(60)));
        assert_eq!(parse_duration("2h"), Some(Duration::from_secs(7200)));
        assert_eq!(parse_duration("1.5s"), Some(Duration::from_millis(1500)));
        assert_eq!(parse_duration("10x"), None);
        assert_eq!(parse_duration(""), None);
    }

    #[test]
    fn parse_size_units() {
        assert_eq!(parse_size("512k"), Some(512 * 1024));
        assert_eq!(parse_size("100m"), Some(100 * 1024 * 1024));
        assert_eq!(parse_size("1g"), Some(1024 * 1024 * 1024));
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("10M"), Some(10 * 1024 * 1024));
        assert_eq!(parse_size("10x"), None);
        assert_eq!(parse_size(""), None);
    }

    #[test]
    fn rejects_proxy_cache_unknown_zone() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        proxy:
          upstream: backend
          cache: no_such_zone
upstreams:
  backend:
    servers: [{ addr: 127.0.0.1:8080 }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("no_such_zone"), "err: {err}");
    }

    #[test]
    fn rejects_proxy_cache_duplicate_zone_name() {
        let yaml = r#"
http:
  proxy_cache:
    - { name: z, path: /tmp/c1 }
    - { name: z, path: /tmp/c2 }
servers:
  - listen: ["0.0.0.0:80"]
    locations: [{ path: /, static: { root: /tmp } }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("重复"), "err: {err}");
    }

    #[test]
    fn rejects_proxy_cache_bad_valid_duration() {
        let yaml = r#"
http:
  proxy_cache:
    - { name: z, path: /tmp/c1 }
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        proxy:
          upstream: backend
          cache: z
          cache_valid: { "200": "10x" }
upstreams:
  backend:
    servers: [{ addr: 127.0.0.1:8080 }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("10x"), "err: {err}");
    }

    #[test]
    fn rejects_upstream_bad_resolve_interval() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        proxy:
          upstream: backend
upstreams:
  backend:
    resolve_interval: 10x
    servers: [{ addr: api.example.com:8080 }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("10x"), "err: {err}");
    }

    #[test]
    fn accepts_proxy_cache_config() {
        let yaml = r#"
http:
  proxy_cache:
    - name: api
      path: /tmp/sluicegate-cache
      max_size: 100m
      inactive: 60m
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        proxy:
          upstream: backend
          cache: api
          cache_valid:
            "200": 10m
            "404": 1m
upstreams:
  backend:
    servers: [{ addr: 127.0.0.1:8080 }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_proxy_with_unknown_upstream() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        proxy:
          upstream: no_such_backend
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("no_such_backend"));
    }

    #[test]
    fn accepts_proxy_with_valid_upstream() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /api/
        proxy:
          upstream: backend_api
          timeout: 30s
upstreams:
  backend_api:
    strategy: weighted
    servers:
      - addr: 127.0.0.1:8080
        weight: 3
        max_fails: 3
        fail_timeout: 10s
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_static_and_proxy_in_same_location() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static: { root: /tmp }
        proxy: { upstream: backend }
upstreams:
  backend:
    servers: [{ addr: 127.0.0.1:8080 }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("不能同时配置"), "{err}");
    }

    #[test]
    fn rejects_duplicate_server_name_on_same_listen() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    server_name: example.com
  - listen: ["0.0.0.0:80"]
    server_name: EXAMPLE.com
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("重复声明 server_name"), "{err}");

        // 不同监听端口上同名是合法的（virtual host 常按端口区分）。
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    server_name: example.com
  - listen: ["0.0.0.0:81"]
    server_name: EXAMPLE.com
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_duplicate_location_path() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /api/
        return: { status: 200 }
      - path: /api/
        return: { status: 201 }
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("location `/api/` 重复"), "{err}");
    }

    #[test]
    fn rejects_empty_static_root() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static: { root: "" }
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("static.root 不能为空"), "{err}");
    }

    #[test]
    fn proxy_http_version_only_accepts_1_or_2() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /api/
        proxy: { upstream: backend_api, http_version: 2 }
upstreams:
  backend_api:
    servers: [{ addr: 127.0.0.1:8080 }]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        assert!(config.validate().is_ok());

        let yaml = yaml.replace("http_version: 2", "http_version: 3");
        let config: Config = serde_yaml::from_str(&yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("http_version"), "{err}");
    }

    #[test]
    fn rejects_invalid_client_max_body_size() {
        let yaml = r#"
http:
  client_max_body_size: 8x
servers:
  - listen: ["0.0.0.0:80"]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("client_max_body_size"), "{err}");
    }

    #[test]
    fn client_max_body_limit_defaults_to_one_megabyte() {
        let config: Config =
            serde_yaml::from_str("servers:\n  - listen: [\"0.0.0.0:80\"]\n").unwrap();
        assert_eq!(
            config.client_max_body_limit(),
            Some(DEFAULT_CLIENT_MAX_BODY_SIZE)
        );
        assert_eq!(config.client_max_body_limit(), Some(1024 * 1024));
    }

    #[test]
    fn client_max_body_limit_parses_units_and_zero() {
        let with = |v: &str| {
            let yaml = format!(
                "http:\n  client_max_body_size: {v}\nservers:\n  - listen: [\"0.0.0.0:80\"]\n"
            );
            let config: Config = serde_yaml::from_str(&yaml).unwrap();
            config.validate().unwrap();
            config.client_max_body_limit()
        };
        assert_eq!(with("8m"), Some(8 * 1024 * 1024));
        assert_eq!(with("512k"), Some(512 * 1024));
        assert_eq!(with("0"), None, "`0` 表示不限制");
    }

    #[test]
    fn client_timeouts_use_nginx_defaults() {
        let config: Config =
            serde_yaml::from_str("servers:\n  - listen: [\"0.0.0.0:80\"]\n").unwrap();
        assert_eq!(config.keepalive_timeout(), Duration::from_secs(75));
        assert_eq!(config.client_header_timeout(), Duration::from_secs(60));
        assert_eq!(config.client_body_timeout(), Duration::from_secs(60));
        assert_eq!(config.send_timeout(), Duration::from_secs(60));
        assert_eq!(config.client_header_size(), DEFAULT_CLIENT_HEADER_SIZE);
        assert_eq!(config.shutdown_timeout(), Duration::from_secs(10));
    }

    #[test]
    fn client_timeouts_honour_overrides() {
        let yaml = r#"
http:
  keepalive_timeout: 5s
  client_header_timeout: 500ms
  client_body_timeout: 1m
  send_timeout: 2s
  client_header_size: 8k
  shutdown_timeout: 3s
servers:
  - listen: ["0.0.0.0:80"]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        config.validate().unwrap();
        assert_eq!(config.keepalive_timeout(), Duration::from_secs(5));
        assert_eq!(config.client_header_timeout(), Duration::from_millis(500));
        assert_eq!(config.client_body_timeout(), Duration::from_secs(60));
        assert_eq!(config.send_timeout(), Duration::from_secs(2));
        assert_eq!(config.client_header_size(), 8 * 1024);
        assert_eq!(config.shutdown_timeout(), Duration::from_secs(3));
    }

    #[test]
    fn rejects_invalid_client_timeouts() {
        for (field, value) in [
            ("client_header_timeout", "10x"),
            ("client_body_timeout", "abc"),
            ("send_timeout", "1.2.3s"),
            ("keepalive_timeout", "s"),
            ("shutdown_timeout", "10y"),
        ] {
            let yaml =
                format!("http:\n  {field}: {value}\nservers:\n  - listen: [\"0.0.0.0:80\"]\n");
            let config: Config = serde_yaml::from_str(&yaml).unwrap();
            let err = config.validate().unwrap_err();
            assert!(
                err.to_string().contains(field),
                "{field} 非法值应在启动期报错，实际: {err}"
            );
        }
    }

    #[test]
    fn rejects_invalid_client_header_size() {
        let yaml = r#"
http:
  client_header_size: 32x
servers:
  - listen: ["0.0.0.0:80"]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("client_header_size"), "{err}");
    }

    fn static_config(yaml: &str) -> StaticConfig {
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        config.validate().unwrap();
        config.servers[0].locations[0]
            .static_config
            .clone()
            .expect("应解析出 static 块")
    }

    #[test]
    fn open_file_cache_is_off_by_default() {
        let sc = static_config(
            r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations: [{ path: /, static: { root: /tmp } }]
"#,
        );
        assert!(sc.open_file_cache_params().is_none());
    }

    #[test]
    fn open_file_cache_defaults_follow_nginx() {
        let sc = static_config(
            r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static:
          root: /tmp
          open_file_cache: {}
"#,
        );
        let p = sc.open_file_cache_params().expect("空块应取 nginx 缺省值");
        assert_eq!(p.max, 1000);
        assert_eq!(p.valid, Duration::from_secs(60));
        assert_eq!(p.inactive, Duration::from_secs(20));
        assert_eq!(p.min_uses, 1);
        assert!(!p.errors);
    }

    #[test]
    fn open_file_cache_honours_overrides() {
        let sc = static_config(
            r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static:
          root: /tmp
          open_file_cache: { max: 512, valid: 5s, inactive: 2m, min_uses: 2, errors: true }
"#,
        );
        let p = sc.open_file_cache_params().expect("已启用");
        assert_eq!(p.max, 512);
        assert_eq!(p.valid, Duration::from_secs(5));
        assert_eq!(p.inactive, Duration::from_secs(120));
        assert_eq!(p.min_uses, 2);
        assert!(p.errors);
    }

    #[test]
    fn open_file_cache_max_zero_disables() {
        let sc = static_config(
            r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static:
          root: /tmp
          open_file_cache: { max: 0 }
"#,
        );
        assert!(sc.open_file_cache_params().is_none());
    }

    #[test]
    fn rejects_invalid_open_file_cache() {
        for (field, value) in [("valid", "10x"), ("inactive", "abc")] {
            let yaml = format!(
                "servers:\n  - listen: [\"0.0.0.0:80\"]\n    locations:\n      - path: /\n        static:\n          root: /tmp\n          open_file_cache: {{ {field}: {value} }}\n"
            );
            let config: Config = serde_yaml::from_str(&yaml).unwrap();
            let err = config.validate().unwrap_err();
            assert!(
                err.to_string().contains(field),
                "{field} 非法值应在启动期报错，实际: {err}"
            );
        }

        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static:
          root: /tmp
          open_file_cache: { min_uses: 0 }
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("min_uses"), "{err}");
    }

    #[test]
    fn accepts_common_try_files() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static: { root: /tmp }
        try_files: ["$uri", "$uri/", "/index.html"]
      - path: /api
        static: { root: /tmp }
        try_files: ["$uri", "=404"]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        config.validate().expect("常见 try_files 写法应通过");
        assert_eq!(
            config.servers[0].locations[0].try_files,
            vec!["$uri", "$uri/", "/index.html"]
        );
    }

    #[test]
    fn rejects_try_files_without_static_root() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        try_files: ["$uri"]
        return: { status: 200 }
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("try_files"), "{err}");
        assert!(err.contains("static"), "{err}");
    }

    /// `@name` 兜底：目标是命名 location 时必须通过；命名 location 本身
    /// 不需要 `static`（它通常挂反代或 `return`）。
    #[test]
    fn accepts_named_location_fallback() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static: { root: /tmp }
        try_files: ["$uri", "$uri/", "@spa"]
      - path: "@spa"
        return: { status: 200, body: ok }
      - path: /api
        try_files: ["@spa"]
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        config.validate().expect("命名 location 兜底应通过校验");
    }

    /// `@name` 指向不存在的目标：启动期必须拒绝（否则兜底永远不命中）。
    #[test]
    fn rejects_unknown_named_location_fallback() {
        let yaml = r#"
servers:
  - listen: ["0.0.0.0:80"]
    locations:
      - path: /
        static: { root: /tmp }
        try_files: ["$uri", "@nope"]
      - path: "@spa"
        return: { status: 200 }
"#;
        let config: Config = serde_yaml::from_str(yaml).unwrap();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("不存在的命名 location"), "{err}");
        // 报错要能看出已定义的名字，便于排错。
        assert!(err.contains("@spa"), "{err}");
    }

    /// 命名 location 的 `path` 必须形如 `@name`：空名或带 `/` 一律拒绝。
    #[test]
    fn rejects_malformed_named_location() {
        for bad in ["@", "@/x"] {
            let yaml = format!(
                "servers:\n  - listen: [\"0.0.0.0:80\"]\n    locations:\n      - path: \"{bad}\"\n        return: {{ status: 204 }}\n"
            );
            let config: Config = serde_yaml::from_str(&yaml).unwrap();
            let err = config.validate().unwrap_err().to_string();
            assert!(err.contains("命名 location"), "`{bad}` → {err}");
        }
    }

    #[test]
    fn rejects_bad_try_files_entries() {
        // (候选列表, 期望错误里出现的片段)
        let cases: [(&str, &str); 4] = [
            (r#"["$uri", "=404", "/x"]"#, "只能作为最后一项"),
            (r#"["$uri", "=99"]"#, "状态码非法"),
            (r#"["$request_uri"]"#, "$request_uri"),
            (r#"["relative.html"]"#, "须以"),
        ];
        for (list, expect) in cases {
            let yaml = format!(
                "servers:\n  - listen: [\"0.0.0.0:80\"]\n    locations:\n      - path: /\n        static: {{ root: /tmp }}\n        try_files: {list}\n"
            );
            let config: Config = serde_yaml::from_str(&yaml).unwrap();
            let err = config.validate().unwrap_err().to_string();
            assert!(err.contains(expect), "{list} 应报 `{expect}`，实际: {err}");
        }
    }
}
