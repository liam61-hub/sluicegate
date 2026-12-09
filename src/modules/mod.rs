//! 业务模块：以 trait 注册，按 HTTP 阶段管线挂载。
//!
//! 已实现：
//! - `static_file`：静态文件服务（M1）
//! - `upstream`：上游服务池、负载均衡、被动健康检查（M2）
//! - `proxy`：反向代理（M2）
//! - `gzip`：压缩（M3）
//! - `rewrite`：return / rewrite（M3）
//! - `rate_limit`：limit_req / limit_conn（M3）
//! - `tls`：TLS 终止、证书加载、SNI 多证书（M3）
//! - `cache`：proxy_cache 磁盘缓存 + 内存索引（M4）
//! - `try_files`：content 阶段前的候选探测（N8）
//! - `access`：allow / deny 访问控制（N8b）
//!
//! 待后续里程碑：
//! - M4：HTTP/2、动态 upstream 解析、HTTP/3、SO_REUSEPORT 等

pub mod access;
pub mod cache;
pub mod gzip;
pub mod proxy;
pub mod rate_limit;
pub mod rewrite;
pub mod static_file;
pub mod tls;
pub mod try_files;
pub mod upstream;
