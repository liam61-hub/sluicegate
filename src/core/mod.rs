//! 内核：连接管理、配置分发、HTTP 管线、日志、指标。
//!
//! core 不包含任何业务逻辑，只提供：
//! - `config`：YAML → 类型化配置，加载期全量校验
//! - `event`：基于 tokio 的连接生命周期与监听循环
//! - `http`：请求/响应对象与阶段管线（M0 仅最小闭环）
//! - `log`：结构化日志初始化
//! - `metrics`：运行时指标（对标 nginx stub_status）

pub mod config;
pub mod event;
pub mod http;
pub mod log;
pub mod metrics;
