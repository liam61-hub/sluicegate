//! sluicegate 库入口。
//!
//! 将内核（core）与各模块以库形式暴露，便于集成测试直接驱动，
//! 避免把可测逻辑锁死在 `main.rs` 中。

pub mod core;
pub mod modules;
pub mod platform;
