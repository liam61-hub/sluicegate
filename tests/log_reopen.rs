//! 集成测试：`SIGUSR1` 重开 error 日志（logrotate 友好）。
//!
//! tracing 的 subscriber 在启动时固定 writer，普通实现无法重开文件；
//! 这里验证 error 日志的共享写入器能随信号切换到新 inode。

use std::fs;
use std::net::TcpStream;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::Config;

mod common;
use common::unique_tmp_dir;

/// 本文件只有一个用例，仍显式串行化，防止将来新增用例并发发信号。
static SIGNAL_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

const ADDR: &str = "127.0.0.1:19500";

fn write_config(path: &Path, root: &Path) {
    let yaml = format!(
        "worker_threads: 1\n\
         servers:\n\
         \x20 - listen: [\"{ADDR}\"]\n\
         \x20   locations:\n\
         \x20     - path: /\n\
         \x20       static:\n\
         \x20         root: {}\n",
        root.to_string_lossy()
    );
    fs::write(path, yaml).unwrap();
}

#[test]
fn sigusr1_reopens_error_log() {
    let _guard = SIGNAL_LOCK.lock().unwrap_or_else(|e| e.into_inner());

    let dir = unique_tmp_dir("log-reopen");
    let root = unique_tmp_dir("log-reopen-root");
    fs::write(root.join("hello.txt"), b"ok").unwrap();
    let log_path = dir.join("error.log");

    // 初始化全局 tracing subscriber（本测试二进制只做这一件事）。
    sluicegate::core::log::init(Some(log_path.to_str().unwrap()));
    tracing::error!("before-rotate");
    assert!(log_path.exists(), "初始化后应创建 error.log");

    let config_path = dir.join("sluicegate.yaml");
    write_config(&config_path, &root);
    let config = Config::load(&config_path).unwrap();
    let path = config_path.clone();
    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .unwrap();
        rt.block_on(sluicegate::core::event::run_with_reload(config, path))
            .unwrap();
    });

    // 等事件循环起来（信号处理器注册完成后才会响应 SIGUSR1）。
    let deadline = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(ADDR).is_err() {
        assert!(Instant::now() < deadline, "测试 server 未就绪");
        thread::sleep(Duration::from_millis(20));
    }

    // 模拟 logrotate：旧文件改名，发 SIGUSR1，进程应在新路径重建文件。
    let rotated = dir.join("error.log.1");
    fs::rename(&log_path, &rotated).unwrap();
    unsafe {
        libc::kill(libc::getpid(), libc::SIGUSR1);
    }

    let deadline = Instant::now() + Duration::from_secs(3);
    while !log_path.exists() {
        assert!(Instant::now() < deadline, "SIGUSR1 后未重建 error.log");
        thread::sleep(Duration::from_millis(20));
    }

    tracing::error!("after-rotate");
    thread::sleep(Duration::from_millis(100));

    let new_content = fs::read_to_string(&log_path).unwrap();
    assert!(
        new_content.contains("after-rotate"),
        "轮转后的日志应写入新文件: {new_content}"
    );
    assert!(
        !new_content.contains("before-rotate"),
        "新文件不应包含轮转前内容: {new_content}"
    );

    let old_content = fs::read_to_string(&rotated).unwrap();
    assert!(
        old_content.contains("before-rotate"),
        "轮转前的日志应留在旧文件: {old_content}"
    );
}
