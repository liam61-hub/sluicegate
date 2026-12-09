//! 集成测试：SIGTERM / SIGINT 优雅退出（对标 nginx 的平滑停止）。
//!
//! 单独成一个测试二进制：信号是进程级的，混在别的测试里会互相干扰。
//!
//! 验证点：
//! - 收到 SIGTERM 后停止监听（新连接被拒）；
//! - keep-alive 空闲连接被主动关闭（不等 60s 的 keepalive_timeout）；
//! - 事件循环在 `http.shutdown_timeout` 内返回，不会挂死。
//!
//! 注：注册了 tokio 信号处理器后 SIGTERM 被本进程消费，进程不会真的退出。

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::Config;
use sluicegate::core::event;

mod common;
use common::unique_tmp_dir;

const ADDR: &str = "127.0.0.1:18760";

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(s) => return s,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 写一份最简配置（静态文件 + 2s 排空上限 + 长 keepalive）。
fn write_config(dir: &Path, root: &Path) -> PathBuf {
    let path = dir.join("sluicegate.yaml");
    let yaml = format!(
        "http:\n  keepalive_timeout: 60s\n  shutdown_timeout: 2s\nservers:\n  - listen: [\"{ADDR}\"]\n    locations:\n      - path: /\n        static:\n          root: {}\n",
        root.to_string_lossy()
    );
    std::fs::write(&path, yaml).unwrap();
    path
}

#[test]
fn sigterm_stops_listening_and_drains() {
    let dir = unique_tmp_dir("shutdown");
    let root = unique_tmp_dir("shutdown-root");
    std::fs::write(root.join("hello.txt"), b"hello").unwrap();
    let conf_path = write_config(&dir, &root);

    // 事件循环跑在独立线程上，退出结果用 channel 回传。
    let (tx, rx) = mpsc::channel::<bool>();
    let path = conf_path.clone();
    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("构建 runtime 失败");
        let cfg = Config::load(&path).expect("配置应可加载");
        let result = rt.block_on(event::run_with_reload(cfg, path));
        let _ = tx.send(result.is_ok());
    });

    // 1. 确认服务就绪，并留下一条 keep-alive 空闲连接（占用一个连接名额）。
    let mut idle = connect_with_retry(ADDR);
    idle.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    idle.write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut buf = [0u8; 2048];
    let n = idle.read(&mut buf).expect("应能读到首个响应");
    let head = String::from_utf8_lossy(&buf[..n]).into_owned();
    assert!(head.starts_with("HTTP/1.1 200 "), "首个响应异常: {head:?}");

    // 信号处理器在绑定监听之后注册，稍等以确保已就位。
    thread::sleep(Duration::from_millis(200));

    // 2. 发 SIGTERM。
    unsafe {
        libc::kill(std::process::id() as i32, libc::SIGTERM);
    }

    // 3. 事件循环必须在 shutdown_timeout(2s) 附近返回，不能被空闲连接拖住。
    let started = Instant::now();
    let ok = rx
        .recv_timeout(Duration::from_secs(10))
        .expect("收到 SIGTERM 后事件循环未退出");
    assert!(ok, "优雅退出应正常返回而不是报错");
    assert!(
        started.elapsed() < Duration::from_secs(8),
        "退出耗时过长: {:?}",
        started.elapsed()
    );

    // 4. 空闲连接被服务端关闭（读到 EOF），而不是继续占用。
    let mut tail = [0u8; 64];
    match idle.read(&mut tail) {
        Ok(0) => {}
        Ok(n) => panic!(
            "优雅退出时不应再返回数据: {:?}",
            String::from_utf8_lossy(&tail[..n])
        ),
        Err(e) => panic!("预期干净 EOF，实际读错误: {e}"),
    }

    // 5. 监听已停止：新连接应被拒绝。
    assert!(
        TcpStream::connect(ADDR).is_err(),
        "退出后端口仍可连接（监听未停止）"
    );
}
