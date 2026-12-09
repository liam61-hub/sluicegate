//! 集成测试：双栈监听（`0.0.0.0:P` + `[::]:P` 同时监听同一端口）。
//!
//! 背景：Linux 上 IPv6 socket 缺省 `V6ONLY=off`，`[::]:P` 会在内核里把 v4 的同端口
//! 也占掉，导致紧随其后的 `0.0.0.0:P` 直接 `EADDRINUSE`。而「双栈两条 listen」
//! 恰恰是随包发布的默认配置（`conf/sluicegate.yaml` 与 Docker 镜像里那份）的写法，
//! 所以这条必须有用例盯着——2026-12-09 的 Docker 冒烟就是因为这个起不来。
//!
//! 端口段 20700 起，须与其他测试文件全局唯一（见 `tests/try_files.rs` 说明）。
//!
//! ⚠️ 注意：macOS 的 AF_INET6 socket 缺省就是 `V6ONLY=1`，所以本用例在 macOS 上
//! **即使没有 V6ONLY 修复也会通过**；真正的把关点是 Linux（CI 与 ECS 冒烟）。

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::{Config, LocationConfig, ServerConfig, StaticConfig};

mod common;
use common::unique_tmp_dir;

static PORT: AtomicU16 = AtomicU16::new(20700);

fn next_port() -> u16 {
    PORT.fetch_add(1, Ordering::SeqCst)
}

fn root() -> PathBuf {
    let root = unique_tmp_dir("dual-stack");
    std::fs::write(root.join("hello.txt"), b"DUAL").unwrap();
    root
}

fn spawn_dual_stack(port: u16, root: &Path) {
    let config = Config {
        worker_threads: Some(1),
        worker_connections: None,
        servers: vec![ServerConfig {
            // 顺序与默认配置一致：先 v4 再 v6。
            listen: vec![format!("0.0.0.0:{port}"), format!("[::]:{port}")],
            locations: vec![LocationConfig {
                path: "/".to_string(),
                static_config: Some(StaticConfig {
                    root: root.to_string_lossy().into_owned(),
                    index: vec![],
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        }],
        upstreams: HashMap::new(),
        http: None,
        log: None,
    };
    config.validate().expect("双栈配置应通过校验");
    let listen: Vec<String> = config.servers[0].listen.clone();
    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("构建 runtime 失败");
        rt.block_on(sluicegate::core::event::run(config))
            .expect("双栈监听应能启动（IPv6 socket 须设 V6ONLY）");
    });
    // 等待两条监听都就绪：两条都能连通才算起好。
    for addr in &listen {
        let host = if addr.starts_with("[::]") {
            format!("[::1]:{port}")
        } else {
            format!("127.0.0.1:{port}")
        };
        wait_connectable(&host);
    }
}

fn wait_connectable(addr: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(_) => return,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

fn get(addr: &str, path: &str) -> String {
    let mut s = TcpStream::connect(addr).expect("连接失败");
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).unwrap();
    let mut resp = String::new();
    let _ = s.read_to_string(&mut resp);
    resp
}

/// 同一端口上 v4 与 v6 两条 listen 都能启动并各自服务。
#[test]
fn dual_stack_listeners_bind_and_serve() {
    let root = root();
    let port = next_port();
    spawn_dual_stack(port, &root);

    for (label, addr) in [
        ("IPv4", format!("127.0.0.1:{port}")),
        ("IPv6", format!("[::1]:{port}")),
    ] {
        let resp = get(&addr, "/hello.txt");
        assert!(
            resp.starts_with("HTTP/1.1 200 "),
            "{label} 监听应能服务: {resp}"
        );
        assert!(resp.ends_with("DUAL"), "{label} 应返回文件内容: {resp}");
    }
}
