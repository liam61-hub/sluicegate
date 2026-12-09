//! 集成测试：SIGHUP 热重载。
//!
//! 验证：
//! - reload 后新连接走新配置（静态 root 切换）。
//! - reload 期间旧 keep-alive 连接不断（0 丢连接）。
//! - 监听地址增删（listener diff）。

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use sluicegate::core::config::Config;

mod common;
use common::unique_tmp_dir;

/// reload 集成测试端口起始值。
///
/// 全局唯一：此前用 18200 与 `cache.rs` 撞段，并行跑整套测试时两个二进制
/// 会抢同一批端口（表现为随机失败/挂起）。
static PORT: AtomicU16 = AtomicU16::new(18500);
/// SIGHUP 是进程级信号，串行化所有 reload 测试，避免相互干扰。
static RELOAD_LOCK: Mutex<()> = Mutex::new(());

fn next_addr() -> String {
    format!("127.0.0.1:{}", PORT.fetch_add(1, Ordering::SeqCst))
}

/// 创建测试静态根目录并写入 `hello.txt`，返回根路径。
fn make_root(tag: &str, content: &[u8]) -> PathBuf {
    let root = unique_tmp_dir(&format!("reload-{tag}"));
    fs::write(root.join("hello.txt"), content).unwrap();
    root
}

/// 写一份最小 YAML 配置（单 server、单静态 location）。
fn write_config(path: &Path, addr: &str, root: &Path) {
    let yaml = format!(
        "worker_threads: 1\n\
         servers:\n\
         \x20 - listen: [\"{addr}\"]\n\
         \x20   locations:\n\
         \x20     - path: /\n\
         \x20       static:\n\
         \x20         root: {root}\n\
         \x20         index: []\n\
         \x20         autoindex: false\n",
        root = root.to_string_lossy()
    );
    fs::write(path, yaml).unwrap();
}

/// 后台线程启动带热重载的事件循环。
fn spawn_reload_server(config_path: PathBuf) {
    let config = Config::load(&config_path).expect("加载测试配置失败");
    thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .worker_threads(1)
            .build()
            .expect("构建 runtime 失败");
        rt.block_on(sluicegate::core::event::run_with_reload(
            config,
            config_path,
        ))
        .expect("事件循环异常");
    });
}

/// 向本进程发送 SIGHUP，触发热重载。
fn send_sighup() {
    unsafe {
        libc::kill(libc::getpid(), libc::SIGHUP);
    }
}

fn connect_with_retry(addr: &str) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match TcpStream::connect(addr) {
            Ok(stream) => return stream,
            Err(_) if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("无法连接 {addr}: {e}"),
        }
    }
}

/// 发送请求并读取全部响应（服务端按 `Connection: close` 关闭）。
fn request_raw(stream: &mut TcpStream, raw: &[u8]) -> String {
    stream.write_all(raw).expect("发送请求失败");
    let mut resp = String::new();
    stream.read_to_string(&mut resp).expect("读取响应失败");
    resp
}

/// 在字节切片中查找子串，返回起始索引。
fn find_slice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// 读取单个 HTTP 响应（连接保持 keep-alive，不依赖服务端关闭）。
fn read_one_response(stream: &mut TcpStream) -> String {
    let mut buf: Vec<u8> = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        if let Some(p) = find_slice(&buf, b"\r\n\r\n") {
            break p;
        }
        match stream.read(&mut tmp) {
            Ok(0) => return String::from_utf8_lossy(&buf).to_string(),
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return String::from_utf8_lossy(&buf).to_string(),
        }
    };

    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let cl = head
        .lines()
        .find(|l| l.to_ascii_lowercase().starts_with("content-length"))
        .and_then(|l| {
            l.split_once(':')
                .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);
    let total = header_end + 4 + cl;
    while buf.len() < total {
        match stream.read(&mut tmp) {
            Ok(0) => break,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf[..total.min(buf.len())]).to_string()
}

#[test]
fn reload_switches_static_root() {
    let _guard = RELOAD_LOCK.lock().unwrap();
    let addr = next_addr();
    let root1 = make_root("a", b"version-one");
    let root2 = make_root("b", b"version-two");
    let config_path = unique_tmp_dir("reload-cfg").join("sluicegate.yaml");

    write_config(&config_path, &addr, &root1);
    spawn_reload_server(config_path.clone());

    let mut s = connect_with_retry(&addr);
    let resp = request_raw(
        &mut s,
        b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(resp.contains("version-one"), "初始内容: {resp}");

    // 重写配置并发送 SIGHUP。
    write_config(&config_path, &addr, &root2);
    send_sighup();

    // 轮询等待新配置生效。
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut probe = connect_with_retry(&addr);
        let r = request_raw(
            &mut probe,
            b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        if r.contains("version-two") {
            break;
        }
        assert!(Instant::now() < deadline, "reload 后未生效，最后响应: {r}");
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn reload_keeps_existing_keepalive_connection() {
    let _guard = RELOAD_LOCK.lock().unwrap();
    let addr = next_addr();
    let root1 = make_root("c", b"old-content");
    let root2 = make_root("d", b"new-content");
    let config_path = unique_tmp_dir("reload-cfg").join("sluicegate.yaml");

    write_config(&config_path, &addr, &root1);
    spawn_reload_server(config_path.clone());

    // 建立 keep-alive 连接并发首个请求（不 close）。
    let mut s = connect_with_retry(&addr);
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let first = read_one_response(&mut s);
    assert!(first.contains("old-content"), "首个响应: {first}");

    // 重写配置并 reload。
    write_config(&config_path, &addr, &root2);
    send_sighup();

    // 等待新配置生效（新连接拿到 new-content）。
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let mut probe = connect_with_retry(&addr);
        let r = request_raw(
            &mut probe,
            b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        if r.contains("new-content") {
            break;
        }
        assert!(Instant::now() < deadline, "reload 未生效: {r}");
        thread::sleep(Duration::from_millis(100));
    }

    // 旧 keep-alive 连接仍存活，继续用旧配置服务（0 丢连接）。
    s.write_all(b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut second = String::new();
    s.read_to_string(&mut second).unwrap();
    assert!(
        second.contains("old-content"),
        "旧连接应继续用旧配置服务: {second}"
    );
}

#[test]
fn reload_adds_and_removes_listener() {
    let _guard = RELOAD_LOCK.lock().unwrap();
    let addr1 = next_addr();
    let addr2 = next_addr();
    let root = make_root("e", b"hello");
    let config_path = unique_tmp_dir("reload-cfg").join("sluicegate.yaml");

    write_config(&config_path, &addr1, &root);
    spawn_reload_server(config_path.clone());

    // addr1 可用。
    let mut s1 = connect_with_retry(&addr1);
    let r = request_raw(
        &mut s1,
        b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert!(r.contains("hello"), "初始响应: {r}");

    // 新配置只监听 addr2。
    write_config(&config_path, &addr2, &root);
    send_sighup();

    // addr2 应可用（轮询等待）。
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut ok = false;
    while Instant::now() < deadline {
        if let Ok(mut s) = TcpStream::connect(&addr2) {
            let r = request_raw(
                &mut s,
                b"GET /hello.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            );
            if r.contains("hello") {
                ok = true;
                break;
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(ok, "addr2 应在 reload 后可用");

    // addr1 应被关闭（轮询等待 listener 释放）。
    let mut closed = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if TcpStream::connect(&addr1).is_err() {
            closed = true;
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    assert!(closed, "addr1 应在 reload 后被关闭");
}
