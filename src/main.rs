//! sluicegate 入口：解析参数 → 加载配置 → 初始化日志 → 启动事件循环。

use std::path::PathBuf;
use std::process::ExitCode;

const DEFAULT_CONFIG: &str = "sluicegate.yaml";

/// 二进制版本（来自 `Cargo.toml`，供 `--version` 与运维侧巡检使用）。
const VERSION: &str = env!("CARGO_PKG_VERSION");

fn main() -> ExitCode {
    let config_path = match parse_args(std::env::args().skip(1)) {
        Ok(path) => path,
        Err(msg) => {
            eprintln!("{msg}");
            eprintln!("用法: sluicegate [-c <配置文件>] [-v|--version]");
            return ExitCode::FAILURE;
        }
    };

    let config = match sluicegate::core::config::Config::load(&config_path) {
        Ok(config) => config,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };

    // error 日志需依据配置决定是否落盘，故在配置加载后初始化。
    sluicegate::core::log::init(config.log.as_ref().and_then(|l| l.error.as_deref()));

    // 提升 fd 上限：网关的价值全在并发连接上，而发行版默认 soft=1024。
    raise_nofile_limit();

    match run(config, config_path) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("运行失败: {e}");
            eprintln!("运行失败: {e}");
            ExitCode::FAILURE
        }
    }
}

/// 尽力把 `RLIMIT_NOFILE` 抬到硬上限；失败只告警（需要 root 或 systemd
/// `LimitNOFILE`）。干跑侧（`--check`）等工具也复用同一套诊断。
fn raise_nofile_limit() {
    // SAFETY: 纯系统调用，参数为本地栈上的 rlimit 结构。
    unsafe {
        let mut lim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) != 0 {
            tracing::warn!("读取 RLIMIT_NOFILE 失败");
            return;
        }
        if lim.rlim_cur >= lim.rlim_max {
            tracing::info!(limit = lim.rlim_cur, "RLIMIT_NOFILE 已在硬上限");
            return;
        }
        let want = libc::rlimit {
            rlim_cur: lim.rlim_max,
            rlim_max: lim.rlim_max,
        };
        if libc::setrlimit(libc::RLIMIT_NOFILE, &want) == 0 {
            tracing::info!(
                from = lim.rlim_cur,
                to = lim.rlim_max,
                "已提升 RLIMIT_NOFILE"
            );
        } else {
            tracing::warn!(
                from = lim.rlim_cur,
                to = lim.rlim_max,
                "提升 RLIMIT_NOFILE 失败（需 root 或 systemd LimitNOFILE）"
            );
        }
    }
}

/// 解析命令行参数，支持 `-c/--config` 与 `-v/--version`，默认 `sluicegate.yaml`。
fn parse_args(args: impl Iterator<Item = String>) -> Result<PathBuf, String> {
    let mut config = PathBuf::from(DEFAULT_CONFIG);
    let mut iter = args;
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-c" | "--config" => {
                let value = iter.next().ok_or_else(|| format!("{arg} 缺少参数值"))?;
                config = PathBuf::from(value);
            }
            "-v" | "--version" => {
                println!("sluicegate {VERSION}");
                std::process::exit(0);
            }
            "-h" | "--help" => {
                println!(
                    "用法: sluicegate [-c <配置文件>] [-v|--version]\n默认配置: {DEFAULT_CONFIG}\n版本: {VERSION}"
                );
                std::process::exit(0);
            }
            other => return Err(format!("未知参数: {other}")),
        }
    }
    Ok(config)
}

/// 依据 `worker_threads` 构建 tokio 多线程 runtime 并运行事件循环。
///
/// 启用 SIGHUP 热重载：收到信号后重新加载 `config_path` 并原子替换
/// 运行时状态，旧连接排空不丢连接。
fn run(
    config: sluicegate::core::config::Config,
    config_path: PathBuf,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(n) = config.worker_threads {
        builder.worker_threads(n);
    }
    let runtime = builder.build()?;
    runtime.block_on(sluicegate::core::event::run_with_reload(
        config,
        config_path,
    ))
}
