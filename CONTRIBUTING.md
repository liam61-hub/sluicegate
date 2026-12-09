# 贡献指南

感谢你考虑为 `sluicegate` 贡献代码。本文件说明开发环境、提交前必须通过的门禁，以及 PR 的期望形态。

## 环境要求

- **Rust**：`1.85` 或更新（见 `Cargo.toml` 的 `rust-version`）。项目使用 edition 2024。
- **操作系统**：Linux 与 macOS 均可构建、均可跑全量测试。
  - `src/platform/sendfile.rs` 有 Linux / macOS 两份实现，其它平台会退化为 `read + write`。
  - 但**门禁以 Linux 为准**：内存斜率回归（需要 `/proc/<pid>/status`）与真机冒烟（需要 `ss` / `netstat` / `/proc/net/tcp` 与 10k 连接的 `ulimit`）只能在 Linux 上执行。

## 提交前的门禁

四项全绿才提 PR（CI 会重复跑前三项）：

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings   # 要求零告警
cargo test --locked                                  # 全绿
cargo build --release --locked
```

## 代码约定

- **启动期校验优先于运行期兜底**：配置项写错（非法 CIDR、指向不存在的命名 location、
  用了不支持的变量）应当在启动时报错并带上 `servers[i].locations[j]` 这样的定位，
  而不是运行时静默失效。新增配置项请同时在配置校验里拒绝明显错误的值。
- **热路径不加分配**：连接与请求热路径上避免新增 `Vec` / `String` / 大结构体，
  尤其是每连接保留的状态（项目对每连接内存有明确指标，见 README「内存效率」）。
  需要往连接上挂状态时，先想清楚是否真的必须常驻。
- **注释写「为什么」**：解释取舍、坑与边界条件，不复述代码在做什么。
- **测试跟随行为**：新增行为请补集成测试（`tests/` 下按主题分文件）；修 bug 请先写能复现的用例。
  测试里的固定端口段按文件划分，新增文件请挑一个未被占用的段并在文件头注明。

## 提交信息

采用类似 Conventional Commits 的前缀，中文正文即可：

```
feat(n8b): error_page + allow/deny 访问控制
fix(scripts): 修复导出脚本在 bash 3.2 下被全角标点吞掉变量名
docs(next): 关闭 R3，记录快照验证结果
refactor(clippy): 清零 31 处 clippy 告警
```

一个提交聚焦一件事；行为变更请说明**为什么**改，以及验证方式。

## 提交 PR

1. 从 `main` 拉分支，保持提交历史可读；
2. PR 描述里写：改动动机、影响面（配置 / 行为 / 对外接口）、验证方式与结果；
3. 若改动了配置格式或对外行为，请同步更新 `README.md` 的「与 nginx 的差异」表与
   `conf/sluicegate.yaml` 示例；
4. 参与本项目即表示同意遵守 [行为准则](CODE_OF_CONDUCT.md)。

## 安全相关问题

请不要在 issue 或 PR 里公开披露安全漏洞，改用 [SECURITY.md](SECURITY.md) 描述的私密渠道。
