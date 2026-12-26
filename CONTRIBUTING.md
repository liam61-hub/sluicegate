# Contributing

[简体中文](#贡献指南)

Use Linux or WSL with Rust 1.85 or later and a C toolchain. Run the same checks as CI before opening a pull request.

```sh
cargo fmt --all -- --check
cargo build --locked --all-targets
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

- Reject invalid configuration at startup and report the failing field's path.
- Keep allocations out of connection and request hot paths. For memory or performance changes, include Linux measurements following the [benchmark guide](bench/README.md).
- Cover behavior changes with integration tests and reproduce bugs in a test where practical.
- Branch from `main` and keep each commit focused. Use a prefix such as `fix:` or `docs:` and explain why the change is needed.
- In the pull request, describe the motivation, user-visible impact, and verification results. Update the [English README](README.md), [Chinese README](README.zh-CN.md), and [example YAML](conf/sluicegate.yaml) when their documented behavior changes.
- Follow the [code of conduct](CODE_OF_CONDUCT.md) and use the [security policy](SECURITY.md) for vulnerability reports.

## 贡献指南

### 环境要求

- **Rust**：`1.85` 或更新（见 `Cargo.toml` 的 `rust-version`）。项目使用 edition 2024。
- **操作系统**：在 Linux 或 WSL 上构建并运行测试。内存斜率回归和功能冒烟见[压测指南](bench/README.md)。

### 提交前的门禁

提交 PR 前运行与 CI 相同的四项检查。

```sh
cargo fmt --all -- --check
cargo build --locked --all-targets
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

### 代码约定

- **启动期校验优先于运行期兜底**：配置项写错（非法 CIDR、指向不存在的命名 location、
  用了不支持的变量）应当在启动时报错并带上 `servers[i].locations[j]` 这样的定位，
  而不是运行时静默失效。新增配置项请同时在配置校验里拒绝明显错误的值。
- **热路径不加分配**：连接与请求热路径上避免新增 `Vec` / `String` / 大结构体，
  尤其是每连接保留的状态（项目对每连接内存有明确指标，见 README「内存效率」）。
  需要往连接上挂状态时，先想清楚是否真的必须常驻。
- **注释写「为什么」**：解释取舍、坑与边界条件，不复述代码在做什么。
- **测试跟随行为**：新增行为请补集成测试（`tests/` 下按主题分文件）；修 bug 请先写能复现的用例。
  测试里的固定端口段按文件划分，新增文件请挑一个未被占用的段并在文件头注明。

### 提交信息

提交标题使用类似 Conventional Commits 的前缀，描述本次改动：

```
feat: 支持自定义错误页
fix: 保留代理响应的请求 ID
docs: 补充部署步骤
```

一个提交聚焦一件事；行为变更请说明**为什么**改，以及验证方式。

### 提交 PR

1. 从 `main` 拉分支，保持提交历史可读；
2. PR 描述里写：改动动机、影响面（配置 / 行为 / 对外接口）、验证方式与结果；
3. 若改动了配置格式或对外行为，请同步检查[英文 README](README.md)、[中文 README](README.zh-CN.md)
   和 [YAML 示例](conf/sluicegate.yaml)；
4. 参与本项目即表示同意遵守 [行为准则](CODE_OF_CONDUCT.md)。

### 安全相关问题

请不要在 issue 或 PR 里公开披露安全漏洞，改用 [SECURITY.md](SECURITY.md) 描述的私密渠道。
