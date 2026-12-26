## Motivation / 改动动机

<!-- What problem does this solve? Link the issue if applicable, for example Fixes #123. -->

## Changes / 做了什么

<!-- Summarize the changes. -->

## Impact / 影响面

- [ ] Configuration changes / 配置格式变化（update both READMEs and `conf/sluicegate.yaml` as needed）
- [ ] User-visible behavior changes / 对外行为变化（status codes, headers or logs）
- [ ] Request or connection hot path / 请求或连接热路径（describe the per-connection memory impact）
- [ ] Documentation or build scripts only / 仅文档或构建脚本

## Verification / 验证

<!-- Share commands and results, including which checks ran on Linux. -->

```sh
cargo fmt --all -- --check
cargo build --locked --all-targets
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

- Test results / 测试结果
- Added or updated tests / 新增或更新的用例
- Linux memory or performance results, if applicable / Linux 内存或性能结果

## Notes / 备注

<!-- Include limitations or details that need special review. -->
