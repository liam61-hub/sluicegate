## 改动动机

<!-- 为什么需要这个改动？解决什么问题？关联的 issue：Fixes #123 -->

## 做了什么

<!-- 一句话概括；多处改动请分点 -->

## 影响面

- [ ] 配置格式变化（需同步 README「与 nginx 的差异」表 + `conf/sluicegate.yaml` 示例）
- [ ] 对外行为变化（状态码 / 响应头 / 日志格式）
- [ ] 涉及连接或请求热路径（需说明对每连接内存的影响）
- [ ] 仅文档 / 构建脚本，无行为变化

## 验证

<!-- 贴命令与结果。至少包含下面四项 -->

```sh
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
```

- 测试结果：<!-- 例如 275 passed / 0 failed -->
- 新增/修改的用例：
- 若涉及内存或性能：<!-- 说明是否在 Linux 上跑过 connmem / 真机冒烟；没跑就写「未跑，需 Linux」 -->

## 备注

<!-- 已知限制、后续计划、需要 reviewer 特别注意的地方 -->
