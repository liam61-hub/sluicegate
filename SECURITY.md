# 安全策略

## 报告漏洞

**请不要通过公开 issue 披露安全漏洞。**

请使用 GitHub 的私密披露渠道：

1. 打开本仓库的 **Security** 标签页；
2. 选择 **Report a vulnerability**（Private vulnerability reporting）；
3. 在报告里说明：受影响版本、复现步骤、影响面，以及你希望的处置方式。

如果该入口不可用，请新建一个 issue，**只写「需要私密渠道」**并留下联系方式，维护者会主动联系你，
请不要在 issue 正文里贴出漏洞细节。

## 期望的时间线

| 阶段 | 期望 |
|---|---|
| 确认收到 | 7 天内 |
| 初步判断（是否影响、影响范围） | 14 天内 |
| 修复与披露 | 按严重程度协商，修复版本发布后在 advisory 中致谢（除非你要求匿名） |

## 支持范围

项目处于 `0.x` 阶段，安全修复进入最新发布版本，不维护旧分支。

## 部署侧须知

本项目是网关，配置错误本身就会造成暴露面，几处容易踩的点：

- **`proxy.ssl.verify` 缺省为 `false`**（与 nginx `proxy_ssl_verify off` 一致）。
  到上游走 TLS 时请显式打开校验并提供 `trusted_certificate`，否则中间人无法被发现。
- **`allow` / `deny` 只在 `location` 级生效**。别指望在 server 级写一条 `deny` 就自动覆盖所有
  location（nginx 支持 server 级，本项目不支持，见 README 差异表）。
- **`static.disable_symlinks` 缺省关闭**（与 nginx 一致）。静态根下若有不可信内容的符号链接，
  请显式打开。
- **指标端点**：`stub_status` 会暴露运行时连接与请求计数，请按需用 `allow` / `deny` 限制来源。
