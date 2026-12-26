# Security policy

[简体中文](#安全策略)

## Reporting a vulnerability

Use **Report a vulnerability** under the repository's [Security advisories](https://github.com/liam61-hub/sluicegate/security/advisories) when the button is available. If it is unavailable, open an issue asking for a private contact channel and wait for a maintainer to respond. Keep vulnerability details and reproduction steps in the private report.

Include the affected version, reproduction steps, impact, and any disclosure preferences. We aim to acknowledge reports within 7 days and provide an initial assessment within 14 days. We coordinate the fix and disclosure timeline with the reporter based on severity. Security fixes go into the latest release once published.

## Deployment settings

- For TLS upstreams, enable `proxy.ssl.verify` and provide `trusted_certificate` to verify the server's identity. Verification defaults to `false`.
- Apply `allow` / `deny` rules on each location that needs them. Restrict access to `stub_status` when metrics are intended for operators.
- Enable `static.disable_symlinks` when untrusted users can create symlinks under the static root. It defaults to disabled.

## 安全策略

### 报告漏洞

**请不要通过公开 issue 披露安全漏洞。**

如果仓库的 [Security advisories](https://github.com/liam61-hub/sluicegate/security/advisories) 页面提供
**Report a vulnerability**，请从该入口提交。入口不可用时，请在公开 issue 中只说明「需要私密渠道」，
并等待维护者回复。受影响的版本、复现步骤、影响范围和披露偏好请通过私密渠道提供。

### 期望的时间线

| 阶段 | 期望 |
|---|---|
| 确认收到 | 7 天内 |
| 初步判断（是否影响、影响范围） | 14 天内 |
| 修复与披露 | 按严重程度协商，修复版本发布后在 advisory 中致谢（除非你要求匿名） |

### 支持范围

项目处于 `0.x` 阶段。有正式发布版本后，安全修复进入最新版本。

### 部署侧须知

本项目是网关，配置错误本身就会造成暴露面，几处容易踩的点：

- **`proxy.ssl.verify` 缺省为 `false`**（与 nginx `proxy_ssl_verify off` 一致）。
  到上游走 TLS 时请显式打开校验并提供 `trusted_certificate`，否则中间人无法被发现。
- **`allow` / `deny` 只在 `location` 级生效**。别指望在 server 级写一条 `deny` 就自动覆盖所有
  location（nginx 支持 server 级，本项目不支持，见 README 差异表）。
- **`static.disable_symlinks` 缺省关闭**（与 nginx 一致）。静态根下若有不可信内容的符号链接，
  请显式打开。
- **指标端点**：`stub_status` 会暴露运行时连接与请求计数，请按需用 `allow` / `deny` 限制来源。
