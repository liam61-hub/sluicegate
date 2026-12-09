# syntax=docker/dockerfile:1
#
# 多阶段构建：builder 里编译，运行镜像只带二进制 + 默认配置。
#   docker build -t sluicegate:0.1.0 .
#   docker run --rm -p 8080:8080 -v $PWD/www:/var/www/html sluicegate:0.1.0
#
# 说明：
# - 运行镜像必须是 Linux（多阶段构建的 builder 也是 Linux）。代码本身 Linux 与
#   macOS 均可编译：`std::os::fd` / `tokio::signal::unix` 属 Unix 通用，
#   `sendfile` 在 src/platform/sendfile.rs 有 linux / macos 两份实现。
# - 进程收到 SIGTERM 会优雅退出（停止 accept → 排空在途请求），
#   与 `docker stop` 的默认信号一致，故不需要额外包装。

FROM rust:1.85-bookworm AS builder
WORKDIR /src

# 先只拷依赖清单，利用 Docker 层缓存（依赖不变时不重复编译）。
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && echo 'fn main() {}' > src/main.rs \
    && cargo build --release --locked \
    && rm -rf src

COPY src ./src
# 触碰 main.rs，确保上面的占位产物被真实代码覆盖。
RUN touch src/main.rs && cargo build --release --locked

FROM debian:bookworm-slim

RUN groupadd --system sluicegate \
    && useradd --system --gid sluicegate --no-create-home --shell /usr/sbin/nologin sluicegate \
    && mkdir -p /etc/sluicegate /var/log/sluicegate /var/cache/sluicegate /var/www/html \
    && chown -R sluicegate:sluicegate /var/log/sluicegate /var/cache/sluicegate

COPY --from=builder /src/target/release/sluicegate /usr/local/bin/sluicegate
COPY conf/sluicegate.yaml /etc/sluicegate/sluicegate.yaml

USER sluicegate
EXPOSE 8080
STOPSIGNAL SIGTERM

ENTRYPOINT ["/usr/local/bin/sluicegate", "-c", "/etc/sluicegate/sluicegate.yaml"]
