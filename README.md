# sluicegate

English · [简体中文](README.zh-CN.md)

sluicegate is a Rust reverse proxy and static file server for Linux. It uses Tokio for asynchronous I/O, YAML for configuration, and `sendfile` for eligible static responses. It supports graceful configuration reloads, TLS termination, and upstream load balancing.

## Quick start

Use Linux or WSL with Rust 1.85 or later, a C toolchain, and `curl`. Run these commands from the repository root.

```sh
cargo build --release --locked
mkdir -p www
printf 'Hello from sluicegate\n' > www/index.html
cat > sluicegate.local.yaml <<'YAML'
servers:
  - listen: ["127.0.0.1:8080"]
    server_name: localhost
    locations:
      - path: /
        static:
          root: ./www
          index: [index.html]
      - path: /health
        return:
          status: 200
          body: "ok"
YAML
./target/release/sluicegate -c sluicegate.local.yaml
```

From another terminal, check both routes.

```sh
curl -fsS http://127.0.0.1:8080/
curl -fsS http://127.0.0.1:8080/health
```

The responses are `Hello from sluicegate` and `ok`, respectively. Use Ctrl+C in the server terminal to stop it.

## Configuration

sluicegate loads one YAML file and validates it at startup. See the [annotated configuration](conf/sluicegate.yaml) for TLS and SNI, timeouts, caching, retries, access control, and rate limiting.

To add a reverse proxy, insert this route under the quick-start server's `locations` and add `upstreams` at the top level. Start an HTTP service on `127.0.0.1:9000`, then send `SIGHUP` or restart sluicegate to load the change. Request `/api/` to reach that service.

```yaml
# Under servers[0].locations
- path: /api/
  proxy:
    upstream: backend_api
    connect_timeout: 5s
    read_timeout: 30s
```

```yaml
# At the top level
upstreams:
  backend_api:
    strategy: least_conn
    servers:
      - addr: 127.0.0.1:9000
```

Update `backend_api` before using the bundled sample for proxy traffic. Its example listener and one of its upstreams both use port 8080.

### Command line

| Option | Behavior |
| --- | --- |
| `-c`, `--config <file>` | Load a specific file. The default is `sluicegate.yaml` in the working directory. |
| `-v`, `--version` | Print the version and exit. |
| `-h`, `--help` | Print usage and exit. |

### Signals

| Signal | Behavior |
| --- | --- |
| `SIGHUP` | Validate and reload configuration. Existing connections drain. A failed reload keeps the previous configuration active. |
| `SIGTERM`, `SIGINT` | Stop accepting connections, close idle keep-alive connections, and drain in-flight requests up to `http.shutdown_timeout`. |
| `SIGUSR1` | Reopen access and error logs after rotation. |

## Features

| Area | Capabilities |
| --- | --- |
| Static files | GET and HEAD, byte ranges, ETag and Last-Modified, MIME types, directory indexes, `autoindex`, `expires`, and `disable_symlinks`. Optional `open_file_cache` caches open file handles and can cache lookup errors. |
| Reverse proxy | HTTP/1.1 upstream connection pooling, `X-Forwarded-*` headers, connect/read/write timeouts, retries for idempotent requests, disk spill for large responses, a configurable response size limit, and an optional disk response cache. |
| HTTP/2 and WebSocket | Client HTTP/2 uses TLS ALPN. Upstream HTTP/2 supports prior-knowledge h2c and TLS with ALPN. WebSocket Upgrade and client-side RFC 8441 extended CONNECT use an HTTP/1.1 upstream. |
| Upstreams | Round-robin, weighted, least-connections, and IP hash balancing. Active TCP/HTTP and passive health checks. Periodic DNS refresh. |
| Routing and limits | `rewrite`, `return`, `try_files`, named locations, custom error pages, ordered CIDR access rules, per-client IP rate and connection limits, and request size and timeout limits. |
| Operations | TLS termination with SNI using rustls, certificate reload, gzip, `stub_status`, Prometheus output, access and error logs, and `X-Request-ID` propagation. |

## Differences from nginx

Port your configuration to YAML and verify the routes and behavior your deployment depends on. The table covers the main migration differences.

| Area | sluicegate behavior |
| --- | --- |
| Configuration | One YAML file. Translate `nginx.conf` and its includes into that file. |
| Directory index | `static.index` defaults to an empty list. Configure `index: [index.html]` to serve index files. Directory requests return 403 when no index is found and `autoindex` is disabled. |
| Directory listings | `autoindex` produces sluicegate's own HTML, which can affect tools that parse nginx's output. |
| Client HTTP/2 | Available on TLS listeners through ALPN with `http2: true`. Plaintext listeners serve HTTP/1.1. |
| Upstream TLS | `proxy.ssl` requires `proxy.http_version: 2`. Set `verify: true` and supply a PEM CA file with `trusted_certificate` to verify upstream certificates. The default is `verify: false`. |
| `try_files` | Supports the `$uri` variable. Use a trailing slash to probe a directory, for example `$uri/`. The fallback may be a URI, `@name`, or `=CODE`. |
| `allow` / `deny` | Use an ordered `access` list on each location, for example `access: ["allow 127.0.0.1", "deny all"]`. The first matching rule wins. Unmatched requests are allowed. |
| `error_page` | Configure this on a location for status codes 300–599. Targets can be a URI or a named location in the same server. By default the original status is preserved. Use `=CODE` to force a status or `=` to use the fallback response's status. |
| `stub_status` | Adds a fifth line with response status-class counters. Query the same endpoint with `?format=prometheus` for Prometheus metrics. |
| Unsupported directives | Plan alternatives for `auth_basic`, `ssi`, `sub_filter`, and `proxy_ssl_certificate` (upstream mTLS). |

## Deployment

### Container

Build the Linux image from the repository root. Create `www/index.html` as shown in the quick start, or use your own static content.

```sh
docker build -t sluicegate:local .
docker run --rm -p 127.0.0.1:8080:8080 \
  -v "$PWD/www:/var/www/html:ro" sluicegate:local
```

The image runs as the `sluicegate` user and reads `/etc/sluicegate/sluicegate.yaml`. Mount a complete YAML file at that path to use your own configuration. Ensure the container user can read the mounted files. The bundled config exposes `/status`; restrict access before exposing it to clients.

### systemd and logrotate

Create a system user and group named `sluicegate`. Make `/var/log/sluicegate` and `/var/cache/sluicegate` writable by that account and create `/var/www/html` for static content. The unit's filesystem sandbox requires these paths to exist. Ensure the service account can read the configuration, site files, and any TLS certificate and key files it needs.

```sh
sudo install -m 0755 target/release/sluicegate /usr/local/bin/sluicegate
sudo install -d -m 0755 /etc/sluicegate
sudo install -m 0644 conf/sluicegate.yaml /etc/sluicegate/sluicegate.yaml
sudo install -m 0644 deploy/sluicegate.service /etc/systemd/system/sluicegate.service
sudo install -m 0644 deploy/sluicegate.logrotate /etc/logrotate.d/sluicegate
```

Review `/etc/sluicegate/sluicegate.yaml` for your listener, upstreams and access rules before starting the service.

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now sluicegate
```

Use `sudo systemctl reload sluicegate` after changing the configuration. The [service unit](deploy/sluicegate.service) sets `LimitNOFILE` for high connection counts. The [logrotate example](deploy/sluicegate.logrotate) sends `SIGUSR1` after rotating the log files.

## Development and benchmarks

Run the same checks as CI on Linux or WSL.

```sh
cargo fmt --all -- --check
cargo build --locked --all-targets
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

See the [benchmark guide](bench/README.md) for dependencies, fixtures, repeatable measurements, and functional smoke tests. Historical results describe the environment in which they were recorded.

## Project links

- [Contributing](CONTRIBUTING.md)
- [Security policy](SECURITY.md)
- [Code of conduct](CODE_OF_CONDUCT.md)
- [Changelog](CHANGELOG.md)
- [MIT license](LICENSE)
