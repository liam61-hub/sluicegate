//! 运行时指标（对标 nginx `stub_status`），全部原子计数，热路径零锁。
//!
//! 计数项：
//! - `active`        当前活跃连接数（兼作 `worker_connections` 限流的唯一数据源）
//! - `accepted`      累计接受连接数
//! - `handled_conns` 累计**已处理连接数**（拿到连接名额、真正进入处理管线的连接）
//! - `requests`      累计**已处理请求数**（keep-alive 连接可贡献多个）
//! - `reading`       正在读请求头的连接数（瞬时）
//! - `writing`       正在写响应的连接数（瞬时）
//! - 状态码分类      2xx / 3xx / 4xx / 5xx 累计请求数
//!
//! `handled_conns` 与 `requests` 必须分开计数：nginx `stub_status` 第二列指的是
//! **连接数**（通常等于 `accepts`），第三列才是请求数。若两者混用同一个计数器，
//! 第二列会恒等于第三列，`nginx-prometheus-exporter` 这类解析器就会把
//! `nginx_connections_handled` 读成请求数。
//!
//! 渲染采用 nginx `stub_status` 文本格式，并追加一行状态码分布。
//! 计数器为全局共享（`Arc<Metrics>`），跨 SIGHUP 热重载保留。

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// 运行时指标。
#[derive(Default)]
pub struct Metrics {
    /// 当前活跃连接数（含正在读/写/等待）。
    active: AtomicUsize,
    /// 累计接受连接数。
    accepted: AtomicU64,
    /// 累计已处理连接数（拿到 `worker_connections` 名额、真正进入处理管线）。
    ///
    /// 与 `accepted` 的差额 = 被限流拒绝/优雅退出期间拒收的连接数。
    handled_conns: AtomicU64,
    /// 累计已处理请求数（含 4xx/5xx 等直接响应；一条 keep-alive 连接可计多次）。
    requests: AtomicU64,
    /// 正在读请求头的连接数。
    reading: AtomicUsize,
    /// 正在写响应的连接数。
    writing: AtomicUsize,
    /// 按状态码大类累计的请求数。
    status_2xx: AtomicU64,
    status_3xx: AtomicU64,
    status_4xx: AtomicU64,
    status_5xx: AtomicU64,
}

impl Metrics {
    /// 尝试占用一个连接名额（`worker_connections` 限流）。
    ///
    /// `limit == 0` 表示不限制；超限返回 `false`，调用方不得持有名额。
    pub fn try_acquire(&self, limit: usize) -> bool {
        if limit == 0 {
            self.active.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        // 乐观递增，超限则回退（对齐 nginx worker_connections 语义）。
        let prev = self.active.fetch_add(1, Ordering::Relaxed);
        if prev >= limit {
            self.active.fetch_sub(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    /// 释放一个连接名额（由 `ConnectionPermit` 的 `Drop` 调用）。
    pub fn release(&self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }

    /// 当前活跃连接数（优雅退出时用于判断是否已排空）。
    pub fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    /// 记录一次新接受的连接。
    ///
    /// 与 [`handle_conn`](Self::handle_conn) 分离：`accept` 只表示内核层 accept
    /// 成功，被 `worker_connections` 拒收的连接也会计入（对齐 nginx）。
    pub fn accept(&self) {
        self.accepted.fetch_add(1, Ordering::Relaxed);
    }

    /// 记录一条**被处理**的连接（拿到连接名额、进入处理管线）。
    ///
    /// 对应 nginx `stub_status` 第二列 `handled`。
    pub fn handle_conn(&self) {
        self.handled_conns.fetch_add(1, Ordering::Relaxed);
    }

    /// 记录一个已处理的请求（对应 `stub_status` 第三列 `requests`）。
    pub fn record_request(&self) {
        self.requests.fetch_add(1, Ordering::Relaxed);
    }

    /// 进入读请求头阶段（`Reading` +1）。
    pub fn begin_read(&self) {
        self.reading.fetch_add(1, Ordering::Relaxed);
    }

    /// 退出读请求头阶段（`Reading` -1）。
    pub fn end_read(&self) {
        self.reading.fetch_sub(1, Ordering::Relaxed);
    }

    /// 进入写响应阶段（`Writing` +1）。
    pub fn begin_write(&self) {
        self.writing.fetch_add(1, Ordering::Relaxed);
    }

    /// 退出写响应阶段（`Writing` -1）。
    pub fn end_write(&self) {
        self.writing.fetch_sub(1, Ordering::Relaxed);
    }

    /// 按状态码大类记录一次响应。
    pub fn record_status(&self, status: u16) {
        let counter = match status {
            200..=299 => &self.status_2xx,
            300..=399 => &self.status_3xx,
            400..=499 => &self.status_4xx,
            500..=599 => &self.status_5xx,
            // 1xx / 其他非常规状态码不计入分类（保持与 nginx 一致的宽松语义）。
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// 渲染 nginx `stub_status` 文本。
    ///
    /// `Waiting` = 活跃连接数 - Reading - Writing（keep-alive 空闲连接）。
    /// 第三行三列语义严格对齐 nginx：`accepts`(连接) / `handled`(连接) / `requests`(请求)。
    pub fn render(&self) -> String {
        let active = self.active.load(Ordering::Relaxed);
        let reading = self.reading.load(Ordering::Relaxed);
        let writing = self.writing.load(Ordering::Relaxed);
        let waiting = active.saturating_sub(reading + writing);
        let accepted = self.accepted.load(Ordering::Relaxed);
        let handled_conns = self.handled_conns.load(Ordering::Relaxed);
        let requests = self.requests.load(Ordering::Relaxed);
        format!(
            "Active connections: {active}\n\
             server accepts handled requests\n\
             {accepted} {handled_conns} {requests}\n\
             Reading: {reading} Writing: {writing} Waiting: {waiting}\n\
             Status: 2xx={} 3xx={} 4xx={} 5xx={}\n",
            self.status_2xx.load(Ordering::Relaxed),
            self.status_3xx.load(Ordering::Relaxed),
            self.status_4xx.load(Ordering::Relaxed),
            self.status_5xx.load(Ordering::Relaxed),
        )
    }

    /// 渲染 Prometheus 文本格式（`text/plain; version=0.0.4`）。
    ///
    /// 只输出不依赖 location 的进程级指标；`open_file_cache` 这类按 location
    /// 区分的指标由事件层追加（它持有编译后的 location 列表）。
    pub fn render_prometheus(&self) -> String {
        let active = self.active.load(Ordering::Relaxed);
        let reading = self.reading.load(Ordering::Relaxed);
        let writing = self.writing.load(Ordering::Relaxed);
        let accepted = self.accepted.load(Ordering::Relaxed);
        let handled_conns = self.handled_conns.load(Ordering::Relaxed);
        let requests = self.requests.load(Ordering::Relaxed);
        let mut out = String::with_capacity(1024);
        out.push_str("# HELP sluicegate_connections_active 当前活跃连接数（含读/写/空闲）\n");
        out.push_str("# TYPE sluicegate_connections_active gauge\n");
        out.push_str(&format!("sluicegate_connections_active {active}\n"));
        out.push_str("# HELP sluicegate_connections_accepted_total 累计接受连接数\n");
        out.push_str("# TYPE sluicegate_connections_accepted_total counter\n");
        out.push_str(&format!(
            "sluicegate_connections_accepted_total {accepted}\n"
        ));
        out.push_str("# HELP sluicegate_connections_handled_total 累计已处理连接数\n");
        out.push_str("# TYPE sluicegate_connections_handled_total counter\n");
        out.push_str(&format!(
            "sluicegate_connections_handled_total {handled_conns}\n"
        ));
        out.push_str("# HELP sluicegate_connections_reading 正在读请求头的连接数\n");
        out.push_str("# TYPE sluicegate_connections_reading gauge\n");
        out.push_str(&format!("sluicegate_connections_reading {reading}\n"));
        out.push_str("# HELP sluicegate_connections_writing 正在写响应的连接数\n");
        out.push_str("# TYPE sluicegate_connections_writing gauge\n");
        out.push_str(&format!("sluicegate_connections_writing {writing}\n"));
        out.push_str("# HELP sluicegate_requests_total 累计处理请求数\n");
        out.push_str("# TYPE sluicegate_requests_total counter\n");
        out.push_str(&format!("sluicegate_requests_total {requests}\n"));
        out.push_str("# HELP sluicegate_requests_by_status 按状态码大类统计的请求数\n");
        out.push_str("# TYPE sluicegate_requests_by_status counter\n");
        for (label, value) in [
            ("2xx", self.status_2xx.load(Ordering::Relaxed)),
            ("3xx", self.status_3xx.load(Ordering::Relaxed)),
            ("4xx", self.status_4xx.load(Ordering::Relaxed)),
            ("5xx", self.status_5xx.load(Ordering::Relaxed)),
        ] {
            out.push_str(&format!(
                "sluicegate_requests_by_status{{status=\"{label}\"}} {value}\n"
            ));
        }
        out.push_str("# HELP sluicegate_build_info 构建信息（恒为 1）\n");
        out.push_str("# TYPE sluicegate_build_info gauge\n");
        out.push_str(&format!(
            "sluicegate_build_info{{version=\"{}\"}} 1\n",
            env!("CARGO_PKG_VERSION")
        ));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn try_acquire_honors_limit() {
        let m = Metrics::default();
        assert!(m.try_acquire(2));
        assert!(m.try_acquire(2));
        assert!(!m.try_acquire(2), "达到上限应拒绝");
        m.release();
        assert!(m.try_acquire(2), "释放后可再获取");
        assert_eq!(m.active.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn unlimited_when_limit_is_zero() {
        let m = Metrics::default();
        for _ in 0..1000 {
            assert!(m.try_acquire(0));
        }
        m.release();
        m.release();
        assert_eq!(m.active.load(Ordering::Relaxed), 998);
    }

    #[test]
    fn counters_increment_and_render_format() {
        let m = Metrics::default();
        m.try_acquire(0); // 活跃连接 ×2
        m.try_acquire(0);
        m.accept();
        m.accept();
        m.handle_conn();
        m.handle_conn();
        m.record_request();
        m.record_request();
        m.record_request();
        m.record_status(200);
        m.record_status(302);
        m.record_status(404);
        m.record_status(503);
        m.record_status(101); // 1xx 不计入分类

        m.begin_read();
        m.begin_write();
        let out = m.render();
        m.end_read();
        m.end_write();

        assert!(
            out.starts_with("Active connections: 2\n"),
            "首行应含活跃连接数: {out}"
        );
        assert!(
            out.contains("server accepts handled requests\n"),
            "第二/三行头: {out}"
        );
        assert!(out.contains("\n2 2 3\n"), "accepts/handled/requests: {out}");
        assert!(
            out.contains("Reading: 1 Writing: 1 Waiting: 0\n"),
            "瞬时读/写/等待: {out}"
        );
        assert!(
            out.contains("Status: 2xx=1 3xx=1 4xx=1 5xx=1\n"),
            "状态码分布: {out}"
        );
    }

    /// `stub_status` 第三行三列必须各自独立计数。
    ///
    /// 早期实现第二列直接复用 `requests`，导致 keep-alive 连接下
    /// `handled` 恒等于 `requests`（两者本该是「连接数 / 请求数」）。
    #[test]
    fn stub_status_three_columns_are_independent() {
        let m = Metrics::default();
        // 3 条连接被 accept，其中 2 条拿到名额进入处理管线（1 条被限流拒绝）。
        for _ in 0..3 {
            m.accept();
        }
        m.handle_conn();
        m.handle_conn();
        // 两条连接共处理 7 个请求（keep-alive 复用）。
        for _ in 0..7 {
            m.record_request();
        }

        let out = m.render();
        assert!(
            out.contains("\n3 2 7\n"),
            "accepts=3 handled=2 requests=7，三列互不相关: {out}"
        );

        // Prometheus 侧同样分裂成两个指标，不再互相顶替。
        let prom = m.render_prometheus();
        assert!(
            prom.contains("sluicegate_connections_handled_total 2\n"),
            "handled 应为连接数: {prom}"
        );
        assert!(
            prom.contains("sluicegate_requests_total 7\n"),
            "requests 应为请求数: {prom}"
        );
    }

    #[test]
    fn waiting_is_active_minus_read_write() {
        let m = Metrics::default();
        m.try_acquire(0); // active=1，等待中（keep-alive 空闲）
        let out = m.render();
        assert!(out.contains("Reading: 0 Writing: 0 Waiting: 1\n"), "{out}");
    }
}
