//! 限流模块：`limit_req`（令牌桶）与 `limit_conn`（并发连接数限制）。
//!
//! 两者都**按客户端 IP 分桶**（对标 nginx `limit_req_zone $binary_remote_addr`
//! / `limit_conn_zone $binary_remote_addr`）：早先是全站单桶，一个客户端打满
//! 之后会把所有用户一起 503 掉。
//!
//! - 令牌桶：按 `rate`（r/s）补充令牌，桶容量 `burst`，请求到来时消费 1 个
//!   令牌，不足则拒绝（503）。
//! - 连接数：计数当前每 IP 的活跃连接，超过 `max` 则拒绝（503）。
//!
//! 分桶状态用 `Mutex<HashMap<..>>`：写路径短（几十纳秒），远低于一次静态
//! 文件 IO；换来的是无需引入额外并发容器依赖。为避免「海量 IP 撑爆内存」，
//! 令牌桶在超过 `MAX_TRACKED_KEYS` 时清理「已回满」的桶——回满的桶与不存在
//! 的桶语义完全等价，删掉不改变任何限流结果。

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crate::core::config::LimitReqConfig;

/// 分桶表的最大条目数；超过后尝试清理「已回满」的桶。
const MAX_TRACKED_KEYS: usize = 65_536;

/// 令牌桶限流器（`limit_req`），按客户端 IP 分桶。
pub struct RateLimiter {
    rate: f64,
    burst: f64,
    buckets: Mutex<HashMap<IpAddr, Bucket>>,
}

struct Bucket {
    tokens: f64,
    last: Instant,
}

impl RateLimiter {
    pub fn from_config(config: &LimitReqConfig) -> Self {
        Self {
            rate: config.rate.max(1) as f64,
            burst: config.burst.max(1) as f64,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// 尝试为 `ip` 消费一个令牌；成功返回 `true`，被限流返回 `false`。
    pub fn acquire(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let mut buckets = self.buckets.lock().unwrap();

        if buckets.len() >= MAX_TRACKED_KEYS {
            // 桶已回满（elapsed * rate >= burst）等价于从未出现过，直接回收。
            let rate = self.rate;
            let burst = self.burst;
            buckets.retain(|_, b| now.duration_since(b.last).as_secs_f64() * rate < burst);
        }

        let bucket = buckets.entry(ip).or_insert(Bucket {
            tokens: self.burst,
            last: now,
        });

        let elapsed = now.duration_since(bucket.last).as_secs_f64();
        bucket.last = now;
        // 按速率补充令牌，封顶到 burst。
        bucket.tokens = (bucket.tokens + elapsed * self.rate).min(self.burst);

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// 并发连接数限制器（`limit_conn`），按客户端 IP 分桶。
pub struct ConnLimiter {
    max: u64,
    per_ip: Mutex<HashMap<IpAddr, u64>>,
    /// 全局限流次数（供指标/调试）。
    rejected: AtomicU64,
}

impl ConnLimiter {
    pub fn new(max: u32) -> Self {
        Self {
            max: max.max(1) as u64,
            per_ip: Mutex::new(HashMap::new()),
            rejected: AtomicU64::new(0),
        }
    }

    /// 尝试为 `ip` 登记一个并发连接；超限返回 `false`。
    pub fn try_acquire(&self, ip: IpAddr) -> bool {
        let mut per_ip = self.per_ip.lock().unwrap();
        let count = per_ip.entry(ip).or_insert(0);
        if *count >= self.max {
            self.rejected.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        *count += 1;
        true
    }

    /// 释放 `ip` 的一个并发连接。
    pub fn release(&self, ip: IpAddr) {
        let mut per_ip = self.per_ip.lock().unwrap();
        if let Some(count) = per_ip.get_mut(&ip) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                // 归零即删：避免长期运行后分桶表被历史 IP 撑大。
                per_ip.remove(&ip);
            }
        }
    }

    /// 累计被拒绝的请求数。
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(last: u8) -> IpAddr {
        IpAddr::from([10, 0, 0, last])
    }

    #[test]
    fn token_bucket_allows_up_to_burst_then_throttles() {
        let limiter = RateLimiter::from_config(&LimitReqConfig {
            rate: 1000,
            burst: 3,
        });
        // 前 3 个（burst=3）应全部放行。
        assert!(limiter.acquire(ip(1)));
        assert!(limiter.acquire(ip(1)));
        assert!(limiter.acquire(ip(1)));
        // 第 4 个立即请求被限流（桶已空）。
        assert!(!limiter.acquire(ip(1)));
    }

    #[test]
    fn token_bucket_refills_over_time() {
        let limiter = RateLimiter::from_config(&LimitReqConfig {
            rate: 1000,
            burst: 1,
        });
        assert!(limiter.acquire(ip(1)));
        assert!(!limiter.acquire(ip(1)));
        // 等待 >1ms（rate=1000/s => 1 token/ms）。
        std::thread::sleep(std::time::Duration::from_millis(2));
        assert!(limiter.acquire(ip(1)));
    }

    #[test]
    fn token_bucket_is_per_ip() {
        let limiter = RateLimiter::from_config(&LimitReqConfig { rate: 1, burst: 1 });
        // A 打满自己的桶后，B 不受影响（这正是旧版全站单桶的 bug）。
        assert!(limiter.acquire(ip(1)));
        assert!(!limiter.acquire(ip(1)));
        assert!(limiter.acquire(ip(2)), "不同 IP 必须各自独立计数");
        assert!(limiter.acquire(ip(3)), "不同 IP 必须各自独立计数");
    }

    #[test]
    fn conn_limiter_enforces_cap() {
        let limiter = ConnLimiter::new(2);
        assert!(limiter.try_acquire(ip(1)));
        assert!(limiter.try_acquire(ip(1)));
        assert!(!limiter.try_acquire(ip(1)));
        limiter.release(ip(1));
        assert!(limiter.try_acquire(ip(1)));
        assert_eq!(limiter.rejected(), 1);
    }

    #[test]
    fn conn_limiter_is_per_ip() {
        let limiter = ConnLimiter::new(1);
        assert!(limiter.try_acquire(ip(1)));
        // 另一个 IP 仍有自己的名额。
        assert!(limiter.try_acquire(ip(2)), "连接数上限必须按 IP 独立计数");
    }

    #[test]
    fn conn_limiter_forgets_idle_ips() {
        let limiter = ConnLimiter::new(2);
        assert!(limiter.try_acquire(ip(9)));
        limiter.release(ip(9));
        // 归零后应从分桶表移除，避免长期运行内存增长。
        assert!(limiter.per_ip.lock().unwrap().is_empty());
    }
}
