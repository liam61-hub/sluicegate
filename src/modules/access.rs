//! `allow` / `deny` 访问控制（对标 nginx `ngx_http_access_module`）。
//!
//! 语义：**按配置书写顺序逐条匹配，首条命中即决定**；若一条都不命中则放行
//! （等价于 nginx 在规则表末尾隐式加的那条 `allow all`）。
//!
//! nginx 里 `allow` / `deny` 是两条独立指令，先后顺序就是优先级；本项目用
//! YAML，映射表的键无法表达交错顺序，因此配置层把规则写成**序列**
//! （`access: [{allow: …}, {deny: …}]`），这里按序求值保住同一语义。
//!
//! 网络解析（CIDR / `all`）在 [`crate::core::config`]，本模块只负责
//! 「顺序 + 决策」这部分策略逻辑。

use std::net::IpAddr;

use crate::core::config::{AccessRuleConfig, IpCidr, normalize_mapped};

/// 编译后的访问控制表。
#[derive(Debug, Clone, Default)]
pub struct AccessList {
    rules: Vec<Rule>,
}

/// 单条规则：放行或拒绝某个地址集合。
#[derive(Debug, Clone, Copy)]
enum Rule {
    Allow(Net),
    Deny(Net),
}

/// 地址集合：任意地址（`all`）或一个网段。
#[derive(Debug, Clone, Copy)]
enum Net {
    Any,
    Cidr(IpCidr),
}

impl AccessList {
    /// 由配置构建。CIDR 合法性由启动期校验保证（`validate_access`），
    /// 故这里直接 `expect`——在热路径上再判一次只会把配置错误藏进日志。
    pub fn from_config(rules: &[AccessRuleConfig]) -> Self {
        let rules = rules
            .iter()
            .map(|r| {
                let net = parse_net(r.value());
                if r.is_allow() {
                    Rule::Allow(net)
                } else {
                    Rule::Deny(net)
                }
            })
            .collect();
        Self { rules }
    }

    /// 是否放行该客户端地址：首条命中决定结果，全不命中则放行。
    pub fn allows(&self, ip: IpAddr) -> bool {
        let ip = normalize_mapped(ip);
        for rule in &self.rules {
            let (allow, net) = match rule {
                Rule::Allow(net) => (true, net),
                Rule::Deny(net) => (false, net),
            };
            if net.contains(ip) {
                return allow;
            }
        }
        true
    }

    /// 规则条数是否为空（用于「未配置即不介入」的判断）。
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }
}

impl Net {
    fn contains(&self, ip: IpAddr) -> bool {
        match self {
            Net::Any => true,
            Net::Cidr(cidr) => cidr.contains(ip),
        }
    }
}

fn parse_net(raw: &str) -> Net {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("all") {
        return Net::Any;
    }
    Net::Cidr(IpCidr::parse(s).expect("配置校验已拒绝非法 CIDR"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(pairs: &[(&str, &str)]) -> Vec<AccessRuleConfig> {
        pairs
            .iter()
            .map(|(kind, value)| match *kind {
                "allow" => AccessRuleConfig::Allow((*value).to_string()),
                "deny" => AccessRuleConfig::Deny((*value).to_string()),
                other => panic!("未知规则类型 {other}"),
            })
            .collect()
    }

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn empty_rules_allow_everything() {
        let list = AccessList::from_config(&[]);
        assert!(list.is_empty());
        assert!(list.allows(ip("203.0.113.9")));
    }

    #[test]
    fn deny_all_blocks_everything() {
        let list = AccessList::from_config(&rules(&[("deny", "all")]));
        assert!(!list.allows(ip("127.0.0.1")));
        assert!(!list.allows(ip("::1")));
    }

    #[test]
    fn deny_cidr_blocks_only_that_network() {
        let list = AccessList::from_config(&rules(&[("deny", "10.0.0.0/8")]));
        assert!(!list.allows(ip("10.1.2.3")));
        assert!(list.allows(ip("11.1.2.3")));
    }

    #[test]
    fn first_match_wins_allow_before_broader_deny() {
        // allow 写在更宽的 deny 之前 → 子网被放行（nginx 的顺序语义）。
        let list =
            AccessList::from_config(&rules(&[("allow", "10.1.2.0/24"), ("deny", "10.0.0.0/8")]));
        assert!(list.allows(ip("10.1.2.5")));
        assert!(!list.allows(ip("10.1.3.5")));
    }

    #[test]
    fn first_match_wins_deny_before_narrower_allow() {
        // 顺序反过来 → 整段被拒，后写的 allow 不再生效。
        let list =
            AccessList::from_config(&rules(&[("deny", "10.0.0.0/8"), ("allow", "10.1.2.0/24")]));
        assert!(!list.allows(ip("10.1.2.5")));
    }

    #[test]
    fn no_match_falls_through_to_allow() {
        let list = AccessList::from_config(&rules(&[("allow", "192.168.0.0/16")]));
        assert!(list.allows(ip("192.168.1.1")));
        // 未命中任何规则 → 放行（隐式 allow all）。
        assert!(list.allows(ip("203.0.113.9")));
    }

    #[test]
    fn bare_address_matches_single_host() {
        let list = AccessList::from_config(&rules(&[("deny", "192.168.1.5")]));
        assert!(!list.allows(ip("192.168.1.5")));
        assert!(list.allows(ip("192.168.1.6")));
    }

    #[test]
    fn ipv4_rule_matches_mapped_ipv6_peer() {
        // 双栈监听下 peer.ip() 可能是 ::ffff:a.b.c.d，规则仍须命中。
        let list = AccessList::from_config(&rules(&[("deny", "127.0.0.1")]));
        assert!(!list.allows(ip("::ffff:127.0.0.1")));
    }

    #[test]
    fn ipv6_cidr_supported() {
        let list = AccessList::from_config(&rules(&[("deny", "2001:db8::/32")]));
        assert!(!list.allows(ip("2001:db8:1234::1")));
        assert!(list.allows(ip("2001:db9::1")));
    }

    #[test]
    fn zero_prefix_matches_all_of_that_family() {
        let list = AccessList::from_config(&rules(&[("deny", "0.0.0.0/0")]));
        assert!(!list.allows(ip("8.8.8.8")));
        // IPv6 规则不跨族命中。
        assert!(list.allows(ip("2001:db8::1")));
    }
}
