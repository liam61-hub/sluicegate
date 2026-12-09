//! rewrite / return 模块。
//!
//! - `return`：直接返回指定状态码（3xx 时 `body` 作为 `Location` 头）。
//! - `rewrite`：正则替换 URI 路径；`redirect=true` 时 302 重定向，
//!   否则内部重写（由调用方重新路由）。

use regex::Regex;

use crate::core::config::{ReturnConfig, RewriteConfig};
use crate::core::http::Response;

/// `return` 指令构造响应。
pub fn return_response(config: &ReturnConfig) -> Response {
    let is_redirect = (300..400).contains(&config.status);
    let body = config.body.as_deref().unwrap_or("");

    let mut resp = Response::new(config.status);
    if is_redirect && !body.is_empty() {
        resp = resp.header("Location", body);
    } else if !body.is_empty() {
        resp = resp.body(body.to_string());
    }
    resp
}

/// 编译后的 rewrite 规则集。
pub struct RewriteRules {
    rules: Vec<(Regex, String, bool)>,
}

impl RewriteRules {
    /// 从配置编译；无有效规则返回 `None`。非法正则跳过（记录为警告）。
    pub fn from_config(configs: &[RewriteConfig]) -> Option<Self> {
        let rules: Vec<(Regex, String, bool)> = configs
            .iter()
            .filter_map(|c| {
                Regex::new(&c.pattern)
                    .map(|re| (re, c.replacement.clone(), c.redirect))
                    .map_err(|e| tracing::warn!(pattern = %c.pattern, error = %e, "rewrite 正则非法，已忽略"))
                    .ok()
            })
            .collect();
        if rules.is_empty() {
            None
        } else {
            Some(Self { rules })
        }
    }

    /// 匹配 URI 路径，命中返回 `(新 URI, 是否 redirect)`。
    pub fn apply(&self, uri: &str) -> Option<(String, bool)> {
        let path = uri.split('?').next().unwrap_or(uri);
        let query = uri.split_once('?').map(|(_, q)| q);

        for (re, replacement, redirect) in &self.rules {
            if let Some(captures) = re.captures(path) {
                let mut new_path = replacement.clone();
                // 替换 $1..$9 反向引用。
                for (i, cap) in captures.iter().enumerate().skip(1) {
                    if let Some(m) = cap {
                        new_path = new_path.replace(&format!("${i}"), m.as_str());
                    }
                }
                // 保留原查询串。
                if let Some(q) = query {
                    new_path.push('?');
                    new_path.push_str(q);
                }
                return Some((new_path, *redirect));
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn return_redirect_sets_location() {
        let resp = return_response(&ReturnConfig {
            status: 301,
            body: Some("https://example.com/new".into()),
        });
        assert_eq!(resp.status(), 301);
        assert!(
            resp.headers()
                .iter()
                .any(|(n, v)| n == "Location" && v == "https://example.com/new")
        );
    }

    #[test]
    fn return_text_sets_body() {
        let resp = return_response(&ReturnConfig {
            status: 200,
            body: Some("hello".into()),
        });
        assert_eq!(resp.status(), 200);
        match resp.body_ref() {
            crate::core::http::Body::Bytes(b) => assert_eq!(b, b"hello"),
            _ => panic!("应为 Bytes body"),
        }
    }

    #[test]
    fn rewrite_plain_replacement() {
        let rules = RewriteRules::from_config(&[RewriteConfig {
            pattern: "^/old/(.*)$".into(),
            replacement: "/new/$1".into(),
            redirect: false,
        }])
        .unwrap();
        let (new_uri, redirect) = rules.apply("/old/path?x=1").unwrap();
        assert_eq!(new_uri, "/new/path?x=1");
        assert!(!redirect);
    }

    #[test]
    fn rewrite_redirect_flag() {
        let rules = RewriteRules::from_config(&[RewriteConfig {
            pattern: "^/go$".into(),
            replacement: "/target".into(),
            redirect: true,
        }])
        .unwrap();
        let (new_uri, redirect) = rules.apply("/go").unwrap();
        assert_eq!(new_uri, "/target");
        assert!(redirect);
    }

    #[test]
    fn rewrite_no_match() {
        let rules = RewriteRules::from_config(&[RewriteConfig {
            pattern: "^/a".into(),
            replacement: "/b".into(),
            redirect: false,
        }])
        .unwrap();
        assert!(rules.apply("/other").is_none());
    }

    #[test]
    fn invalid_regex_is_skipped() {
        assert!(
            RewriteRules::from_config(&[RewriteConfig {
                pattern: "(".into(), // 非法正则
                replacement: "/x".into(),
                redirect: false,
            }])
            .is_none()
        );
    }
}
