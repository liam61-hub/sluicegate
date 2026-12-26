//! 仓库元数据护栏：公开面文件必须存在、可解析、链接可达。
//!
//! 为什么需要这些用例：`.github/` 下的 YAML 写错时，本地 `cargo test` 一切正常，
//! 表现只是「GitHub 上模板不生效 / 工作流不触发」；README 的相对链接断了也只有
//! 打开网页才会发现。这两类问题在发布前最容易被漏掉，用测试兜住成本极低。

use std::path::PathBuf;

const READMES: [(&str, &str); 2] = [
    ("README.md", "README.zh-CN.md"),
    ("README.zh-CN.md", "README.md"),
];

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// 工作流与 issue 模板必须是合法 YAML，且顶层是映射。
#[test]
fn workflow_and_issue_templates_are_valid_yaml() {
    let root = manifest_dir();
    let mut checked = Vec::new();
    for dir in [".github/workflows", ".github/ISSUE_TEMPLATE"] {
        let Ok(entries) = std::fs::read_dir(root.join(dir)) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("yml") {
                continue;
            }
            let text = std::fs::read_to_string(&path).unwrap();
            let value: serde_yaml::Value = serde_yaml::from_str(&text)
                .unwrap_or_else(|e| panic!("{} 不是合法 YAML: {e}", path.display()));
            assert!(value.is_mapping(), "{} 顶层应为映射", path.display());
            checked.push(path.file_name().unwrap().to_string_lossy().to_string());
        }
    }
    assert!(
        checked.len() >= 4,
        "应检查到工作流与 issue 模板，实际：{checked:?}"
    );
}

/// issue form 的必填结构与每个 body 项的 `type`。
#[test]
fn issue_forms_have_required_fields() {
    for name in ["bug.yml", "feature.yml"] {
        let path = manifest_dir().join(".github/ISSUE_TEMPLATE").join(name);
        let text = std::fs::read_to_string(&path).expect("issue 模板应存在");
        let v: serde_yaml::Value = serde_yaml::from_str(&text).unwrap();
        for key in ["name", "description", "body"] {
            assert!(
                v.get(key).is_some(),
                "{name} 缺少 `{key}`（GitHub issue form 必填字段）"
            );
        }
        let body = v
            .get("body")
            .and_then(|b| b.as_sequence())
            .expect("`body` 应为列表");
        assert!(!body.is_empty(), "{name} 的 body 不应为空");
        for (k, item) in body.iter().enumerate() {
            assert!(
                item.get("type").is_some(),
                "{name} 的 body[{k}] 缺少 `type`"
            );
        }
    }
}

/// README 里的社区文件链接必须可达（R7 的验收标准）。
#[test]
fn readme_community_links_resolve() {
    let root = manifest_dir();
    for (name, other_language) in READMES {
        let readme = std::fs::read_to_string(root.join(name)).unwrap();
        for target in [
            other_language,
            "CONTRIBUTING.md",
            "SECURITY.md",
            "CODE_OF_CONDUCT.md",
            "CHANGELOG.md",
        ] {
            assert!(
                readme.contains(&format!("({target})")),
                "{name} 应链接 {target}"
            );
            assert!(
                root.join(target).is_file(),
                "{target} 应存在于仓库根（{name} 链接可达）"
            );
        }
    }
}

/// README 中所有相对文件链接都必须指向真实存在的文件。
///
/// 公开快照会排除 `docs/` 等内部目录，若 README 链到被排除的路径，
/// 公开仓库就是一堆死链——这条用例把这种漂移拦在提交前。
#[test]
fn readme_relative_links_point_to_existing_files() {
    for (name, _) in READMES {
        check_readme_relative_links(name);
    }
}

fn check_readme_relative_links(name: &str) {
    let root = manifest_dir();
    let readme = std::fs::read_to_string(root.join(name)).unwrap();
    let mut checked = 0;
    let mut rest = readme.as_str();
    while let Some(pos) = rest.find("](") {
        rest = &rest[pos + 2..];
        let Some(end) = rest.find(')') else { break };
        let target = rest[..end].trim();
        rest = &rest[end..];
        if target.is_empty()
            || target.starts_with('#')
            || target.starts_with("http://")
            || target.starts_with("https://")
            || target.starts_with("mailto:")
        {
            continue;
        }
        // 去掉锚点与查询串，只校验文件路径部分。
        let path = target
            .split('#')
            .next()
            .unwrap_or(target)
            .split('?')
            .next()
            .unwrap_or(target);
        if path.is_empty() {
            continue;
        }
        assert!(
            root.join(path).exists(),
            "{name} 链接 `{target}` 指向的文件不存在（公开仓会变成死链）"
        );
        checked += 1;
    }
    assert!(checked > 0, "{name} 应至少有一个相对链接被检查到");
}
