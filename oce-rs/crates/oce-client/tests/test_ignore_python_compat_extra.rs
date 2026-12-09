//! 忽略规则与 Python 版的补充差分（按目录作用域索引 + 编译缓存预算之后的回归）：
//! Unicode 路径与规则、跨家族（`.oceignore` 与 `.gitignore`）反选、40 个兄弟目录各带规则文件、
//! 8 层深的嵌套规则文件、运行时规则、反斜杠/`./`/`//` 路径写法。
//!
//! `fixtures/ignore_tree_extra.json` 描述样例树，`ignore_expected_extra.json` 由
//! `gen_ignore_expected.py` 用 Python 版 `LayeredIgnoreMatcher` 逐路径（文件/目录两种身份）求得。

use std::fs;
use std::path::Path;

use oce_client::ignore::LayeredIgnoreMatcher;
use serde_json::Value;

fn build_tree(root: &Path, spec: &Value) {
    for (relative, content) in spec["files"].as_object().unwrap() {
        let path = root.join(relative);
        let _ = fs::create_dir_all(path.parent().unwrap());
        let _ = fs::write(path, content.as_str().unwrap().as_bytes());
    }
}

#[test]
fn extra_decisions_match_python_for_every_path() {
    let spec: Value =
        serde_json::from_str(include_str!("fixtures/ignore_tree_extra.json")).unwrap();
    let expected: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/ignore_expected_extra.json")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    build_tree(dir.path(), &spec);
    let runtime: Vec<String> = spec["runtime"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    let matcher = LayeredIgnoreMatcher::new(dir.path(), &runtime);
    assert!(expected.len() > 1000);

    let mut mismatches = Vec::new();
    let mut ignored = 0;
    for item in &expected {
        let path = item[0].as_str().unwrap();
        let is_dir = item[1].as_bool().unwrap();
        let want = item[2].as_bool().unwrap();
        if want {
            ignored += 1;
        }
        // 判定两遍：第二遍走已编译（或被淘汰后重编译）的规则层，结果必须一致。
        for _ in 0..2 {
            let got = matcher.ignores(path, is_dir);
            if got != want {
                mismatches.push(format!(
                    "{path:?} is_dir={is_dir}: python={want} rust={got}"
                ));
            }
        }
    }
    assert!(ignored > 200, "样例应有足够多被忽略的路径，实际 {ignored}");
    assert!(
        mismatches.is_empty(),
        "{} 条判定与 Python 不一致:\n{}",
        mismatches.len(),
        mismatches[..mismatches.len().min(30)].join("\n")
    );
}
