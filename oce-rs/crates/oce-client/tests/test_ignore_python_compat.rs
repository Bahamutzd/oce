//! 忽略规则与 Python 版逐路径比对。
//!
//! `tests/fixtures/ignore_tree.json` 描述一棵样例树（根/子目录 `.gitignore`、`.oceignore`、`!` 反选、目录规则、
//! 运行时规则、CRLF、BOM、深度上限、跳过目录……）；`ignore_expected.json` 是用 Python `LayeredIgnoreMatcher`
//! （pathspec 1.1.1）对同一棵树逐路径、分别以文件/目录身份求得的判定，由 `gen_ignore_expected.py` 生成：
//!
//! ```text
//! python gen_ignore_expected.py ignore_tree.json ignore_expected.json
//! ```

use std::fs;
use std::path::Path;

use oce_client::ignore::LayeredIgnoreMatcher;
use serde_json::Value;

fn build_tree(root: &Path, spec: &Value) {
    for (relative, content) in spec["files"].as_object().unwrap() {
        let path = root.join(relative);
        // 与生成期望值的 Python 脚本一致：「文件与目录同名」这类冲突项直接跳过（样例里只有 a/b 与 a/b/c）。
        let _ = fs::create_dir_all(path.parent().unwrap());
        let _ = fs::write(path, content.as_str().unwrap().as_bytes());
    }
}

#[test]
fn decisions_match_python_for_every_path() {
    let spec: Value = serde_json::from_str(include_str!("fixtures/ignore_tree.json")).unwrap();
    let expected: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/ignore_expected.json")).unwrap();
    let dir = tempfile::tempdir().unwrap();
    build_tree(dir.path(), &spec);
    let runtime: Vec<String> = spec["runtime"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    let matcher = LayeredIgnoreMatcher::new(dir.path(), &runtime);
    assert!(expected.len() > 400);

    let mut mismatches = Vec::new();
    let mut ignored = 0;
    for item in &expected {
        let path = item[0].as_str().unwrap();
        let is_dir = item[1].as_bool().unwrap();
        let want = item[2].as_bool().unwrap();
        let got = matcher.ignores(path, is_dir);
        if want {
            ignored += 1;
        }
        if got != want {
            mismatches.push(format!(
                "{path:?} is_dir={is_dir}: python={want} rust={got}"
            ));
        }
    }
    assert!(ignored > 50, "样例应有足够多被忽略的路径，实际 {ignored}");
    assert!(
        mismatches.is_empty(),
        "{} 条判定与 Python 不一致:\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}
