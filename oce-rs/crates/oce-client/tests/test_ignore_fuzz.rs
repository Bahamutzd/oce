//! 随机生成的 gitignore 规则（含 `**`、字符范围、转义、`!`、前导/结尾斜杠……）与随机路径的差分测试。
//! 期望判定由 `fixtures/gen_ignore_fuzz.py` 用 Python 版 `LayeredIgnoreMatcher` 求出
//! （Python 对非法模式会抛异常，这类样例不进夹具）。

use std::fs;

use oce_client::ignore::LayeredIgnoreMatcher;
use serde_json::Value;

#[test]
fn random_patterns_match_python() {
    let cases: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/ignore_fuzz.json")).unwrap();
    assert!(cases.len() >= 100);
    let mut mismatches = Vec::new();
    let mut total = 0;
    for case in &cases {
        let lines: Vec<&str> = case["lines"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join(".gitignore"), lines.join("\n") + "\n").unwrap();
        let matcher = LayeredIgnoreMatcher::new(dir.path(), &[]);
        for query in case["queries"].as_array().unwrap() {
            total += 1;
            let path = query[0].as_str().unwrap();
            let is_dir = query[1].as_bool().unwrap();
            let want = query[2].as_bool().unwrap();
            let got = matcher.ignores(path, is_dir);
            if got != want {
                mismatches.push(format!(
                    "rules={lines:?} path={path:?} is_dir={is_dir}: python={want} rust={got}"
                ));
            }
        }
    }
    assert!(total > 3000);
    assert!(
        mismatches.is_empty(),
        "{} 条判定与 Python 不一致:\n{}",
        mismatches.len(),
        mismatches[..mismatches.len().min(20)].join("\n")
    );
}
