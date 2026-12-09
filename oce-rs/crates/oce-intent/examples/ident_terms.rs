//! 评测辅助：从 stdin 逐行读查询，输出每行的「标识符出现位置」查询词（JSON Lines），
//! 用来判断评测题是否含代码线索（见 tools/baseline/ident-compare.py）。

use std::io::BufRead;

fn main() {
    for line in std::io::stdin().lock().lines().map_while(Result::ok) {
        let terms: Vec<serde_json::Value> = oce_intent::extract_ident_terms(&line)
            .into_iter()
            .map(|t| serde_json::json!({"text": t.text, "weak": t.weak}))
            .collect();
        println!("{}", serde_json::json!({"query": line, "terms": terms}));
    }
}
