//! 数据集一致率：`resolve_rules` 与 gold 标签对比。Python 版规则判定在该数据集上为 96/96 = 100%，
//! Rust 版要求不低于 98%。

use oce_intent::resolve_rules;

const DATASET: &str = include_str!("data/intent-benchmark.jsonl");

#[test]
fn rules_accuracy_on_intent_benchmark() {
    let mut total = 0usize;
    let mut correct = 0usize;
    let mut misses = Vec::new();
    for line in DATASET.lines().filter(|l| !l.trim().is_empty()) {
        let row: serde_json::Value = serde_json::from_str(line).expect("jsonl 行必须合法");
        let query = row["query"].as_str().expect("query");
        let label = row["label"].as_str().expect("label");
        let got = serde_json::to_value(resolve_rules(query).intent).expect("序列化");
        total += 1;
        if got.as_str() == Some(label) {
            correct += 1;
        } else {
            misses.push(format!("{} 期望 {label} 实得 {got} : {query}", row["id"]));
        }
    }
    let accuracy = correct as f64 / total as f64;
    println!(
        "intent 规则判定准确率: {correct}/{total} = {:.2}%",
        accuracy * 100.0
    );
    for m in &misses {
        println!("MISS {m}");
    }
    assert!(total >= 90);
    assert!(
        accuracy >= 0.98,
        "准确率 {accuracy:.4} 低于 Python 基线(1.0)-2pp"
    );
}
