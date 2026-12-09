#!/usr/bin/env python3
"""比较两次评测运行的 per_query[].top_paths（含顺序）：列出变化的题。

用法: ident-compare.py <改前 runs 目录或 json> <改后 runs 目录或 json> [--clues clues.json]
`--clues` 是 {query_id: true/false}（题目是否含代码线索）；缺省时用 oce-intent 同款的简化判定不可行，
因此由调用方提供（见 ident-clues.py）。无线索的题只要有变化就返回非零退出码。
"""
import glob
import json
import sys


def load(path):
    if path.endswith(".json"):
        f = path
    else:
        f = sorted(glob.glob(path + "/*.json"))[-1]
    return json.load(open(f))


def main():
    a, b = load(sys.argv[1]), load(sys.argv[2])
    clues = {}
    if "--clues" in sys.argv:
        clues = json.load(open(sys.argv[sys.argv.index("--clues") + 1]))
    qa = {q["query_id"]: q for q in a["per_query"]}
    qb = {q["query_id"]: q for q in b["per_query"]}
    changed_noclue, changed_clue, same = [], [], 0
    for qid, x in qa.items():
        y = qb.get(qid)
        if y is None:
            continue
        if x["top_paths"] == y["top_paths"]:
            same += 1
            continue
        (changed_clue if clues.get(qid) else changed_noclue).append((qid, x, y))
    print(f"题数 {len(qa)}，完全一致 {same}，无线索且变化 {len(changed_noclue)}，有线索且变化 {len(changed_clue)}")
    print(f"得分 改前 {a['score_pct']} -> 改后 {b['score_pct']}")
    for title, items in (("【无线索题发生变化（应为 0）】", changed_noclue), ("【有线索题的变化】", changed_clue)):
        print(title)
        for qid, x, y in items:
            print(f"  {qid} {x['query']}  expected={x['expected_files']}")
            print(f"    前: {x['top_paths']}")
            print(f"    后: {y['top_paths']}")
    sys.exit(1 if changed_noclue else 0)


if __name__ == "__main__":
    main()
