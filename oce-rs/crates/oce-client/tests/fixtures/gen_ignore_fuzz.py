"""随机 gitignore 规则 + 随机路径，生成 Python 版的判定作为差分测试夹具：python gen_fuzz.py out.json"""
import json
import pathlib
import random
import sys
import tempfile

from oce_client.ignore import LayeredIgnoreMatcher

rng = random.Random(20261209)
NAMES = ["a", "b", "ab", "abc", "a.py", "b.py", "x.txt", "x.log", "foo", "bar", "build", "dist", "src", "test", "lib", "A", "é", "中", "a-b", "a_b", ".hid", "[x]", "a b", "1", "2.c"]


def segment():
    r = rng.random()
    if r < 0.35:
        return rng.choice(NAMES)
    if r < 0.45:
        return "*"
    if r < 0.55:
        return "**"
    if r < 0.65:
        return "*" + rng.choice([".py", ".log", ".txt", "b", "o"])
    if r < 0.72:
        return rng.choice(["a", "b", "x"]) + "*"
    if r < 0.78:
        return "?" + rng.choice(["", "b", ".py"])
    if r < 0.85:
        return rng.choice(["[ab]", "[a-c]", "[!a]", "[^b]", "[a-]", "[]a]", "[!]a]", "[0-9]"]) + rng.choice(["", "*", ".py", "b"])
    if r < 0.9:
        return "\\" + rng.choice(["*", "?", "[", "#", "!", " "]) + rng.choice(["", "a"])
    return rng.choice(NAMES) + "*" + rng.choice(NAMES)


def pattern():
    segs = [segment() for _ in range(rng.choice([1, 1, 1, 2, 2, 3, 4]))]
    text = "/".join(segs)
    if rng.random() < 0.25:
        text = "/" + text
    if rng.random() < 0.3:
        text += "/"
    if rng.random() < 0.25:
        text = "!" + text
    if rng.random() < 0.05:
        text += " "
    if rng.random() < 0.03:
        text = "# " + text
    return text


def path():
    depth = rng.choice([1, 1, 2, 2, 3, 4])
    return "/".join(rng.choice(NAMES + ["a", "b", "a", "b"]) for _ in range(depth))


cases = []
attempts = 0
while len(cases) < 160 and attempts < 2000:
    attempts += 1
    lines = [pattern() for _ in range(rng.choice([1, 2, 3, 4, 6]))]
    root = pathlib.Path(tempfile.mkdtemp())
    (root / ".gitignore").write_bytes(("\n".join(lines) + "\n").encode("utf-8"))
    try:
        matcher = LayeredIgnoreMatcher(root, [])
        queries = []
        for _ in range(24):
            p = path()
            is_dir = rng.random() < 0.4
            queries.append([p, is_dir, matcher.ignores(p, is_dir=is_dir)])
    except Exception:  # Python 对非法模式直接抛异常：这类样例不进夹具
        continue
    cases.append({"lines": lines, "queries": queries})
json.dump(cases, open(sys.argv[1], "w"), ensure_ascii=False, separators=(",", ":"))
print(len(cases), sum(1 for c in cases for q in c["queries"] if q[2]), sum(len(c["queries"]) for c in cases))
