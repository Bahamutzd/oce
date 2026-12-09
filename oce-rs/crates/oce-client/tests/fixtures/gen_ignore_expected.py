"""用 Python 版 LayeredIgnoreMatcher 生成期望判定：python gen_expected.py ignore_tree.json ignore_expected.json"""
import json
import pathlib
import sys
import tempfile

from oce_client.ignore import LayeredIgnoreMatcher

spec = json.load(open(sys.argv[1], encoding="utf-8"))
root = pathlib.Path(tempfile.mkdtemp())
for rel, content in spec["files"].items():
    path = root / rel
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content.encode("utf-8"))
    except OSError:
        pass
matcher = LayeredIgnoreMatcher(root, spec["runtime"])
paths = set()
for rel in spec["files"]:
    parts = rel.split("/")
    for i in range(1, len(parts) + 1):
        paths.add("/".join(parts[:i]))
extra = [
    "sub/generated", "sub/x/generated", "other/generated", "docs", "node_modules", "web/node_modules", "build",
    "x/build", "temp", "a/temp", "foo", "cache", "pkg/cache", "secret", "out", "out/keep", "nested", "nested/m",
    "dist", "sub/dist", "target", "runtime_dir", "a/runtime_dir", "./src/main.py", "src\\main.py", ".git",
    ".oce-client", "src/.git", "a//b", "sub/deep/generated/", "a/", "",
]
paths.update(extra)
paths.update(spec.get("extra_paths", []))
result = []
for path in sorted(paths):
    for is_dir in (False, True):
        try:
            decision = matcher.ignores(path, is_dir=is_dir)
        except Exception as exc:  # noqa: BLE001
            decision = "error:" + type(exc).__name__
        result.append([path, is_dir, decision])
with open(sys.argv[2], "w", encoding="utf-8") as handle:
    json.dump(result, handle, ensure_ascii=False, indent=0)
print(len(result), sum(1 for item in result if item[2] is True))
