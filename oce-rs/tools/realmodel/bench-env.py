"""把 oce bench profile 翻译成环境变量（KEY=VALUE 每行一条），供 Rust 版服务直接启动。

用法（在 Python 版仓库的 venv 中运行）：
    python bench-env.py <profile.toml> <tag> <data_dir>
与 `oce bench serve` 注入的变量一致，外加热改闸 OCE_BENCH_HOT_CONFIG=allow 与禁用 CWD .env。
"""

import sys
from pathlib import Path

from oce.bench.profiles import build_env, load_profile


def main() -> None:
    profile_path, tag, data_dir = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    env = build_env(load_profile(profile_path), tag, data_dir=data_dir)
    env["OCE_BENCH_HOT_CONFIG"] = "allow"
    env["OCE_DISABLE_DOTENV"] = "1"
    for key, value in sorted(env.items()):
        print(f"{key}={value}")


if __name__ == "__main__":
    main()
