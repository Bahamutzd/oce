"""``--server-bin`` 外部服务端、reset 的 WAL/SHM 清理、客户端 import 隔离、白名单防漂移。"""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from oce.bench import blobs as bench_blobs
from oce.bench import sweep as bench_sweep
from oce.bench.cli import run_bench
from oce.bench.service import (
    ServiceError,
    ResetPlan,
    build_server_command,
    execute_reset,
    serve_external,
    sqlite_files,
)

from tests.unit.bench.test_service import _local_profile, _restore_environ  # noqa: F401


def _fake_server(tmp_path: Path, exit_code: int = 0) -> Path:
    """假的服务端可执行脚本：把 argv 与关键环境变量写入 out.json 后退出。"""
    script = tmp_path / "fake-oce"
    out = tmp_path / "out.json"
    script.write_text(
        textwrap.dedent(
            f"""\
            #!{sys.executable}
            import json, os, sys
            json.dump(
                {{"argv": sys.argv[1:],
                  "hot": os.environ.get("OCE_BENCH_HOT_CONFIG"),
                  "nodotenv": os.environ.get("OCE_DISABLE_DOTENV"),
                  "db_url": os.environ.get("DB_URL")}},
                open({str(out)!r}, "w"),
            )
            sys.exit({exit_code})
            """
        )
    )
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    return script


def test_build_server_command():
    cmd = build_server_command("/x/oce", data_dir=Path("/d"), host="127.0.0.1", port=1)
    assert cmd == ["/x/oce", "serve", "--data-dir", "/d", "--host", "127.0.0.1", "--port", "1"]


def test_serve_external_passes_args_and_env(tmp_path, _restore_environ):  # noqa: F811
    import json

    script = _fake_server(tmp_path, exit_code=0)
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    code = serve_external(
        _local_profile(tmp_path), "t1", server_bin=script, data_dir=data_dir,
        port=18988, host="127.0.0.1",
    )
    assert code == 0
    got = json.loads((tmp_path / "out.json").read_text())
    assert got["argv"] == [
        "serve", "--data-dir", str(data_dir), "--host", "127.0.0.1", "--port", "18988",
    ]
    assert got["hot"] == "allow"
    assert got["nodotenv"] == "1"
    assert "oce_bench" in got["db_url"]


def test_serve_external_missing_binary(tmp_path, _restore_environ):  # noqa: F811
    with pytest.raises(ServiceError):
        serve_external(
            _local_profile(tmp_path), "t1", server_bin=tmp_path / "nope", data_dir=tmp_path
        )


def test_cli_serve_server_bin_exit_code(tmp_path, monkeypatch, _restore_environ):  # noqa: F811
    """CLI 透传退出码；OCE_BENCH_SERVER_BIN 环境变量与 --server-bin 等效。"""
    script = _fake_server(tmp_path, exit_code=3)
    import oce.bench.cli as bench_cli

    monkeypatch.setattr(bench_cli, "_resolve_profile", lambda _n: _local_profile(tmp_path))
    monkeypatch.setenv("OCE_BENCH_SERVER_BIN", str(script))
    rc = run_bench([
        "serve", "--profile", "local", "--tag", "t",
        "--port", "18999", "--data-dir", str(tmp_path / "dd"),
    ])
    assert rc == 3


def test_serve_external_signal_forwarding(tmp_path, _restore_environ):  # noqa: F811
    """SIGTERM 发给父进程时转发给子进程：子进程捕获后写标记文件。"""
    import signal
    import threading
    import time

    marker = tmp_path / "got-term"
    script = tmp_path / "sleeper"
    script.write_text(
        f"#!{sys.executable}\nimport signal,sys,time\n"
        f"signal.signal(signal.SIGTERM, lambda *a: (open({str(marker)!r},'w').write('1'), sys.exit(0)))\n"
        "open(" + repr(str(tmp_path / "ready")) + ",'w').write('1')\n"
        "time.sleep(30)\n"
    )
    script.chmod(0o755)

    def _kill():
        for _ in range(100):
            if (tmp_path / "ready").exists():
                break
            time.sleep(0.05)
        os.kill(os.getpid(), signal.SIGTERM)

    threading.Thread(target=_kill, daemon=True).start()
    code = serve_external(
        _local_profile(tmp_path), "t1", server_bin=script, data_dir=tmp_path
    )
    assert code == 0
    assert marker.exists()


def test_reset_removes_wal_shm_and_milvus(tmp_path):
    db = tmp_path / "oce_bench.db"
    mv = tmp_path / "milvus.db"
    for base in (db, mv):
        for f in sqlite_files(base):
            f.write_text("x")
    assert {f.name for f in sqlite_files(db)} == {
        "oce_bench.db", "oce_bench.db-wal", "oce_bench.db-shm"
    }
    plan = ResetPlan(
        db_url="sqlite+aiosqlite:///x", is_sqlite=True, collections=(),
        protected_skipped=(), sqlite_db_path=db, milvus_lite_path=mv,
    )
    summary = execute_reset(plan)
    assert len(summary["deleted_files"]) == 6
    assert not any(tmp_path.glob("*.db*"))


def test_reset_keep_db_keeps_sqlite_sidecars(tmp_path):
    db = tmp_path / "oce_bench.db"
    db.write_text("x")
    (tmp_path / "oce_bench.db-wal").write_text("x")
    plan = ResetPlan(
        db_url="sqlite+aiosqlite:///x", is_sqlite=True, collections=(),
        protected_skipped=(), sqlite_db_path=db, milvus_lite_path=None,
    )
    assert execute_reset(plan, keep_db=True)["deleted_files"] == []
    assert db.exists()


def test_reset_tables_exclude_sqlx_migrations():
    from oce.bench.service import RESET_TABLES

    assert "_sqlx_migrations" not in RESET_TABLES


def test_hot_whitelist_matches_server():
    """bench 内的白名单副本必须与服务端 reconfigure.py 一致（防漂移）。"""
    from oce.application.commands import reconfigure as srv

    assert bench_sweep.HOT_RETRIEVAL_FIELDS == srv.HOT_RETRIEVAL_FIELDS
    assert bench_sweep.HOT_FLAG_FIELDS == srv.HOT_FLAG_FIELDS
    assert bench_sweep.HOT_MILVUS_FIELDS == srv.HOT_MILVUS_FIELDS
    assert bench_sweep.HOT_RERANK_FIELDS == srv.HOT_RERANK_FIELDS


def test_source_filter_and_blob_name_match_server():
    from oce.application.service import compute_blob_name
    from oce.domain.services import source_filter as srv

    assert bench_blobs.IGNORED_DIRECTORY_NAMES == srv.IGNORED_DIRECTORY_NAMES
    assert bench_blobs.IGNORED_FILE_SUFFIXES == srv.IGNORED_FILE_SUFFIXES
    for p in ["a/b.py", "node_modules/x.js", "x/.git/y", "a.min.js", "A/B.PNG", "pkg.egg-info/z.py"]:
        assert bench_blobs.is_ignored_source_path(p) == srv.is_ignored_source_path(p)
    assert bench_blobs.is_binary_source("a\x00b") == srv.is_binary_source("a\x00b")
    assert bench_blobs.compute_blob_name("p", "c") == compute_blob_name("p", "c")


@pytest.mark.parametrize("cmd", ["list", "init", "compare", "report", "run", "sweep", "reconfigure"])
def test_client_commands_do_not_load_server_modules(tmp_path, cmd):
    """独立进程：构建 bench 解析器并加载客户端命令模块后，不应加载服务端包。"""
    code = textwrap.dedent(
        f"""
        import sys
        from oce.bench.cli import run_bench
        import oce.bench.sweep, oce.bench.blobs, oce.bench.harness, oce.bench.compare, oce.bench.report
        try:
            run_bench([{cmd!r}, "--help"])
        except SystemExit:
            pass
        bad = [m for m in sys.modules if m.split(".")[:2] in (["oce","application"], ["oce","infrastructure"], ["oce","domain"])]
        print("BAD", bad)
        sys.exit(1 if bad else 0)
        """
    )
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=tmp_path)
    assert r.returncode == 0, r.stdout + r.stderr
