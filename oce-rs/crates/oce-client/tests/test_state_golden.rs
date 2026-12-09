//! 状态库「改动前后最终内容一致」的金样本测试：用固定场景（新增/修改/删除/暂存内容/Python 遗留内容/
//! 上传失败重试/目录删除）驱动同步，每一步之后转储 `files` / `meta` / `outbox_operations` 的全部内容，
//! 与 `fixtures/state_golden.txt`（由优化前的实现生成）逐字比较。`mtime_ns` 与 `created_at` 随机器变化，转储时打码。

mod common;

use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::time::Duration;

use common::FakeApi;
use oce_client::context::{ContextOptions, WorkspaceContext};

fn options() -> ContextOptions {
    ContextOptions {
        ready_timeout: Duration::ZERO,
        upload_concurrency: 1,
        ..ContextOptions::default()
    }
}

fn dump_query(conn: &rusqlite::Connection, sql: &str, columns: usize, tag: &str, out: &mut String) {
    let mut stmt = conn.prepare(sql).unwrap();
    let rows = stmt
        .query_map([], |row| {
            let mut parts = Vec::new();
            for index in 0..columns {
                let value: rusqlite::types::Value = row.get(index)?;
                parts.push(format!("{value:?}"));
            }
            Ok(parts.join(" | "))
        })
        .unwrap();
    for row in rows {
        writeln!(out, "{tag} {}", row.unwrap()).unwrap();
    }
}

fn dump(root: &Path, label: &str, out: &mut String) {
    let conn = rusqlite::Connection::open(root.join(".oce-client/state.sqlite3")).unwrap();
    writeln!(out, "== {label}").unwrap();
    dump_query(
        &conn,
        "SELECT path, blob_name, committed_blob_name, status, content, size, \
         CASE WHEN mtime_ns IS NULL THEN 'NULL' ELSE 'T' END, source, generation, skip_reason \
         FROM files ORDER BY rowid",
        10,
        "F",
        out,
    );
    dump_query(
        &conn,
        "SELECT key, value FROM meta ORDER BY key",
        2,
        "M",
        out,
    );
    dump_query(
        &conn,
        "SELECT id, kind, payload, status, attempts, last_error, \
         CASE WHEN created_at > 0 THEN 'T' ELSE '0' END FROM outbox_operations ORDER BY id",
        7,
        "O",
        out,
    );
}

#[test]
fn state_tables_match_golden_after_scenario() {
    let dir = tempfile::tempdir().unwrap();
    let root = oce_client::util::resolve_path(dir.path());
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::create_dir_all(root.join("pkg")).unwrap();
    fs::write(root.join("a.py"), "a-one").unwrap();
    fs::write(root.join("b.py"), "b-one").unwrap();
    fs::write(root.join("c.py"), "c-one").unwrap();
    fs::write(root.join("sub/d.py"), "d-one").unwrap();
    fs::write(root.join("pkg/p1.py"), "p1").unwrap();
    fs::write(root.join("pkg/p2.py"), "p2p2").unwrap();
    fs::write(root.join("x.bin"), b"bi\0nary").unwrap();
    let api = FakeApi::default();
    let mut out = String::new();
    {
        let mut context = WorkspaceContext::open(&root, Box::new(api.clone()), options()).unwrap();
        context.sync().unwrap();
        dump(&root, "初次同步", &mut out);

        // 修改 / 删除 / 新增，外加暂存内容（覆盖磁盘文件、纯暂存）。
        fs::write(root.join("a.py"), "a-two-two").unwrap();
        fs::remove_file(root.join("b.py")).unwrap();
        fs::write(root.join("e.py"), "e-one").unwrap();
        context.observe_file("f.py", "staged-only").unwrap();
        context.observe_file("c.py", "c-staged").unwrap();
        context.sync().unwrap();
        dump(&root, "增量同步 + 暂存", &mut out);

        // Python 遗留：filesystem 记录里残留内容与 skip_reason，外加一条 skipped 记录。
        {
            let conn = rusqlite::Connection::open(root.join(".oce-client/state.sqlite3")).unwrap();
            conn.execute(
                "UPDATE files SET content = 'stale', skip_reason = 'old' WHERE path = 'sub/d.py'",
                [],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO files(path, blob_name, status, size, mtime_ns, source, generation) \
                 VALUES ('legacy.py', NULL, 'skipped', 0, NULL, 'filesystem', 1)",
                [],
            )
            .unwrap();
        }
        context.sync().unwrap();
        dump(&root, "无变化同步（清遗留内容）", &mut out);

        // 上传失败后保持 checkpoint 与 committed，重试成功。
        fs::write(root.join("g.py"), "g-one").unwrap();
        api.state.lock().unwrap().fail_upload = true;
        assert!(context.sync().is_err());
        dump(&root, "上传失败", &mut out);
        api.state.lock().unwrap().fail_upload = false;
        context.sync().unwrap();
        dump(&root, "失败后重试", &mut out);

        // 显式删除、文件变成二进制、单文件增量、整目录删除。
        context.remove_file("e.py").unwrap();
        fs::write(root.join("g.py"), b"bin\0ary").unwrap();
        context.sync().unwrap();
        dump(&root, "显式删除 + 变二进制", &mut out);

        fs::write(root.join("pkg/p1.py"), "p1-changed").unwrap();
        context.sync_paths(&[root.join("pkg/p1.py")]).unwrap();
        dump(&root, "单文件增量", &mut out);

        fs::remove_dir_all(root.join("pkg")).unwrap();
        context.sync_paths(&[root.join("pkg")]).unwrap();
        dump(&root, "目录删除", &mut out);

        fs::remove_file(root.join("sub/d.py")).unwrap();
        context.sync_paths(&[root.join("sub/d.py")]).unwrap();
        context.observe_file("h.py", "h-staged").unwrap();
        context.sync_paths(&[root.join("c.py")]).unwrap();
        dump(&root, "单文件删除 + 路径同步带暂存", &mut out);
    }
    let golden = include_str!("fixtures/state_golden.txt");
    if golden != out {
        // 便于更新金样本：把实际转储写到临时目录。
        let actual = std::env::temp_dir().join("state_golden_actual.txt");
        fs::write(&actual, &out).unwrap();
        panic!(
            "状态库转储与金样本不一致，实际内容已写入 {}",
            actual.display()
        );
    }
}
