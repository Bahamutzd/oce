//! 移植自 Python `tests/test_cli.py`：通过真实的 `oce-client` 二进制验证命令、输出格式与退出码。

mod common;

use std::path::Path;
use std::process::{Command, Output};

use common::MockServer;
use serde_json::{Value, json};

/// 运行 `oce-client`；清掉会影响结果的环境变量，并把 HOME/缓存目录指向临时目录。
fn run(args: &[&str], envs: &[(&str, &str)], home: &Path) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_oce-client"));
    for name in [
        "OCE_WORKSPACE",
        "OCE_API_URL",
        "OCE_API_KEY",
        "OCE_STATE_PATH",
        "OCE_IGNORE",
        "OCE_UPLOAD_CONCURRENCY",
        "OCE_HTTP_TIMEOUT",
        "CODEX_HOME",
    ] {
        command.env_remove(name);
    }
    command
        .env("HOME", home)
        .env("XDG_CACHE_HOME", home.join("cache"))
        .args(args)
        .envs(envs.iter().copied());
    command.output().expect("run oce-client")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).to_string()
}

fn root_arg(dir: &Path) -> String {
    dir.to_string_lossy().to_string()
}

#[test]
fn status_is_local_and_does_not_require_api_key() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(
        &["--root", &root_arg(dir.path()), "status", "--json"],
        &[("OCE_API_KEY", "")],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(payload["checkpoint_id"], Value::Null);
    assert_eq!(payload["generation"], 0);
    assert_eq!(payload["files"], json!({}));
    // Python 的 json.dumps 默认分隔符：键按字母序，逗号与冒号后带空格。
    assert_eq!(
        stdout(&output).trim_end(),
        "{\"checkpoint_id\": null, \"files\": {}, \"generation\": 0}"
    );
}

#[test]
fn observe_then_status_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let root = root_arg(dir.path());
    let output = run(
        &[
            "--root",
            &root,
            "observe",
            "src/main.py",
            "--content",
            "print(1)",
        ],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert_eq!(stdout(&output), "observed src/main.py\n");
    let output = run(&["--root", &root, "status", "--json"], &[], dir.path());
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    let record = &payload["files"]["src/main.py"];
    assert_eq!(record["source"], "explicit");
    assert_eq!(record["status"], "present");
    assert!(record.get("content").is_none());
    assert_eq!(
        record["blob_name"],
        "69077264fad0c3c3321a9a1c36b0595f6c8c362e1d9529ac6f17431c753edfff"
    );
    assert_eq!(record["size"], 8);

    let output = run(
        &["--root", &root, "remove", "src/main.py", "--json"],
        &[],
        dir.path(),
    );
    assert_eq!(
        stdout(&output).trim_end(),
        "{\"path\": \"src/main.py\", \"status\": \"deleted\"}"
    );
    let output = run(&["--root", &root, "status"], &[], dir.path());
    let text = stdout(&output);
    assert!(text.starts_with("root="), "{text}");
    assert!(
        text.contains("checkpoint=- generation=2 present=0"),
        "{text}"
    );
}

#[test]
fn observe_reads_stdin_and_file_with_universal_newlines() {
    use std::io::Write;
    use std::process::Stdio;
    let dir = tempfile::tempdir().unwrap();
    let root = root_arg(dir.path());
    let file = dir.path().join("input.txt");
    std::fs::write(&file, "a\r\nb\r\n").unwrap();
    let output = run(
        &[
            "--root",
            &root,
            "observe",
            "f.txt",
            "--file",
            &file.to_string_lossy(),
        ],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let status = run(&["--root", &root, "status", "--json"], &[], dir.path());
    let payload: Value = serde_json::from_str(&stdout(&status)).unwrap();
    // Python `read_text` 做通用换行转换：CRLF 变 LF，所以是 4 字节。
    assert_eq!(payload["files"]["f.txt"]["size"], 4);

    let mut child = Command::new(env!("CARGO_BIN_EXE_oce-client"))
        .args(["--root", &root, "observe", "g.txt"])
        .env("HOME", dir.path())
        .env_remove("OCE_WORKSPACE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all("hello\n".as_bytes())
        .unwrap();
    assert!(child.wait_with_output().unwrap().status.success());
    let status = run(&["--root", &root, "status", "--json"], &[], dir.path());
    let payload: Value = serde_json::from_str(&stdout(&status)).unwrap();
    assert_eq!(payload["files"]["g.txt"]["size"], 6);

    let output = run(
        &[
            "--root",
            &root,
            "observe",
            "h.txt",
            "--content",
            "x",
            "--file",
            "y",
        ],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        stderr(&output),
        "oce-client: use either --content or --file, not both\n"
    );
}

#[test]
fn empty_environment_api_key_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(
        &["--root", &root_arg(dir.path()), "sync"],
        &[("OCE_API_KEY", "")],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        stderr(&output),
        "oce-client: OCE API key is required; set OCE_API_KEY\n"
    );
}

#[test]
fn environment_values_are_used() {
    let dir = tempfile::tempdir().unwrap();
    let root = root_arg(dir.path());
    std::fs::write(dir.path().join("a.generated.py"), "x").unwrap();
    std::fs::write(dir.path().join("b.cache"), "x").unwrap();
    std::fs::write(dir.path().join("c.py"), "x").unwrap();
    let server = MockServer::start(|request| match request.path.as_str() {
        "/find-missing" => {
            let body: Value = serde_json::from_str(&request.body).unwrap();
            (
                200,
                json!({"unknown_memory_names": body["mem_object_names"], "nonindexed_blob_names": []})
                    .to_string(),
            )
        }
        "/batch-upload" => {
            let body: Value = serde_json::from_str(&request.body).unwrap();
            let names: Vec<String> = body["blobs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| {
                    oce_client::identity::Sha256BlobIdentity
                        .calculate(b["path"].as_str().unwrap(), b["content"].as_str().unwrap())
                        .unwrap()
                })
                .collect();
            (200, json!({"blob_names": names}).to_string())
        }
        "/agents/blob-status" => (
            200,
            json!({"unknown_blob_names": [], "nonindexed_blob_names": []}).to_string(),
        ),
        "/checkpoint-blobs" => (200, json!({"new_checkpoint_id": "cp-1"}).to_string()),
        "/agents/codebase-retrieval" => (
            200,
            json!({"formatted_retrieval": "The following code sections were retrieved"})
                .to_string(),
        ),
        _ => (404, "{}".to_string()),
    });
    let envs = [
        ("OCE_WORKSPACE", root.as_str()),
        ("OCE_IGNORE", "*.generated.py, *.cache"),
        ("OCE_API_URL", server.url.as_str()),
    ];
    let output = run(&["status", "--json"], &envs, dir.path());
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(payload["generation"], 0);

    let output = run(&["sync", "--json"], &envs, dir.path());
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    // 只有 c.py 参与同步：运行时忽略规则来自环境变量。
    assert_eq!(payload["uploaded_blob_names"].as_array().unwrap().len(), 1);
    assert_eq!(payload["checkpoint_id"], "cp-1");
    assert_eq!(payload["deleted_blobs"], json!([]));
    assert_eq!(
        stdout(&output).trim_end().split(", ").next().unwrap(),
        format!(
            "{{\"added_blobs\": [\"{}\"]",
            payload["added_blobs"][0].as_str().unwrap()
        )
    );

    let output = run(&["sync"], &envs, dir.path());
    assert_eq!(stdout(&output), "synced checkpoint=cp-1 uploaded=0\n");

    let output = run(
        &["retrieve", "how does it work", "--json"],
        &envs,
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(
        payload["formatted_retrieval"],
        "The following code sections were retrieved"
    );
    assert!(payload["elapsed_ms"].is_i64() || payload["elapsed_ms"].is_u64());
    let output = run(&["retrieve", "q"], &envs, dir.path());
    assert_eq!(
        stdout(&output),
        "The following code sections were retrieved\n"
    );
}

#[test]
fn api_errors_use_python_error_format() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("a.py"), "x").unwrap();
    let server = MockServer::start(|_| (401, json!({"detail": "bad key"}).to_string()));
    let output = run(
        &[
            "--root",
            &root_arg(dir.path()),
            "--api-url",
            &server.url,
            "sync",
        ],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        stderr(&output),
        "oce-client: OCE API request failed (401): bad key\n"
    );
}

#[test]
fn new_options_are_accepted_and_validated() {
    let dir = tempfile::tempdir().unwrap();
    let root = root_arg(dir.path());
    let output = run(
        &[
            "--root",
            &root,
            "--upload-concurrency",
            "2",
            "--http-timeout",
            "12.5",
            "status",
        ],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let output = run(
        &["--root", &root, "--http-timeout", "0", "status"],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        stderr(&output),
        "oce-client: HTTP timeout must be greater than 0\n"
    );
    let output = run(
        &["--root", &root, "status"],
        &[("OCE_UPLOAD_CONCURRENCY", "0")],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("upload concurrency must be at least 1"));
}

#[test]
fn mcp_is_not_a_cli_subcommand() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(&["mcp"], &[], dir.path());
    assert_eq!(output.status.code(), Some(2));
}

#[test]
fn version_flag_prints_name_version_and_commit() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(&["--version"], &[], dir.path());
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        stdout(&output),
        format!(
            "oce-client {} (commit {})\n",
            env!("CARGO_PKG_VERSION"),
            oce_client::COMMIT
        )
    );
    // MCP 入口同样支持 --version，格式相同。
    let output = Command::new(env!("CARGO_BIN_EXE_oce-client-mcp"))
        .arg("--version")
        .output()
        .expect("run oce-client-mcp");
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        stdout(&output),
        format!("oce-client-mcp {}\n", oce_client::LONG_VERSION)
    );
}

#[test]
fn commit_is_embedded_at_build_time() {
    let commit = oce_client::COMMIT;
    assert!(!commit.is_empty());
    assert!(commit.chars().count() <= 12, "{commit}");
    assert_eq!(
        oce_client::LONG_VERSION,
        format!("{} (commit {commit})", oce_client::VERSION)
    );
}

#[test]
fn missing_workspace_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nope");
    let output = run(
        &["--root", &missing.to_string_lossy(), "status"],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).starts_with("oce-client: workspace is not a directory: "));
}

#[test]
fn skill_can_be_located_and_installed() {
    let dir = tempfile::tempdir().unwrap();
    let output = run(&["skill", "path", "--json"], &[], dir.path());
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    let source = Path::new(payload["path"].as_str().unwrap());
    assert!(source.join("SKILL.md").is_file());

    let target = dir.path().join("skills").join("oce-client");
    let target_arg = target.to_string_lossy().to_string();
    let output = run(
        &["skill", "install", "--target", &target_arg, "--json"],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let payload: Value = serde_json::from_str(&stdout(&output)).unwrap();
    assert_eq!(payload["status"], "installed");
    assert!(target.join("SKILL.md").is_file());
    assert!(target.join("agents").join("openai.yaml").is_file());

    let output = run(
        &["skill", "install", "--target", &target_arg],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(stderr(&output).contains("pass --force"));
    let output = run(
        &["skill", "install", "--target", &target_arg, "--force"],
        &[],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));

    // 缺省安装目标：$CODEX_HOME/skills/oce-client。
    let codex = dir.path().join("codex-home");
    let output = run(
        &["skill", "install"],
        &[("CODEX_HOME", &codex.to_string_lossy())],
        dir.path(),
    );
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    assert!(codex.join("skills/oce-client/SKILL.md").is_file());
}
