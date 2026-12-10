use std::process::Command;

fn oce(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_oce"))
        .args(args)
        .output()
        .expect("启动 oce 二进制失败")
}

#[test]
fn version_subcommand_and_flag_print_same_line() {
    let expected = format!(
        "oce {} (commit {})\n",
        env!("CARGO_PKG_VERSION"),
        oce_server::COMMIT
    );
    for args in [&["version"][..], &["--version"][..]] {
        let out = oce(args);
        assert!(out.status.success(), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&out.stdout), expected, "{args:?}");
    }
}

#[test]
fn commit_is_embedded_at_build_time() {
    let commit = oce_server::COMMIT;
    assert!(!commit.is_empty());
    assert!(commit.chars().count() <= 12, "{commit}");
}

// argparse 缺子命令时以退出码 2 报错；clap 的用法错误同样是 2。
#[test]
fn missing_subcommand_exits_with_usage_error() {
    assert_eq!(oce(&[]).status.code(), Some(2));
}

#[test]
fn verbose_flag_only_before_subcommand() {
    assert!(oce(&["-vv", "version"]).status.success());
    assert_eq!(oce(&["version", "-v"]).status.code(), Some(2));
}

#[test]
fn init_creates_env_then_refuses_then_force_overwrites() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let data_arg = data.to_str().unwrap();
    let env_path = std::fs::canonicalize(dir.path())
        .unwrap()
        .join("data")
        .join(".env");

    let out = oce(&["init", "--data-dir", data_arg]);
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.starts_with(&format!("Created {}\n", env_path.display())),
        "{stdout}"
    );
    assert!(
        std::fs::read_to_string(&env_path)
            .unwrap()
            .contains("API_KEY")
    );

    std::fs::write(&env_path, "SENTINEL").unwrap();
    let out = oce(&["init", "--data-dir", data_arg]);
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&out.stderr).trim(),
        format!(
            ".env already exists: {} (use --force to overwrite)",
            env_path.display()
        )
    );
    assert_eq!(std::fs::read_to_string(&env_path).unwrap(), "SENTINEL");

    let out = oce(&["init", "--data-dir", data_arg, "--force"]);
    assert!(out.status.success());
    assert_ne!(std::fs::read_to_string(&env_path).unwrap(), "SENTINEL");
}

#[test]
fn serve_with_missing_env_file_exits_1() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("nope.env");
    let out = oce(&[
        "serve",
        "--data-dir",
        dir.path().to_str().unwrap(),
        "--env-file",
        missing.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.starts_with("env file not found: "), "{stderr}");
    assert!(stderr.contains("nope.env"));
}

#[test]
fn serve_accepts_reload_flag_syntax() {
    // 只验证参数解析：--reload 被接受（随后因 env 文件缺失而以 1 退出，而不是用法错误 2）。
    let out = oce(&[
        "serve",
        "--reload",
        "--env-file",
        "/nonexistent/x.env",
        "--port",
        "0",
    ]);
    assert_eq!(out.status.code(), Some(1));
}

#[test]
fn serve_dotenv_syntax_error_does_not_leak_line() {
    let dir = tempfile::tempdir().unwrap();
    let env_file = dir.path().join("bad.env");
    std::fs::write(&env_file, "EMBED_API_KEY=\"sk-leak-me-123\n").unwrap();
    let out = oce(&[
        "serve",
        "--data-dir",
        dir.path().to_str().unwrap(),
        "--env-file",
        env_file.to_str().unwrap(),
    ]);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.contains("sk-leak-me"), "{stderr}");
    assert!(stderr.contains("bad.env"), "{stderr}");
}
