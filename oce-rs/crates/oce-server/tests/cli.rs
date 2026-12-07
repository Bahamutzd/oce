use std::process::Command;

fn oce(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_oce"))
        .args(args)
        .output()
        .expect("启动 oce 二进制失败")
}

#[test]
fn version_subcommand_and_flag_print_same_line() {
    let expected = format!("oce {}\n", env!("CARGO_PKG_VERSION"));
    for args in [&["version"][..], &["--version"][..]] {
        let out = oce(args);
        assert!(out.status.success(), "{args:?}");
        assert_eq!(String::from_utf8_lossy(&out.stdout), expected, "{args:?}");
    }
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
