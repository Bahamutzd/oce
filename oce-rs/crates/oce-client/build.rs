// 构建时取提交号，以 `OCE_BUILD_COMMIT` 传给代码（`--version` 与服务端 `/version` 用）。
// 服务端（`oce-server/build.rs`）用 `include!` 复用本文件，取提交号的逻辑只此一份。
//
// 优先级：环境变量 `OCE_GIT_COMMIT`（docker 构建经 build-arg 传入）→ `GITHUB_SHA`（GitHub Actions）
// → `git rev-parse HEAD`（源码在 git 仓库里时）→ `unknown`；截取前 12 位。任何一步失败都不让构建失败。

use std::path::Path;
use std::process::Command;

const COMMIT_ENV: [&str; 2] = ["OCE_GIT_COMMIT", "GITHUB_SHA"];

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    for name in COMMIT_ENV {
        println!("cargo:rerun-if-env-changed={name}");
    }
    let commit = COMMIT_ENV
        .iter()
        .filter_map(|name| std::env::var(name).ok())
        .map(|value| value.trim().to_string())
        .find(|value| !value.is_empty())
        .or_else(|| {
            let head = git(&["rev-parse", "HEAD"])?;
            watch_git_head();
            Some(head)
        })
        .unwrap_or_else(|| "unknown".to_string());
    let short: String = commit.chars().take(12).collect();
    println!("cargo:rustc-env=OCE_BUILD_COMMIT={short}");
}

/// 运行 git，成功且输出非空时返回去掉首尾空白的输出。
fn git(args: &[&str]) -> Option<String> {
    let output = Command::new("git").args(args).output().ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8(output.stdout).ok()?.trim().to_string();
    (!text.is_empty()).then_some(text)
}

/// 提交或切换分支后重新取提交号：监视 HEAD、当前分支的 ref 文件与 packed-refs。
/// 只登记确实存在的文件（登记不存在的文件会让 cargo 每次都重跑构建脚本）。
fn watch_git_head() {
    let mut names = vec!["HEAD".to_string(), "packed-refs".to_string()];
    names.extend(git(&["symbolic-ref", "-q", "HEAD"]));
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default();
    for name in names {
        // `--git-path` 的输出相对当前目录（即清单目录），worktree 下则是绝对路径。
        let Some(path) = git(&["rev-parse", "--git-path", &name]) else {
            continue;
        };
        let path = Path::new(&manifest_dir).join(path);
        if path.is_file() {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
}
