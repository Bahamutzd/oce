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

/// 提交或切换分支后重新取提交号：监视 HEAD、packed-refs 与当前分支的 ref。
/// 只登记确实存在的路径（登记不存在的路径会让 cargo 每次都重跑构建脚本）。
fn watch_git_head() {
    let manifest_dir = std::env::var("CARGO_MANIFEST_DIR").unwrap_or_default();
    // `--git-path` 的输出相对当前目录（即清单目录），worktree 下则是绝对路径。
    let git_path = |name: &str| {
        git(&["rev-parse", "--git-path", name]).map(|path| Path::new(&manifest_dir).join(path))
    };
    for name in ["HEAD", "packed-refs"] {
        if let Some(path) = git_path(name).filter(|path| path.is_file()) {
            println!("cargo:rerun-if-changed={}", path.display());
        }
    }
    let Some(reference) = git(&["symbolic-ref", "-q", "HEAD"]) else {
        return;
    };
    let Some(path) = git_path(&reference) else {
        return;
    };
    // 分支 ref 被 `git gc`/`pack-refs` 打包后没有 loose 文件，下次提交才重新生成，而 HEAD 与 packed-refs 都不变：
    // 这时改为监视它最近的已存在上级目录（cargo 递归比较目录内的修改时间，新建文件或子目录都会触发重跑）。
    // 最多到 `refs` 目录，不再往上（git 目录里的 index、objects 经常变化）。
    let depth = Path::new(&reference).components().count();
    if let Some(existing) = path.ancestors().take(depth).find(|path| path.exists()) {
        println!("cargo:rerun-if-changed={}", existing.display());
    }
}
