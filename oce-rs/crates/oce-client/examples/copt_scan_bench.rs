//! copt-scan 微基准：只读地对一个目录做「构建规则匹配器 + 扫描判定 + 读取 + 哈希」，
//! 用计数分配器报告匹配器常驻堆、扫描后堆与峰值堆。不连服务端、不写状态库。
//!
//! 用法：`cargo run --release --example copt_scan_bench -- <目录> [重复次数] [预热判定]`
//! 第三个参数为 `warm` 时，构建后对全部扫描到的路径（文件+目录身份）再判定一遍，使各规则层的正则全部编译，
//! 以观察「规则层编译后」的常驻堆。

use std::path::Path;
use std::time::Instant;

use oce_client::filesystem::LocalFileSource;
use oce_client::identity::Sha256BlobIdentity;
use oce_client::ignore::LayeredIgnoreMatcher;

/// 工作区禁止 unsafe，无法装计数分配器：用「malloc_trim 后的 VmRSS 差」近似常驻堆。
fn settled_rss_kb() -> u64 {
    oce_alloc::trim_now();
    status_kb("VmRSS:")
}

fn status_kb(key: &str) -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    status
        .lines()
        .find(|l| l.starts_with(key))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn main() {
    let mut args = std::env::args().skip(1);
    let root = args
        .next()
        .expect("用法: copt_scan_bench <目录> [重复次数] [warm]");
    let repeat: usize = args.next().and_then(|v| v.parse().ok()).unwrap_or(1);
    let warm = args.next().as_deref() == Some("warm");
    let root = Path::new(&root);
    for round in 0..repeat {
        // 先用一次性的匹配器取得路径清单，使「匹配器常驻」的度量不混入清单本身。
        let paths: Vec<String> = {
            let pre = LayeredIgnoreMatcher::new(root, &[]);
            LocalFileSource::new()
                .iter_files(root, &pre)
                .into_iter()
                .map(|f| f.relative)
                .collect()
        };
        let rss0 = settled_rss_kb();
        let t0 = Instant::now();
        let matcher = LayeredIgnoreMatcher::new(root, &[]);
        let t_build = t0.elapsed();
        let rss_built = settled_rss_kb().saturating_sub(rss0);
        if warm {
            // 文件与目录身份各判一遍，使所有规则层的正则都被编译。
            for path in &paths {
                let _ = matcher.ignores(path, false);
                let _ = matcher.ignores(path, true);
            }
        }
        let rss_warm = settled_rss_kb().saturating_sub(rss0);

        let source = LocalFileSource::new();
        let t1 = Instant::now();
        let files = source.iter_files(root, &matcher);
        let t_scan = t1.elapsed();
        let t_judge = Instant::now();
        for path in &paths {
            let _ = matcher.ignores(path, false);
        }
        let t_judge = t_judge.elapsed();

        let t2 = Instant::now();
        let mut bytes = 0u64;
        let mut acc = 0u8;
        let mut failed = 0;
        for file in &files {
            match source.read_bytes_hint(&file.path, file.size) {
                Ok(data) => {
                    bytes += data.len() as u64;
                    let d = Sha256BlobIdentity
                        .calculate_bytes(&file.relative, &data)
                        .unwrap();
                    acc ^= d.as_bytes()[0];
                }
                Err(_) => failed += 1,
            }
        }
        let t_read = t2.elapsed();
        println!(
            "round={round} files={} failed={failed} bytes={bytes} acc={acc} build={:.1}ms scan={:.1}ms judge={:.1}ms read+hash={:.1}ms | rss_delta(trim后) matcher build={rss_built}KB warm={rss_warm}KB hwm={}KB",
            files.len(),
            t_build.as_secs_f64() * 1e3,
            t_scan.as_secs_f64() * 1e3,
            t_judge.as_secs_f64() * 1e3,
            t_read.as_secs_f64() * 1e3,
            status_kb("VmHWM:"),
        );
        drop(matcher);
    }
}
