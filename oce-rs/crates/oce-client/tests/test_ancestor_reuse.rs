//! 子目录复用祖先索引（`OCE_MCP_REUSE_ANCESTOR`，默认开）：传入的目录 X 位于本客户端已建索引的工作区根 R 之下时，
//! 不为 X 新建索引，而在服务端建一条只含 `rel(X)/` 下 blob 的子集链，检索用子集链；返回给 AI 的 `workspace_folder`
//! 是 X、结果路径去掉 `rel(X)/` 前缀，与单独为 X 建索引时逐字相同。
//!
//! 用本地 HTTP mock（多条 checkpoint 链、检索结果按服务端的格式列出全部成员的路径与正文）+ 真实运行时验证：
//! - 子目录复用祖先：不上传、不查缺失，检索请求只带子集链；结果只含该前缀的文件，且与单独建索引时逐字相同；
//! - 祖先推进后子集链按差集跟进，子目录外的变化不产生请求；
//! - 新进程里祖先只有状态库时核对后激活复用（X 以前单独建过的状态库保留但不再使用）；
//! - 祖先不可用（服务端链被清理、从未同步完、状态库记录的根不一致、被祖先的忽略规则排除）时照原样单独建索引；
//!   祖先恢复后改用祖先并停掉 X 单独的索引；
//! - 开关关闭时与此前逐位一致（请求序列与只有 X 时完全相同）；
//! - Windows 风格路径的规范化、结果文本路径行的改写（纯函数）。

mod common;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use clap::Parser;
use common::{MockServer, RecordedRequest};
use oce_client::identity::Sha256BlobIdentity;
use oce_client::ignore::LayeredIgnoreMatcher;
use oce_client::indexer::{
    IgnoreMatcher, IndexerBackend, MatcherFactory, RetrievalPayload, WaitStatus, WatchControl,
    WatchFactory, resolve_path,
};
use oce_client::mcp_server::{
    BackendFactory, McpArgs, OceMcpServer, ServerOptions, create_server, overrides_from_args,
    path_key, relative_prefix, serve_transport, server_options, state_file_name, state_path,
    strip_subset_paths,
};
use oce_client::runtime::{ClientRuntime, ClientSettings, InitialSync, McpConfiguration};
use oce_client::watcher::ChangeCallback;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

// ---------------------------------------------------------------------------------------------
// mock 服务端：blob 表 + 多条 checkpoint 链
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct Backend {
    /// blob 名 → (路径, 正文)。
    blobs: BTreeMap<String, (String, String)>,
    /// 链 ID → (版本, 成员)。
    chains: BTreeMap<String, (u64, BTreeSet<String>)>,
    /// 按初始成员计的建链次数（同样内容再次建链得到新 ID，与真实服务端每次建链都是新链一致）。
    creations: BTreeMap<String, u32>,
    /// 下一次推进已有链时照常提交、却回 500（模拟服务端已提交但响应丢失 / 结果不确定）。
    fail_next_advance: bool,
}

impl Backend {
    fn members(&self, token: &str) -> Option<&BTreeSet<String>> {
        let id = token.split(':').next()?;
        self.chains.get(id).map(|(_, members)| members)
    }
}

struct Server {
    mock: MockServer,
    backend: Arc<Mutex<Backend>>,
}

fn names(value: &Value) -> Vec<String> {
    value
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

fn handle(backend: &Mutex<Backend>, request: &RecordedRequest) -> (u16, String) {
    let body: Value = serde_json::from_str(&request.body).unwrap_or(Value::Null);
    let mut state = backend.lock().unwrap();
    let lost = || {
        (
            404,
            json!({"detail": "checkpoint chain not found (server state lost)"}).to_string(),
        )
    };
    match request.path.as_str() {
        "/find-missing" => {
            let unknown: Vec<String> = names(&body["mem_object_names"])
                .into_iter()
                .filter(|name| !state.blobs.contains_key(name))
                .collect();
            (
                200,
                json!({"unknown_memory_names": unknown, "nonindexed_blob_names": []}).to_string(),
            )
        }
        "/batch-upload" => {
            let mut uploaded = Vec::new();
            for blob in body["blobs"].as_array().unwrap() {
                let path = blob["path"].as_str().unwrap();
                let content = blob["content"].as_str().unwrap();
                let name = Sha256BlobIdentity.calculate(path, content).unwrap();
                state
                    .blobs
                    .insert(name.clone(), (path.to_string(), content.to_string()));
                uploaded.push(name);
            }
            (200, json!({"blob_names": uploaded}).to_string())
        }
        "/agents/blob-status" => {
            let unknown: Vec<String> = names(&body["blobs"]["added_blobs"])
                .into_iter()
                .filter(|name| !state.blobs.contains_key(name))
                .collect();
            let token = body["blobs"]["checkpoint_id"].as_str().unwrap_or("");
            let not_found = !token.is_empty() && state.members(token).is_none();
            (
                200,
                json!({
                    "unknown_blob_names": unknown,
                    "nonindexed_blob_names": [],
                    "checkpoint_not_found": not_found,
                })
                .to_string(),
            )
        }
        "/checkpoint-blobs" => {
            let token = body["blobs"]["checkpoint_id"].as_str().unwrap_or("");
            let added = names(&body["blobs"]["added_blobs"]);
            let deleted: BTreeSet<String> =
                names(&body["blobs"]["deleted_blobs"]).into_iter().collect();
            if token.is_empty() {
                let members: BTreeSet<String> = added
                    .into_iter()
                    .filter(|name| !deleted.contains(name))
                    .collect();
                // 链 ID 由初始成员与第几次建这样的链决定：不同 mock 实例里同样的操作序列得到同样的 ID，
                // 便于逐字比较请求序列；同样内容再次建链（重建）得到新 ID。
                let joined: Vec<&str> = members.iter().map(String::as_str).collect();
                let digest = hex::encode(Sha256::digest(joined.join("\n").as_bytes()));
                let digest = digest[..12].to_string();
                let count = state.creations.entry(digest.clone()).or_insert(0);
                *count += 1;
                let id = if *count == 1 {
                    format!("c{digest}")
                } else {
                    format!("c{digest}-{count}")
                };
                state.chains.insert(id.clone(), (1, members));
                (
                    200,
                    json!({"new_checkpoint_id": format!("{id}:1")}).to_string(),
                )
            } else {
                let id = token.split(':').next().unwrap_or_default().to_string();
                let Some((version, members)) = state.chains.get_mut(&id) else {
                    return lost();
                };
                members.extend(added);
                members.retain(|name| !deleted.contains(name));
                *version += 1;
                let next = format!("{id}:{version}");
                if std::mem::take(&mut state.fail_next_advance) {
                    return (500, json!({"detail": "upstream timeout"}).to_string());
                }
                (200, json!({"new_checkpoint_id": next}).to_string())
            }
        }
        "/agents/codebase-retrieval" => {
            let token = body["blobs"]["checkpoint_id"].as_str().unwrap_or("");
            let members: BTreeSet<String> = if token.is_empty() {
                names(&body["blobs"]["added_blobs"]).into_iter().collect()
            } else {
                match state.members(token) {
                    Some(members) => members.clone(),
                    None => return lost(),
                }
            };
            let mut hits: Vec<&(String, String)> = members
                .iter()
                .filter_map(|name| state.blobs.get(name))
                .collect();
            hits.sort();
            (
                200,
                json!({"formatted_retrieval": format_hits(&hits)}).to_string(),
            )
        }
        _ => (404, "{}".to_string()),
    }
}

/// 与服务端 `format_retrieval` 相同的结构：标题行，每个片段 `Path:`、`Lines:`、带行号的正文，片段之间空一行。
fn format_hits(hits: &[&(String, String)]) -> String {
    const HEADER: &str = "The following code sections were retrieved:";
    if hits.is_empty() {
        return HEADER.to_string();
    }
    let sections: Vec<String> = hits
        .iter()
        .map(|(path, content)| {
            let body: Vec<String> = content
                .lines()
                .enumerate()
                .map(|(offset, line)| format!("{:>6}\t{}", offset + 1, line))
                .collect();
            format!(
                "Path: {path}\nLines: 1-{}\n{}",
                content.lines().count().max(1),
                body.join("\n")
            )
        })
        .collect();
    format!("{HEADER}\n{}", sections.join("\n\n"))
}

impl Server {
    fn start() -> Self {
        let backend: Arc<Mutex<Backend>> = Arc::default();
        let shared = Arc::clone(&backend);
        let mock = MockServer::start(move |request| handle(&shared, request));
        Self { mock, backend }
    }

    fn mark(&self) -> usize {
        self.mock.recorded().len()
    }

    fn since(&self, mark: usize) -> Vec<RecordedRequest> {
        self.mock.recorded()[mark..].to_vec()
    }

    /// 模拟服务端清理掉一条链（blob 仍在）。
    fn drop_chain(&self, token: &str) {
        let id = token.split(':').next().unwrap();
        assert!(self.backend.lock().unwrap().chains.remove(id).is_some());
    }

    /// 下一次推进已有链：服务端照常提交，但给客户端回 500。
    fn fail_next_advance(&self) {
        self.backend.lock().unwrap().fail_next_advance = true;
    }

    /// 成员恰好是 `members` 的链（找不到时 panic）。
    fn chain_with(&self, members: &[String]) -> String {
        let wanted: BTreeSet<String> = members.iter().cloned().collect();
        let backend = self.backend.lock().unwrap();
        backend
            .chains
            .iter()
            .find(|(_, (_, chain))| *chain == wanted)
            .map(|(id, (version, _))| format!("{id}:{version}"))
            .expect("没有这样的链")
    }
}

fn endpoints(requests: &[RecordedRequest]) -> Vec<&str> {
    requests.iter().map(|r| r.path.as_str()).collect()
}

fn body(request: &RecordedRequest) -> Value {
    serde_json::from_str(&request.body).unwrap()
}

fn blob(path: &str, content: &str) -> String {
    Sha256BlobIdentity.calculate(path, content).unwrap()
}

fn sorted(mut items: Vec<String>) -> Vec<String> {
    items.sort();
    items
}

// ---------------------------------------------------------------------------------------------
// 工作区与 MCP server
// ---------------------------------------------------------------------------------------------

struct NoWatch;

impl WatchControl for NoWatch {
    fn stop(&self) {}
    fn join(&mut self, _timeout: Option<Duration>) {}
}

/// 真实运行时与忽略规则；不起文件监听（变更由测试经 `notify_changes` 通知，时序确定）。
fn factory() -> BackendFactory {
    Arc::new(|settings: &ClientSettings| IndexerBackend {
        runtime: Box::new(ClientRuntime::new(settings.clone())),
        watch_factory: Arc::new(|_: &Path, _: ChangeCallback, _: u64| {
            Ok(Box::new(NoWatch) as Box<dyn WatchControl>)
        }) as WatchFactory,
        matcher_factory: Arc::new(|root: &Path, patterns: &[String]| {
            Arc::new(LayeredIgnoreMatcher::new(root, patterns)) as Arc<dyn IgnoreMatcher>
        }) as MatcherFactory,
    })
}

struct Fixture {
    _tmp: tempfile::TempDir,
    /// 按需索引的范围根。
    work: PathBuf,
    /// 祖先 R（含多个项目）。
    web: PathBuf,
    /// 子目录 X。
    dtp: PathBuf,
    states: PathBuf,
}

fn fixture() -> Fixture {
    let tmp = tempfile::tempdir().unwrap();
    let work = resolve_path(&tmp.path().join("work"));
    let web = work.join("web");
    let dtp = web.join("dtp_web");
    fs::create_dir_all(dtp.join("src")).unwrap();
    fs::create_dir_all(web.join("other")).unwrap();
    fs::write(web.join("README.md"), "top").unwrap();
    fs::write(dtp.join("src/x.js"), "x1").unwrap();
    fs::write(dtp.join("src/y.js"), "y1").unwrap();
    fs::write(web.join("other/z.js"), "z1").unwrap();
    let states = tmp.path().join("states");
    Fixture {
        _tmp: tmp,
        work,
        web,
        dtp,
        states,
    }
}

fn settings(server: &Server, fx: &Fixture) -> ClientSettings {
    ClientSettings {
        root: fx.work.clone(),
        api_url: server.mock.url.clone(),
        api_key: "k".to_string(),
        state_path: None,
        runtime_patterns: Vec::new(),
        upload_concurrency: 1,
        http_timeout: Duration::from_secs(30),
    }
}

fn options(fx: &Fixture, reuse: bool) -> ServerOptions {
    ServerOptions {
        workspace_roots: Some(Vec::new()),
        ondemand_roots: vec![fx.work.clone()],
        ondemand_state_dir: Some(fx.states.clone()),
        initial_sync: InitialSync::Off,
        ready_timeout: Duration::from_secs(20),
        reuse_ancestor: reuse,
        ..ServerOptions::default()
    }
}

fn mcp(server: &Server, fx: &Fixture, reuse: bool) -> OceMcpServer {
    create_server(&settings(server, fx), options(fx, reuse), factory()).unwrap()
}

fn ask(mcp: &OceMcpServer, folder: &Path) -> RetrievalPayload {
    let payload = mcp
        .codebase_retrieval("find", Some(folder.to_str().unwrap()))
        .unwrap();
    assert_eq!(payload.status, "ready", "{payload:?}");
    payload
}

fn paths_of(payload: &RetrievalPayload) -> Vec<String> {
    paths_in(payload.formatted_retrieval.as_deref().unwrap_or_default())
}

fn paths_in(text: &str) -> Vec<String> {
    text.lines()
        .filter_map(|line| line.strip_prefix("Path: "))
        .map(str::to_string)
        .collect()
}

/// 关闭复用、只有 `relative`（相对 work 的目录，内容与 [`fixture`] 相同）时单独建索引的检索结果文本。
fn standalone_text(relative: &Path) -> Option<String> {
    let server = Server::start();
    let fx = fixture();
    let mcp = mcp(&server, &fx, false);
    let payload = ask(&mcp, &fx.work.join(relative));
    mcp.shutdown();
    payload.formatted_retrieval
}

fn roots(mcp: &OceMcpServer) -> Vec<PathBuf> {
    let mut roots: Vec<PathBuf> = mcp
        .ondemand_indexers()
        .iter()
        .map(|indexer| indexer.root().to_path_buf())
        .collect();
    roots.sort();
    roots
}

/// 等后台淘汰（停止旧索引器）全部完成。
fn settle(mcp: &OceMcpServer) {
    let started = Instant::now();
    while mcp.stopping_count() > 0 {
        assert!(started.elapsed() < Duration::from_secs(10), "淘汰没有完成");
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn read_meta(state: &Path, key: &str) -> Option<String> {
    let conn = rusqlite::Connection::open(state).unwrap();
    conn.query_row("SELECT value FROM meta WHERE key = ?", [key], |row| {
        row.get::<_, String>(0)
    })
    .ok()
}

fn write_meta(state: &Path, key: &str, value: Option<&str>) {
    let conn = rusqlite::Connection::open(state).unwrap();
    match value {
        Some(value) => conn
            .execute(
                "INSERT INTO meta(key, value) VALUES (?1, ?2) \
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                [key, value],
            )
            .unwrap(),
        None => conn
            .execute("DELETE FROM meta WHERE key = ?", [key])
            .unwrap(),
    };
}

/// 在一个独立的 MCP 实例里给 R 建好索引后关闭（相当于之前某次会话），返回 R 的状态库与 checkpoint。
fn index_ancestor_once(server: &Server, fx: &Fixture) -> (PathBuf, String) {
    let first = mcp(server, fx, true);
    assert_eq!(paths_of(&ask(&first, &fx.web)).len(), 4);
    first.shutdown();
    let state = state_path(&fx.states, &fx.web);
    let checkpoint = read_meta(&state, "checkpoint_id").expect("R 已同步");
    (state, checkpoint)
}

/// 单独为 X 建索引时 X 下文件的路径形式（复用祖先时返回的也是这个形式）。
fn dtp_paths() -> Vec<String> {
    vec!["src/x.js".to_string(), "src/y.js".to_string()]
}

// ---------------------------------------------------------------------------------------------
// 子目录复用祖先
// ---------------------------------------------------------------------------------------------

#[test]
fn subdirectory_reuses_active_ancestor_without_uploading() {
    let server = Server::start();
    let fx = fixture();
    let mcp = mcp(&server, &fx, true);
    let whole = ask(&mcp, &fx.web);
    assert_eq!(paths_of(&whole).len(), 4);
    let ancestor_checkpoint = read_meta(&state_path(&fx.states, &fx.web), "checkpoint_id").unwrap();

    let mark = server.mark();
    let sub = ask(&mcp, &fx.dtp);
    // 返回给 AI 的形式与单独为 X 建索引时相同：`workspace_folder` 是 X，路径相对 X。
    assert_eq!(paths_of(&sub), dtp_paths());
    assert_eq!(sub.workspace_folder, fx.dtp.display().to_string());
    assert_eq!(
        sub.formatted_retrieval,
        standalone_text(fx.dtp.strip_prefix(&fx.work).unwrap())
    );
    let requests = server.since(mark);
    assert_eq!(
        endpoints(&requests),
        [
            "/agents/blob-status",
            "/checkpoint-blobs",
            "/agents/codebase-retrieval"
        ]
    );
    // 建子集链前确认祖先的链仍在（空名单）。
    let probe = body(&requests[0]);
    assert_eq!(
        probe["blobs"]["checkpoint_id"],
        ancestor_checkpoint.as_str()
    );
    assert_eq!(probe["blobs"]["added_blobs"], json!([]));
    // 新建的子集链只含该前缀下的 blob（名字按相对 R 的路径计算，服务端已有，不触发嵌入）。
    let members = sorted(vec![
        blob("dtp_web/src/x.js", "x1"),
        blob("dtp_web/src/y.js", "y1"),
    ]);
    let create = body(&requests[1]);
    assert_eq!(create["blobs"]["checkpoint_id"], "");
    assert_eq!(create["blobs"]["added_blobs"], json!(members));
    assert_eq!(create["blobs"]["deleted_blobs"], json!([]));
    // 检索只带子集链，不带名单。
    let subset_token = server.chain_with(&members);
    let retrieval = body(&requests[2]);
    assert_eq!(retrieval["blobs"]["checkpoint_id"], subset_token.as_str());
    assert_eq!(retrieval["blobs"]["added_blobs"], json!([]));

    // 再问一次：只有一个检索请求，子集链不变。
    let mark = server.mark();
    assert_eq!(paths_of(&ask(&mcp, &fx.dtp)), dtp_paths());
    let requests = server.since(mark);
    assert_eq!(endpoints(&requests), ["/agents/codebase-retrieval"]);
    assert_eq!(
        body(&requests[0])["blobs"]["checkpoint_id"],
        subset_token.as_str()
    );

    // 没有为 X 建索引器，也没有 X 的状态库；更深的子目录同样复用 R。
    assert_eq!(roots(&mcp), vec![fx.web.clone()]);
    assert!(!state_path(&fx.states, &fx.dtp).exists());
    let deep = ask(&mcp, &fx.dtp.join("src"));
    assert_eq!(paths_of(&deep), ["x.js", "y.js"]);
    assert_eq!(
        deep.workspace_folder,
        fx.dtp.join("src").display().to_string()
    );
    assert_eq!(roots(&mcp), vec![fx.web.clone()]);
    let indexer = mcp.ondemand_indexers()[0].clone();
    assert_eq!(indexer.subset_chain_count(), 2);
    assert!(
        server
            .since(mark)
            .iter()
            .all(|r| r.path != "/batch-upload" && r.path != "/find-missing")
    );
    mcp.shutdown();
}

#[test]
fn ancestor_advance_updates_subset_chain_by_difference() {
    let server = Server::start();
    let fx = fixture();
    let mcp = mcp(&server, &fx, true);
    ask(&mcp, &fx.web);
    ask(&mcp, &fx.dtp);
    let indexer = mcp.ondemand_indexers()[0].clone();
    let subset_token = || {
        indexer
            .subset_chain("dtp_web")
            .and_then(|chain| chain.checkpoint_id().map(str::to_string))
            .unwrap()
    };
    let notify = |paths: &[PathBuf]| {
        let changed: HashSet<PathBuf> = paths.iter().cloned().collect();
        indexer.notify_changes(changed);
        assert_eq!(
            indexer
                .wait_until_ready(Some(Duration::from_secs(20)))
                .unwrap(),
            WaitStatus::Ready
        );
    };

    // 子目录内外都有变化：R 推进后，子集链按差集推进一次。
    let before = subset_token();
    let (x, new, z) = (
        fx.dtp.join("src/x.js"),
        fx.dtp.join("src/new.js"),
        fx.web.join("other/z.js"),
    );
    fs::write(&x, "x2").unwrap();
    fs::write(&new, "n1").unwrap();
    fs::write(&z, "z2").unwrap();
    notify(&[x.clone(), new.clone(), z.clone()]);
    let mark = server.mark();
    let sub = ask(&mcp, &fx.dtp);
    assert_eq!(paths_of(&sub), ["src/new.js", "src/x.js", "src/y.js"]);
    let requests = server.since(mark);
    assert_eq!(
        endpoints(&requests),
        ["/checkpoint-blobs", "/agents/codebase-retrieval"]
    );
    let advance = body(&requests[0]);
    assert_eq!(advance["blobs"]["checkpoint_id"], before.as_str());
    assert_eq!(
        advance["blobs"]["added_blobs"],
        json!(sorted(vec![
            blob("dtp_web/src/new.js", "n1"),
            blob("dtp_web/src/x.js", "x2")
        ]))
    );
    assert_eq!(
        advance["blobs"]["deleted_blobs"],
        json!([blob("dtp_web/src/x.js", "x1")])
    );
    let after = subset_token();
    assert_ne!(after, before);
    assert_eq!(body(&requests[1])["blobs"]["checkpoint_id"], after.as_str());

    // 只改子目录外的文件：R 推进了，子集链不变，不发 checkpoint 请求。
    fs::write(&z, "z3").unwrap();
    notify(std::slice::from_ref(&z));
    let mark = server.mark();
    ask(&mcp, &fx.dtp);
    let requests = server.since(mark);
    assert_eq!(endpoints(&requests), ["/agents/codebase-retrieval"]);
    assert_eq!(body(&requests[0])["blobs"]["checkpoint_id"], after.as_str());

    // 删除子目录里的文件：子集链只删不增。
    let y = fx.dtp.join("src/y.js");
    fs::remove_file(&y).unwrap();
    notify(&[y]);
    let mark = server.mark();
    let sub = ask(&mcp, &fx.dtp);
    assert_eq!(paths_of(&sub), ["src/new.js", "src/x.js"]);
    let requests = server.since(mark);
    assert_eq!(
        endpoints(&requests),
        ["/checkpoint-blobs", "/agents/codebase-retrieval"]
    );
    let advance = body(&requests[0]);
    assert_eq!(advance["blobs"]["added_blobs"], json!([]));
    assert_eq!(
        advance["blobs"]["deleted_blobs"],
        json!([blob("dtp_web/src/y.js", "y1")])
    );
    // 整个 R 的检索不受影响。
    assert_eq!(paths_of(&ask(&mcp, &fx.web)).len(), 4);
    mcp.shutdown();
}

#[test]
fn subset_chain_lost_on_server_is_rebuilt_once() {
    let server = Server::start();
    let fx = fixture();
    let mcp = mcp(&server, &fx, true);
    ask(&mcp, &fx.web);
    ask(&mcp, &fx.dtp);
    let indexer = mcp.ondemand_indexers()[0].clone();
    let lost = indexer
        .subset_chain("dtp_web")
        .and_then(|chain| chain.checkpoint_id().map(str::to_string))
        .unwrap();
    server.drop_chain(&lost);
    let mark = server.mark();
    assert_eq!(paths_of(&ask(&mcp, &fx.dtp)), dtp_paths());
    // 404 → 确认祖先的链还在 → 重建子集链 → 再检索。
    assert_eq!(
        endpoints(&server.since(mark)),
        [
            "/agents/codebase-retrieval",
            "/agents/blob-status",
            "/checkpoint-blobs",
            "/agents/codebase-retrieval"
        ]
    );

    // 祖先自己的链也没了（服务端清理）：先按原有逻辑重建祖先（blob 仍在，不重新上传），再重建子集链。
    let ancestor = read_meta(&state_path(&fx.states, &fx.web), "checkpoint_id").unwrap();
    let subset = indexer
        .subset_chain("dtp_web")
        .and_then(|chain| chain.checkpoint_id().map(str::to_string))
        .unwrap();
    server.drop_chain(&ancestor);
    server.drop_chain(&subset);
    let mark = server.mark();
    assert_eq!(paths_of(&ask(&mcp, &fx.dtp)), dtp_paths());
    let requests = server.since(mark);
    assert!(requests.iter().all(|r| r.path != "/batch-upload"));
    let rebuilt = read_meta(&state_path(&fx.states, &fx.web), "checkpoint_id").unwrap();
    assert_ne!(rebuilt, ancestor);
    assert_eq!(
        requests
            .last()
            .map(|r| body(r)["blobs"]["checkpoint_id"].clone()),
        Some(json!(server.chain_with(&sorted(vec![
            blob("dtp_web/src/x.js", "x1"),
            blob("dtp_web/src/y.js", "y1"),
        ]))))
    );
    mcp.shutdown();
}

/// 推进子集链的请求服务端已提交、客户端却收到错误（结果不确定）：本地子集失效，下次按完整名单新建链。
/// 不失效的话，祖先回到推进前的名单时差集为空，客户端继续用旧 token，服务端却按已推进的成员检索。
#[test]
fn uncertain_subset_advance_invalidates_local_subset() {
    let server = Server::start();
    let fx = fixture();
    let mcp = mcp(&server, &fx, true);
    ask(&mcp, &fx.web);
    ask(&mcp, &fx.dtp);
    let indexer = mcp.ondemand_indexers()[0].clone();
    let subset_token = || {
        indexer
            .subset_chain("dtp_web")
            .and_then(|chain| chain.checkpoint_id().map(str::to_string))
    };
    let first = subset_token().expect("子集链已建");
    let notify = |paths: &[PathBuf]| {
        let changed: HashSet<PathBuf> = paths.iter().cloned().collect();
        indexer.notify_changes(changed);
        assert_eq!(
            indexer
                .wait_until_ready(Some(Duration::from_secs(20)))
                .unwrap(),
            WaitStatus::Ready
        );
    };

    // 子目录里的文件变了：推进子集链时服务端已提交（x1 → x2），客户端收到 500。
    let x = fx.dtp.join("src/x.js");
    fs::write(&x, "x2").unwrap();
    notify(std::slice::from_ref(&x));
    server.fail_next_advance();
    let mark = server.mark();
    let failed = mcp
        .codebase_retrieval("find", Some(fx.dtp.to_str().unwrap()))
        .unwrap();
    assert_ne!(failed.status, "ready", "{failed:?}");
    let requests = server.since(mark);
    assert_eq!(endpoints(&requests), ["/checkpoint-blobs"]);
    assert_eq!(body(&requests[0])["blobs"]["checkpoint_id"], first.as_str());
    assert_eq!(subset_token(), None, "结果不确定时本地子集失效");

    // 祖先回到推进前的名单：按完整名单新建子集链，而不是继续用旧 token（服务端那条链已是 x2）。
    fs::write(&x, "x1").unwrap();
    notify(std::slice::from_ref(&x));
    let mark = server.mark();
    let sub = ask(&mcp, &fx.dtp);
    assert_eq!(paths_of(&sub), dtp_paths());
    let text = sub.formatted_retrieval.clone().unwrap_or_default();
    assert!(text.contains("\tx1") && !text.contains("\tx2"), "{text}");
    let requests = server.since(mark);
    assert_eq!(
        endpoints(&requests),
        [
            "/agents/blob-status",
            "/checkpoint-blobs",
            "/agents/codebase-retrieval"
        ]
    );
    let members = sorted(vec![
        blob("dtp_web/src/x.js", "x1"),
        blob("dtp_web/src/y.js", "y1"),
    ]);
    let create = body(&requests[1]);
    assert_eq!(create["blobs"]["checkpoint_id"], "");
    assert_eq!(create["blobs"]["added_blobs"], json!(members));
    let rebuilt = subset_token().expect("已重建");
    assert_ne!(rebuilt, first);
    assert_eq!(
        body(&requests[2])["blobs"]["checkpoint_id"],
        rebuilt.as_str()
    );
    mcp.shutdown();
}

/// 经 MCP 协议（异步入口、读读并发）依次发出工具调用，返回每次的 structuredContent。
async fn call_over_stdio(mcp: OceMcpServer, folders: &[PathBuf]) -> Vec<Value> {
    let (client_io, server_io) = tokio::io::duplex(1 << 20);
    let handle = tokio::spawn(serve_transport(mcp, server_io));
    let (read_half, mut write_half) = tokio::io::split(client_io);
    let mut lines = BufReader::new(read_half).lines();
    let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
        "protocolVersion":"2025-03-26","capabilities":{},
        "clientInfo":{"name":"t","version":"1"}}});
    let initialized = json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}});
    write_half
        .write_all(format!("{init}\n{initialized}\n").as_bytes())
        .await
        .unwrap();
    let mut results = Vec::new();
    let mut next_id = 1;
    for folder in std::iter::once(None).chain(folders.iter().map(Some)) {
        if let Some(folder) = folder {
            next_id += 1;
            let call = json!({"jsonrpc":"2.0","id":next_id,"method":"tools/call",
                "params":{"name":"codebase-retrieval","arguments":{
                    "information_request":"find","workspace_folder":folder.to_str().unwrap()}}});
            write_half
                .write_all(format!("{call}\n").as_bytes())
                .await
                .unwrap();
        }
        loop {
            let line = tokio::time::timeout(Duration::from_secs(30), lines.next_line())
                .await
                .expect("等待响应超时")
                .unwrap()
                .expect("server 提前关闭");
            let value: Value = serde_json::from_str(&line).unwrap();
            if value.get("id").and_then(Value::as_i64) != Some(next_id) {
                continue;
            }
            if folder.is_some() {
                results.push(value["result"]["structuredContent"].clone());
            }
            break;
        }
    }
    drop(write_half);
    drop(lines);
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("server 未在 EOF 后退出")
        .unwrap()
        .unwrap();
    results
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_ancestor_is_verified_and_reused_after_restart() {
    let server = Server::start();
    let fx = fixture();
    // X 以前单独建过索引（关闭复用时的行为），R 也在另一次会话里建过索引。
    let old = mcp(&server, &fx, false);
    assert_eq!(paths_of(&ask(&old, &fx.dtp)), ["src/x.js", "src/y.js"]);
    old.shutdown();
    let own_state = state_path(&fx.states, &fx.dtp);
    let own_checkpoint = read_meta(&own_state, "checkpoint_id").unwrap();
    let own_generation = read_meta(&own_state, "generation").unwrap();
    let (ancestor_state, ancestor_checkpoint) = index_ancestor_once(&server, &fx);
    assert_eq!(read_meta(&ancestor_state, "workspace_root"), None);

    // 新进程直接问子目录：核对 R 的状态库与服务端的链后激活 R，按子集链检索。
    let fresh = mcp(&server, &fx, true);
    let mark = server.mark();
    let results = call_over_stdio(fresh.clone(), &[fx.dtp.clone(), fx.dtp.clone()]).await;
    for result in &results {
        assert_eq!(result["status"], "ready", "{result}");
        assert_eq!(result["workspace_folder"], fx.dtp.display().to_string());
        let text = result["formatted_retrieval"].as_str().unwrap();
        assert_eq!(paths_in(text), dtp_paths());
    }
    let requests = server.since(mark);
    // 第一个请求：核对 R 的链仍在服务端。之后没有任何上传或缺失检查（R 无变化、子集 blob 已就绪）。
    assert_eq!(requests[0].path, "/agents/blob-status");
    assert_eq!(
        body(&requests[0])["blobs"]["checkpoint_id"],
        ancestor_checkpoint.as_str()
    );
    assert!(
        requests
            .iter()
            .all(|r| r.path != "/batch-upload" && r.path != "/find-missing"),
        "{:?}",
        endpoints(&requests)
    );
    let retrievals: Vec<&RecordedRequest> = requests
        .iter()
        .filter(|r| r.path == "/agents/codebase-retrieval")
        .collect();
    assert_eq!(retrievals.len(), 2);
    let subset = server.chain_with(&sorted(vec![
        blob("dtp_web/src/x.js", "x1"),
        blob("dtp_web/src/y.js", "y1"),
    ]));
    for retrieval in retrievals {
        assert_eq!(body(retrieval)["blobs"]["checkpoint_id"], subset.as_str());
    }
    // 核对通过时记下了 R 的身份；X 自己的状态库原样保留、没有再被同步（generation 不变）。
    assert_eq!(
        read_meta(&ancestor_state, "workspace_root"),
        Some(fx.web.display().to_string())
    );
    assert!(own_state.is_file());
    assert_eq!(read_meta(&own_state, "checkpoint_id"), Some(own_checkpoint));
    assert_eq!(read_meta(&own_state, "generation"), Some(own_generation));
}

#[test]
fn static_ancestor_is_reused_for_subdirectories_under_workspace_root() {
    let server = Server::start();
    let fx = fixture();
    let mut opts = options(&fx, true);
    opts.workspace_roots = Some(vec![fx.web.clone()]);
    let mcp = create_server(&settings(&server, &fx), opts, factory()).unwrap();
    assert_eq!(paths_of(&ask(&mcp, &fx.web)).len(), 4);
    let mark = server.mark();
    assert_eq!(paths_of(&ask(&mcp, &fx.dtp)), dtp_paths());
    assert!(
        server
            .since(mark)
            .iter()
            .all(|r| r.path != "/batch-upload" && r.path != "/find-missing")
    );
    assert!(mcp.ondemand_indexers().is_empty());
    mcp.shutdown();
}

// ---------------------------------------------------------------------------------------------
// 祖先不可用：照原样单独建索引
// ---------------------------------------------------------------------------------------------

/// X 单独建了索引：结果路径相对 X，上传的是 X 下的文件。
fn assert_standalone(server: &Server, mark: usize, payload: &RetrievalPayload, fx: &Fixture) {
    assert_eq!(payload.workspace_folder, fx.dtp.display().to_string());
    assert_eq!(paths_of(payload), ["src/x.js", "src/y.js"]);
    let uploads: Vec<String> = server
        .since(mark)
        .iter()
        .filter(|r| r.path == "/batch-upload")
        .flat_map(|r| {
            body(r)["blobs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|b| b["path"].as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(sorted(uploads), ["src/x.js", "src/y.js"]);
}

#[test]
fn ancestor_with_lost_chain_falls_back_then_takes_over_once_restored() {
    let server = Server::start();
    let fx = fixture();
    let (ancestor_state, ancestor_checkpoint) = index_ancestor_once(&server, &fx);
    server.drop_chain(&ancestor_checkpoint);

    let mcp = mcp(&server, &fx, true);
    let mark = server.mark();
    let payload = ask(&mcp, &fx.dtp);
    assert_standalone(&server, mark, &payload, &fx);
    // 不为了子目录去重建整个祖先：R 没有被激活，也没有被记下身份。
    assert_eq!(roots(&mcp), vec![fx.dtp.clone()]);
    assert_eq!(read_meta(&ancestor_state, "workspace_root"), None);
    // 结论在有效期内复用：再问不会重复核对。
    let mark = server.mark();
    ask(&mcp, &fx.dtp);
    assert_eq!(
        endpoints(&server.since(mark)),
        ["/agents/codebase-retrieval"]
    );

    // 用户直接用 R（R 自己重建了链）之后，X 改用 R 的索引，停掉 X 单独的索引器（状态库保留）。
    assert_eq!(paths_of(&ask(&mcp, &fx.web)).len(), 4);
    let mark = server.mark();
    let sub = ask(&mcp, &fx.dtp);
    assert_eq!(paths_of(&sub), dtp_paths());
    assert_eq!(sub.workspace_folder, fx.dtp.display().to_string());
    assert!(server.since(mark).iter().all(|r| r.path != "/batch-upload"));
    settle(&mcp);
    assert_eq!(roots(&mcp), vec![fx.web.clone()]);
    assert!(state_path(&fx.states, &fx.dtp).is_file());
    mcp.shutdown();
}

#[test]
fn ancestor_without_finished_sync_or_with_foreign_identity_is_not_reused() {
    for case in ["no-checkpoint", "foreign-root"] {
        let server = Server::start();
        let fx = fixture();
        let (ancestor_state, _) = index_ancestor_once(&server, &fx);
        match case {
            "no-checkpoint" => write_meta(&ancestor_state, "checkpoint_id", None),
            _ => write_meta(
                &ancestor_state,
                "workspace_root",
                Some(&fx.work.join("elsewhere").display().to_string()),
            ),
        }
        let mcp = mcp(&server, &fx, true);
        let mark = server.mark();
        let payload = ask(&mcp, &fx.dtp);
        assert_standalone(&server, mark, &payload, &fx);
        assert_eq!(roots(&mcp), vec![fx.dtp.clone()], "{case}");
        // 本地核对就已排除：不去服务端确认 R 的链。
        assert_eq!(server.since(mark)[0].path, "/find-missing", "{case}");
        mcp.shutdown();
    }
}

#[test]
fn subdirectory_excluded_by_ancestor_rules_is_indexed_on_its_own() {
    let server = Server::start();
    let fx = fixture();
    fs::write(fx.web.join(".gitignore"), "dtp_web/\n").unwrap();
    let mcp = mcp(&server, &fx, true);
    // R 的索引里没有 dtp_web（.gitignore 本身也算一个文件）。
    assert_eq!(
        paths_of(&ask(&mcp, &fx.web)),
        [".gitignore", "README.md", "other/z.js"]
    );
    let mark = server.mark();
    let payload = ask(&mcp, &fx.dtp);
    assert_standalone(&server, mark, &payload, &fx);
    assert_eq!(roots(&mcp), vec![fx.web.clone(), fx.dtp.clone()]);
    mcp.shutdown();
}

// ---------------------------------------------------------------------------------------------
// 开关关闭：与此前逐位一致
// ---------------------------------------------------------------------------------------------

#[test]
fn switch_off_keeps_previous_behavior_bit_for_bit() {
    // A：关闭复用，R 已建索引后再问 X。
    let a = Server::start();
    let fx_a = fixture();
    let mcp_a = mcp(&a, &fx_a, false);
    ask(&mcp_a, &fx_a.web);
    let mark = a.mark();
    let payload_a = ask(&mcp_a, &fx_a.dtp);
    let requests_a = a.since(mark);
    assert_standalone(&a, mark, &payload_a, &fx_a);
    assert_eq!(roots(&mcp_a), vec![fx_a.web.clone(), fx_a.dtp.clone()]);
    assert_eq!(
        read_meta(&state_path(&fx_a.states, &fx_a.web), "workspace_root"),
        None
    );
    mcp_a.shutdown();

    // B：只有 X（没有任何祖先可复用）时的请求序列。
    let b = Server::start();
    let fx_b = fixture();
    let mcp_b = mcp(&b, &fx_b, true);
    let payload_b = ask(&mcp_b, &fx_b.dtp);
    let requests_b = b.since(0);
    mcp_b.shutdown();

    let wire = |requests: &[RecordedRequest]| -> Vec<(String, String)> {
        requests
            .iter()
            .map(|r| (r.path.clone(), r.body.clone()))
            .collect()
    };
    assert_eq!(wire(&requests_a), wire(&requests_b));
    assert_eq!(payload_a.formatted_retrieval, payload_b.formatted_retrieval);
}

#[test]
fn reuse_switch_maps_from_cli_and_environment() {
    let args = McpArgs::try_parse_from(["oce-client-mcp", "--reuse-ancestor", "0"]).unwrap();
    let overrides = overrides_from_args(&args).unwrap();
    assert_eq!(overrides.reuse_ancestor.as_deref(), Some("0"));
    assert!(McpArgs::try_parse_from(["oce-client-mcp", "--reuse-ancestor", "maybe"]).is_err());
    let dir = tempfile::tempdir().unwrap();
    let env: std::collections::HashMap<String, String> =
        [("OCE_MCP_REUSE_ANCESTOR".to_string(), "off".to_string())].into();
    let config = McpConfiguration::from_environment_with(
        oce_client::runtime::McpOverrides {
            workspace_roots: Some(vec![dir.path().to_path_buf()]),
            ..Default::default()
        },
        &|k| env.get(k).cloned(),
    )
    .unwrap();
    assert!(!config.reuse_ancestor);
    assert!(!server_options(&config).reuse_ancestor);
    assert!(ServerOptions::default().reuse_ancestor, "默认开");
}

// ---------------------------------------------------------------------------------------------
// 路径规范化（纯函数，任意平台上验证 Windows 规则）
// ---------------------------------------------------------------------------------------------

#[test]
fn relative_prefix_follows_windows_normcase_and_verbatim_rules() {
    let win = |path: &str, root: &str| relative_prefix(path, root, true);
    // 不分大小写、`/` 与 `\` 等价、尾部分隔符无关；前缀保留请求路径自己的大小写。
    assert_eq!(
        win(r"D:\work\web\dtp_web", r"d:\WORK\Web").as_deref(),
        Some("dtp_web")
    );
    assert_eq!(
        win(r"D:\Work\Web\DTP_web\src", "d:/work/web/").as_deref(),
        Some("DTP_web/src")
    );
    assert_eq!(
        win("D:/work/web/dtp_web/./src/", r"D:\work\web").as_deref(),
        Some("dtp_web/src")
    );
    // `\\?\` 与 `\\?\UNC\` 前缀。
    assert_eq!(
        win(r"\\?\D:\work\web\dtp_web", r"D:\work\web").as_deref(),
        Some("dtp_web")
    );
    assert_eq!(
        win(r"D:\work\web\dtp_web", r"\\?\d:\work\web").as_deref(),
        Some("dtp_web")
    );
    assert_eq!(
        win(r"\\?\UNC\Server\Share\web\x", r"\\server\share\web").as_deref(),
        Some("x")
    );
    assert_eq!(
        win(r"\\server\share\web\x\y", r"\\?\unc\SERVER\share").as_deref(),
        Some("web/x/y")
    );
    // 不是子目录：等于自身、名字前缀相同、不同盘符、UNC 与同名盘符目录。
    assert_eq!(win(r"D:\work\web", r"d:\work\web\"), None);
    assert_eq!(win(r"D:\work\webapp\x", r"D:\work\web"), None);
    assert_eq!(win(r"E:\work\web\x", r"D:\work\web"), None);
    assert_eq!(win(r"\\work\web\x", r"C:\work\web"), None);
    assert_eq!(win(r"D:\work", r"D:\work\web"), None);

    // 非 Windows：区分大小写、按组件判断。
    let unix = |path: &str, root: &str| relative_prefix(path, root, false);
    assert_eq!(
        unix("/w/web/dtp_web/src/", "/w/web").as_deref(),
        Some("dtp_web/src")
    );
    assert_eq!(unix("/w/Web/dtp_web", "/w/web"), None);
    assert_eq!(unix("/w/webapp/x", "/w/web"), None);
    assert_eq!(unix("/w/web", "/w/web/"), None);

    // 祖先身份：同一个根的不同写法得到同一个比较键与状态文件名（Windows 规则）。
    assert_eq!(
        path_key(r"D:\Work\Web", true),
        path_key("d:/work/web/", true)
    );
    assert_eq!(
        state_file_name(r"D:\Work\Web", true),
        state_file_name(r"d:\work\web", true)
    );
    assert_ne!(
        state_file_name("/w/Web", false),
        state_file_name("/w/web", false)
    );
}

#[test]
fn strip_subset_paths_rewrites_only_path_lines() {
    let text = [
        "[提示] 标识符索引尚未就绪",
        "The following code sections were retrieved:",
        "Path: dtp_web/src/x.js",
        "Lines: 3-4",
        "     3\tPath: dtp_web/src/y.js",
        "     4\t// dtp_web/src/x.js",
        "",
        "Path: dtp_web/src/empty.js",
        "Lines: 1-1",
        "",
        "",
        "Path: dtp_web/src/z.js",
        "Lines: 1-1",
        "     1\tPath: dtp_web/src/x.js",
        "     2\tLines: 1-1",
    ]
    .join("\n");
    let expected = text
        .replace(
            "Path: dtp_web/src/x.js\nLines: 3-4",
            "Path: src/x.js\nLines: 3-4",
        )
        .replace("Path: dtp_web/src/empty.js", "Path: src/empty.js")
        .replace("Path: dtp_web/src/z.js", "Path: src/z.js");
    assert!(expected.contains("     3\tPath: dtp_web/src/y.js"));
    assert!(expected.contains("     1\tPath: dtp_web/src/x.js"));
    // 正文（行号开头）里同样的文字不动，只改片段开头的路径行；换行原样保留。
    assert_eq!(strip_subset_paths(&text, "dtp_web", false), expected);
    assert_eq!(
        strip_subset_paths(&text, "dtp_web/src", false)
            .lines()
            .filter(|line| line.starts_with("Path: "))
            .collect::<Vec<_>>(),
        ["Path: x.js", "Path: empty.js", "Path: z.js"]
    );
    // 没有结果（只有标题行）与尾部换行都原样保留。
    let empty = "The following code sections were retrieved:";
    assert_eq!(strip_subset_paths(empty, "dtp_web", false), empty);
    assert_eq!(
        strip_subset_paths("Path: dtp_web/a\nLines: 1-1\n", "dtp_web", false),
        "Path: a\nLines: 1-1\n"
    );
    // 不在前缀下的路径（不应出现）、名字前缀相同的兄弟目录、后面没有 `Lines:` 的行：原样保留。
    let others =
        "Path: other/a.js\nLines: 1-1\n\nPath: dtp_webx/a.js\nLines: 1-1\n\nPath: dtp_web/a.js";
    assert_eq!(strip_subset_paths(others, "dtp_web", false), others);
    // 区分大小写（非 Windows）；Windows 不分大小写，`\` 也算分隔符。
    let mixed = "Path: DTP_Web/Src/a.js\nLines: 1-1\n\nPath: dtp_web\\src\\b.js\nLines: 2-2";
    assert_eq!(strip_subset_paths(mixed, "dtp_web/src", false), mixed);
    assert_eq!(
        strip_subset_paths(mixed, "dtp_web/src", true),
        "Path: a.js\nLines: 1-1\n\nPath: b.js\nLines: 2-2"
    );
}
