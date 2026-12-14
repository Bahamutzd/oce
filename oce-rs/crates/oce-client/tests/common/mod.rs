//! 测试公用件：本地 HTTP mock 服务与 `BlobApi` 替身。

#![allow(dead_code)]

use std::collections::{BTreeSet, HashMap};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use oce_client::error::{ClientError, ClientResult};
use oce_client::models::{
    BlobStatusResult, BlobUpload, CheckpointResult, MissingResult, RetrievalResult, UploadResult,
};
use oce_client::ports::BlobApi;

/// mock 服务收到的一次请求。
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    /// 键为小写的头名称。
    pub headers: HashMap<String, String>,
    pub body: String,
}

pub struct MockServer {
    pub url: String,
    pub requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    address: String,
}

type Handler = dyn Fn(&RecordedRequest) -> (u16, String) + Send + Sync + 'static;

impl MockServer {
    /// 启动 mock：`handler` 返回 `(状态码, JSON 文本)`。
    pub fn start(
        handler: impl Fn(&RecordedRequest) -> (u16, String) + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("addr").to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handler: Arc<Handler> = Arc::new(handler);
        {
            let requests = Arc::clone(&requests);
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if stop.load(Ordering::SeqCst) {
                        return;
                    }
                    let Ok(stream) = stream else { continue };
                    let requests = Arc::clone(&requests);
                    let handler = Arc::clone(&handler);
                    std::thread::spawn(move || serve(stream, &requests, &handler));
                }
            });
        }
        Self {
            url: format!("http://{address}"),
            requests,
            stop,
            address,
        }
    }

    pub fn recorded(&self) -> Vec<RecordedRequest> {
        self.requests.lock().unwrap().clone()
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // 解除 accept 阻塞。
        let _ = TcpStream::connect(&self.address);
    }
}

fn serve(mut stream: TcpStream, requests: &Mutex<Vec<RecordedRequest>>, handler: &Arc<Handler>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
        if let Some(index) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            break index + 4;
        }
    };
    let head = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();
    let mut headers = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_lowercase(), value.trim().to_string());
        }
    }
    let length: usize = headers
        .get("content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    while buffer.len() < header_end + length {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(n) => buffer.extend_from_slice(&chunk[..n]),
        }
    }
    let body = String::from_utf8_lossy(&buffer[header_end..header_end + length]).to_string();
    let request = RecordedRequest {
        method,
        path,
        headers,
        body,
    };
    requests.lock().unwrap().push(request.clone());
    let (status, payload) = handler(&request);
    let response = format!(
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

/// 对应 Python 测试里的 `FakeApi`。
#[derive(Default)]
pub struct FakeState {
    pub known: BTreeSet<String>,
    pub checkpoint_members: BTreeSet<String>,
    pub checkpoint_id: Option<String>,
    pub upload_calls: Vec<Vec<BlobUpload>>,
    pub checkpoint_calls: Vec<(Option<String>, Vec<String>, Vec<String>)>,
    pub fail_upload: bool,
    pub fail_checkpoint: bool,
    /// 下一次 checkpoint 请求服务端已经处理（名单已推进），但响应丢失（客户端收到传输错误）。
    pub lose_next_checkpoint_response: bool,
    /// 让 `batch_upload` 返回错误的结果名（模拟服务端哈希不一致）。
    pub bogus_upload_result: bool,
    /// blob-status 报告为「尚未索引」的次数。
    pub nonindexed_polls: usize,
    pub status_calls: Vec<usize>,
    pub batch_in_flight: usize,
    pub batch_max_in_flight: usize,
    /// 第 N 个（从 0 起）batch_upload 调用失败。
    pub fail_upload_on_call: Option<usize>,
    pub upload_delay: Option<Duration>,
    pub upload_counter: usize,
    /// 服务端被重置的次数（`FakeApi::wipe`）；非 0 时 checkpoint 令牌带上纪元，新旧令牌互不相同。
    pub epoch: usize,
    pub retrieve_calls: Vec<Option<String>>,
    /// 像 Rust 服务端那样在 checkpoint 响应里列出链里有、服务端却没有的 blob（`missing_blob_names`）。
    pub report_missing: bool,
    /// 缺失成员一次最多列出这么多个（超出时置 `missing_has_more`）；`None` = 不限。
    pub report_limit: Option<usize>,
}

#[derive(Default, Clone)]
pub struct FakeApi {
    pub state: Arc<Mutex<FakeState>>,
}

impl FakeApi {
    /// 模拟服务端数据被重置/GC：blob 与 checkpoint 链全部丢失。
    pub fn wipe(&self) {
        let mut state = self.state.lock().unwrap();
        state.known.clear();
        state.checkpoint_members.clear();
        state.checkpoint_id = None;
        state.epoch += 1;
    }
}

impl BlobApi for FakeApi {
    fn find_missing(&self, names: &[String]) -> ClientResult<MissingResult> {
        let state = self.state.lock().unwrap();
        Ok(MissingResult {
            unknown_blob_names: names
                .iter()
                .filter(|n| !state.known.contains(*n))
                .cloned()
                .collect(),
            nonindexed_blob_names: Vec::new(),
        })
    }

    fn batch_upload(&self, blobs: &[BlobUpload]) -> ClientResult<UploadResult> {
        let (delay, call_index) = {
            let mut state = self.state.lock().unwrap();
            if state.fail_upload {
                return Err(ClientError::Transport("upload failed".into()));
            }
            let index = state.upload_counter;
            state.upload_counter += 1;
            state.batch_in_flight += 1;
            state.batch_max_in_flight = state.batch_max_in_flight.max(state.batch_in_flight);
            (state.upload_delay, index)
        };
        if let Some(delay) = delay {
            std::thread::sleep(delay);
        }
        let mut state = self.state.lock().unwrap();
        state.batch_in_flight -= 1;
        if state.fail_upload_on_call == Some(call_index) {
            return Err(ClientError::Transport("upload failed".into()));
        }
        state.upload_calls.push(blobs.to_vec());
        let names: Vec<String> = blobs.iter().map(|b| b.blob_name.clone()).collect();
        state.known.extend(names.iter().cloned());
        if state.bogus_upload_result {
            return Ok(UploadResult {
                blob_names: vec!["0".repeat(64)],
            });
        }
        Ok(UploadResult { blob_names: names })
    }

    fn blob_status(
        &self,
        names: &[String],
        checkpoint_id: Option<&str>,
    ) -> ClientResult<BlobStatusResult> {
        let mut state = self.state.lock().unwrap();
        state.status_calls.push(names.len());
        let unknown: Vec<String> = names
            .iter()
            .filter(|n| !state.known.contains(*n))
            .cloned()
            .collect();
        let nonindexed = if state.nonindexed_polls > 0 {
            state.nonindexed_polls -= 1;
            names.to_vec()
        } else {
            Vec::new()
        };
        Ok(BlobStatusResult {
            unknown_blob_names: unknown,
            nonindexed_blob_names: nonindexed,
            checkpoint_not_found: checkpoint_id
                .is_some_and(|id| state.checkpoint_id.as_deref() != Some(id)),
        })
    }

    fn checkpoint(
        &self,
        checkpoint_id: Option<&str>,
        added: &[String],
        deleted: &[String],
    ) -> ClientResult<CheckpointResult> {
        let mut state = self.state.lock().unwrap();
        if state.fail_checkpoint {
            return Err(ClientError::Transport("checkpoint failed".into()));
        }
        state.checkpoint_calls.push((
            checkpoint_id.map(str::to_string),
            added.to_vec(),
            deleted.to_vec(),
        ));
        if checkpoint_id.is_some() && checkpoint_id != state.checkpoint_id.as_deref() {
            return Err(ClientError::Api {
                status_code: 404,
                detail: "missing checkpoint".into(),
            });
        }
        if checkpoint_id.is_none() {
            // 不带 token 的请求新建一条链（与真实服务端一致：名单只含这次给的成员）。
            state.checkpoint_members.clear();
        }
        state.checkpoint_members.extend(added.iter().cloned());
        for name in deleted {
            state.checkpoint_members.remove(name);
        }
        let prefix = if state.epoch == 0 {
            "chain".to_string()
        } else {
            format!("chain-e{}", state.epoch)
        };
        let next = if state.checkpoint_id.is_none() {
            format!("{prefix}:1")
        } else {
            format!("{prefix}:2")
        };
        state.checkpoint_id = Some(next.clone());
        let mut missing_blob_names: Vec<String> = if state.report_missing {
            state
                .checkpoint_members
                .iter()
                .filter(|n| !state.known.contains(*n))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        let mut missing_has_more = false;
        if let Some(limit) = state.report_limit
            && missing_blob_names.len() > limit
        {
            missing_blob_names.truncate(limit);
            missing_has_more = true;
        }
        if std::mem::take(&mut state.lose_next_checkpoint_response) {
            return Err(ClientError::Transport("checkpoint response lost".into()));
        }
        Ok(CheckpointResult {
            new_checkpoint_id: next,
            missing_blob_names,
            missing_has_more,
        })
    }

    fn retrieve(
        &self,
        query: &str,
        checkpoint_id: Option<&str>,
        _added: &[String],
        _deleted: &[String],
    ) -> ClientResult<RetrievalResult> {
        {
            let mut state = self.state.lock().unwrap();
            state.retrieve_calls.push(checkpoint_id.map(str::to_string));
            // 与真实服务端一致：不认识的 checkpoint 返回 404。
            if checkpoint_id.is_some() && checkpoint_id != state.checkpoint_id.as_deref() {
                return Err(ClientError::Api {
                    status_code: 404,
                    detail: "checkpoint chain not found (server state lost)".into(),
                });
            }
        }
        Ok(RetrievalResult {
            formatted_retrieval: format!("{query}:{}", checkpoint_id.unwrap_or("None")),
            elapsed_ms: 0,
        })
    }
}
