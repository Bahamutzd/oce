//! 内存向量表：分段连续存储（行主序、已 L2 归一化）+ blob 倒排。
//!
//! - 精排向量副本默认以 f16 存储（`OCE_VECTOR_F16=off` 回到 f32），计算时批量转回 f32；
//! - 向量放进若干固定行数的大段 `Vec<f32>`：扫描是顺序内存访问，且增长时不会整体搬迁几百 MB；
//! - blob_name 只在入口处一次性映射成 `u32` blob id，扫描过程不再做字符串哈希/比较；
//! - 每个 blob 维护其行号列表（倒排），scope 过滤 = 把这些行置位到行位图；
//! - 删除用 swap-remove（把末行搬进空位并修正索引），不留墓碑，扫描区间始终稠密。

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::{Arc, Mutex};

use half::f16;
use half::slice::HalfFloatSliceExt;
use oce_core::reports::VectorMemoryStat;

use crate::kernel::{self, RowSet, RowStore};

const SEG_BITS: usize = 13;
const SEG_ROWS: usize = 1 << SEG_BITS;

/// 面向定长十六进制摘要（blob_name / chunk_id）的轻量哈希：每 8 字节一次乘法，
/// 比默认 SipHash 快一个数量级；键都来自内部生成的摘要，不存在哈希洪泛风险。
#[derive(Default)]
pub(crate) struct FastHasher(u64);

impl Hasher for FastHasher {
    fn write(&mut self, bytes: &[u8]) {
        const K: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut chunks = bytes.chunks_exact(8);
        for c in &mut chunks {
            let w = u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]);
            self.0 = (self.0.rotate_left(5) ^ w).wrapping_mul(K);
        }
        let rem = chunks.remainder();
        if !rem.is_empty() {
            let mut buf = [0u8; 8];
            buf[..rem.len()].copy_from_slice(rem);
            self.0 = (self.0.rotate_left(5) ^ u64::from_le_bytes(buf)).wrapping_mul(K);
        }
    }

    /// murmur3 的 64 位终结混合：摘要里可变的只有少数几个字节，必须把高位充分扩散到低位，
    /// 否则 hashbrown 取低位做桶下标会大量冲突。
    fn finish(&self) -> u64 {
        let mut h = self.0;
        h ^= h >> 33;
        h = h.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
        h ^= h >> 33;
        h = h.wrapping_mul(0xC4CE_B9FE_1A85_EC53);
        h ^ (h >> 33)
    }
}

pub(crate) type FastMap<K, V> = HashMap<K, V, BuildHasherDefault<FastHasher>>;

/// 定宽行的分段连续存储：每段固定 `SEG_ROWS` 行，增长时不会整体搬迁，行内存连续。
struct Segs<T> {
    width: usize,
    segs: Vec<Vec<T>>,
}

impl<T: Copy> Segs<T> {
    fn new(width: usize) -> Self {
        Self {
            width,
            segs: Vec::new(),
        }
    }

    #[inline(always)]
    fn row(&self, r: usize) -> &[T] {
        let off = (r & (SEG_ROWS - 1)) * self.width;
        &self.segs[r >> SEG_BITS][off..off + self.width]
    }

    fn set(&mut self, r: usize, v: &[T]) {
        let off = (r & (SEG_ROWS - 1)) * self.width;
        let w = self.width;
        self.segs[r >> SEG_BITS][off..off + w].copy_from_slice(v);
    }

    /// 追加到第 `r` 行（`r` 必须等于当前行数）。
    fn push(&mut self, r: usize, v: &[T]) {
        if r >> SEG_BITS == self.segs.len() {
            self.segs.push(Vec::with_capacity(SEG_ROWS * self.width));
        }
        self.segs[r >> SEG_BITS].extend_from_slice(v);
    }

    /// 把第 `from` 行拷到第 `to` 行（`from > to`）。
    fn copy_row(&mut self, from: usize, to: usize) {
        let w = self.width;
        let (src, dst) = ((from & (SEG_ROWS - 1)) * w, (to & (SEG_ROWS - 1)) * w);
        let (fs, ts) = (from >> SEG_BITS, to >> SEG_BITS);
        if fs == ts {
            self.segs[fs].copy_within(src..src + w, dst);
        } else {
            // ts < fs：左半段里取目标段，右半段首个就是源所在段。
            let (head, tail) = self.segs.split_at_mut(fs);
            head[ts][dst..dst + w].copy_from_slice(&tail[0][src..src + w]);
        }
    }

    fn pop(&mut self, last: usize) {
        let seg = &mut self.segs[last >> SEG_BITS];
        let new_len = seg.len() - self.width;
        seg.truncate(new_len);
        if new_len == 0 {
            self.segs.pop();
        }
    }

    /// 已分配容量（各段 Vec 容量 + 外层段表）与段数。
    fn alloc_bytes(&self) -> (usize, usize) {
        let inner: usize = self
            .segs
            .iter()
            .map(|seg| seg.capacity() * size_of::<T>())
            .sum();
        (
            inner + self.segs.capacity() * size_of::<Vec<T>>(),
            self.segs.len(),
        )
    }
}

/// 精排向量副本：f32（`OCE_VECTOR_F16=off`）或 f16（默认，每个元素省 2 字节）。
/// 写入入口都收 f32 行，f16 在这里一次性转换；读取在扫描内核里按行批量转回 f32。
enum VecStore {
    F32(Segs<f32>),
    F16(Segs<f16>),
}

impl VecStore {
    fn new(dim: usize, f16: bool) -> Self {
        if f16 {
            Self::F16(Segs::new(dim))
        } else {
            Self::F32(Segs::new(dim))
        }
    }

    fn set(&mut self, r: usize, v: &[f32]) {
        match self {
            Self::F32(s) => s.set(r, v),
            Self::F16(s) => {
                let off = (r & (SEG_ROWS - 1)) * s.width;
                let dst = &mut s.segs[r >> SEG_BITS][off..off + s.width];
                for (d, x) in dst.iter_mut().zip(v) {
                    *d = f16::from_f32(*x);
                }
            }
        }
    }

    fn push(&mut self, r: usize, v: &[f32]) {
        match self {
            Self::F32(s) => s.push(r, v),
            Self::F16(s) => {
                if r >> SEG_BITS == s.segs.len() {
                    s.segs.push(Vec::with_capacity(SEG_ROWS * s.width));
                }
                s.segs[r >> SEG_BITS].extend(v.iter().map(|x| f16::from_f32(*x)));
            }
        }
    }

    fn copy_row(&mut self, from: usize, to: usize) {
        match self {
            Self::F32(s) => s.copy_row(from, to),
            Self::F16(s) => s.copy_row(from, to),
        }
    }

    fn pop(&mut self, last: usize) {
        match self {
            Self::F32(s) => s.pop(last),
            Self::F16(s) => s.pop(last),
        }
    }

    fn alloc_bytes(&self) -> (usize, usize) {
        match self {
            Self::F32(s) => s.alloc_bytes(),
            Self::F16(s) => s.alloc_bytes(),
        }
    }
}

/// 估算内存占用用的每行元数据信息。
pub(crate) trait RowMeta {
    /// 存储报表 `est_bytes` 的历史口径：元数据字符串的长度之和。
    fn est_bytes(&self) -> usize;
    /// 元数据自己持有的堆块（按 [`heap_block`] 折算），不含结构体本身（结构体算在 `Vec<M>` 的容量里）。
    fn heap_bytes(&self) -> usize;
}

/// 一次 `len` 字节的堆分配实际占用的字节数（glibc 64 位块模型：8 字节块头、16 字节对齐、最小 32 字节）；
/// 0 字节不分配。只用于内存报表估算，其它分配器上是近似值。
pub(crate) fn heap_block(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        (len + 8).next_multiple_of(16).max(32)
    }
}

/// `Arc<str>` 的堆块：强/弱两个计数 + 字符内容。
fn arc_str_block(s: &Arc<str>) -> usize {
    heap_block(2 * size_of::<usize>() + s.len())
}

/// std `HashMap`（hashbrown）的表占用：由 `capacity()` 反推桶数（容量 = 桶数 × 7/8，小表为桶数 − 1），
/// 每桶一个条目 + 一个控制字节，外加一组（16 字节）尾部控制字节。
fn hash_table_bytes(capacity: usize, entry: usize) -> usize {
    let buckets = match capacity {
        0 => return 0,
        c if c < 8 => c + 1,
        c => c / 7 * 8,
    };
    buckets * entry + buckets + 16
}

/// 写锁外准备好的一行（已归一化、字符串已转 `Arc<str>`），进锁后只剩 memcpy 与索引更新。
pub(crate) struct PreparedRow<M> {
    pub id: Arc<str>,
    pub blob_name: Arc<str>,
    pub vector: Vec<f32>,
    /// int8 粗排副本与行缩放系数；未启用量化时为空。
    pub q8: Vec<i8>,
    pub q8_scale: f32,
    pub meta: M,
}

impl<M> PreparedRow<M> {
    /// `vector` 须已归一化；启用量化时在锁外一并算好 int8 副本。
    pub(crate) fn new(
        id: Arc<str>,
        blob_name: Arc<str>,
        vector: Vec<f32>,
        meta: M,
        quant: bool,
    ) -> Self {
        let (q8, q8_scale) = if quant {
            kernel::quantize(&vector)
        } else {
            (Vec::new(), 0.0)
        };
        Self {
            id,
            blob_name,
            vector,
            q8,
            q8_scale,
            meta,
        }
    }
}

/// 解析缓存最多保留的名单份数（客户端反复发同一份整仓名单，少量几份足够）。
const RESOLVE_CACHE_ENTRIES: usize = 4;
/// 低于此名字数的名单解析本来就很便宜，不进缓存（也避免小名单把整仓名单挤出去）。
const RESOLVE_CACHE_MIN_NAMES: usize = 256;
/// 单表缓存里名字总数上界；每个名字约 68 字节（长度前缀 + 64 字节摘要）加 4 字节结果，
/// 上界下单表缓存不到 3 MB。
const RESOLVE_CACHE_MAX_NAMES: usize = 32_768;
/// 只缓存每个名字都不超过此字节数的名单（blob 名是 64 位 hex）：请求不限制字符串长度，
/// 超长名字会让缓存按字节数无界增长；超出时绕过缓存，结果不变。
const RESOLVE_CACHE_MAX_NAME_BYTES: usize = 64;

/// 一份已解析的名单：保存名单原文（长度前缀 + 字节）用于逐字节确认命中，而不是只信哈希，
/// 因此没有碰撞风险；`interned` 是解析当时已分配的 blob id 数。
struct ResolveEntry {
    flat: Vec<u8>,
    count: usize,
    interned: usize,
    ids: Vec<u32>,
}

impl ResolveEntry {
    fn new(names: &[String], interned: usize, ids: Vec<u32>) -> Self {
        let mut flat = Vec::with_capacity(names.iter().map(|n| n.len() + 4).sum());
        for n in names {
            flat.extend_from_slice(&(n.len() as u32).to_le_bytes());
            flat.extend_from_slice(n.as_bytes());
        }
        Self {
            flat,
            count: names.len(),
            interned,
            ids,
        }
    }

    /// 名单逐项（含长度边界）与缓存原文一致。
    fn matches(&self, names: &[String]) -> bool {
        if names.len() != self.count {
            return false;
        }
        let mut rest = self.flat.as_slice();
        for n in names {
            let Some((len, tail)) = rest.split_first_chunk::<4>() else {
                return false;
            };
            let len = u32::from_le_bytes(*len) as usize;
            if len != n.len() || tail.len() < len || &tail[..len] != n.as_bytes() {
                return false;
            }
            rest = &tail[len..];
        }
        rest.is_empty()
    }
}

pub(crate) struct Table<M> {
    vecs: VecStore,
    /// int8 粗排副本（仅启用量化时有内容）与每行缩放系数。
    q8: Option<(Segs<i8>, Vec<f32>)>,
    ids: Vec<Arc<str>>,
    row_blob: Vec<u32>,
    meta: Vec<M>,
    id_to_row: FastMap<Arc<str>, u32>,
    blob_index: FastMap<Arc<str>, u32>,
    blob_names: Vec<Arc<str>>,
    /// blob id → 该 blob 的全部行号。blob id 一经分配不回收（空 blob 只留一个空 Vec），
    /// 这样异步线程里先解析出的 blob id 在稍后的扫描里依然有效。
    blob_rows: Vec<Vec<u32>>,
    /// `resolve_blobs` 的最近名单缓存。`blob_index` 只增不减、id 不回收，所以「名单 → id」在
    /// `blob_names.len()` 不变时一定不变（未知名字被忽略，只有新分配 id 才可能让它变成已知）；
    /// 新 blob 写入使 `blob_names.len()` 变大，旧条目自动失效。
    resolve_cache: Mutex<Vec<Arc<ResolveEntry>>>,
}

impl<M> Table<M> {
    pub(crate) fn new(dim: usize, quant: bool, f16: bool) -> Self {
        Self {
            vecs: VecStore::new(dim, f16),
            q8: quant.then(|| (Segs::new(dim), Vec::new())),
            ids: Vec::new(),
            row_blob: Vec::new(),
            meta: Vec::new(),
            id_to_row: FastMap::default(),
            blob_index: FastMap::default(),
            blob_names: Vec::new(),
            blob_rows: Vec::new(),
            resolve_cache: Mutex::new(Vec::new()),
        }
    }

    /// 精排副本每个元素占的字节数（估算内存用）。
    pub(crate) fn vec_elem_bytes(&self) -> usize {
        match self.vecs {
            VecStore::F32(_) => 4,
            VecStore::F16(_) => 2,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.ids.len()
    }

    /// 是否维护 int8 粗排副本。
    pub(crate) fn has_quant(&self) -> bool {
        self.q8.is_some()
    }

    /// 常驻内存分项估算（存储报表用）：遍历全部行与 blob，O(行数)，调用方持读锁。
    pub(crate) fn memory_stat(&self) -> VectorMemoryStat
    where
        M: RowMeta,
    {
        let rows = self.len();
        let elem = self.vec_elem_bytes();
        let (vector_alloc, segments) = self.vecs.alloc_bytes();
        let dim = match &self.vecs {
            VecStore::F32(s) => s.width,
            VecStore::F16(s) => s.width,
        };
        let (quant_bytes, quant_alloc) = match &self.q8 {
            Some((q8, scales)) => (
                rows * dim + rows * size_of::<f32>(),
                q8.alloc_bytes().0 + scales.capacity() * size_of::<f32>(),
            ),
            None => (0, 0),
        };
        let row_struct = self.meta.capacity() * size_of::<M>()
            + self.ids.capacity() * size_of::<Arc<str>>()
            + self.row_blob.capacity() * size_of::<u32>();
        // `id_to_row`/`blob_index` 的键与 `ids`/`blob_names` 共享同一个 Arc，字符内容只算一次。
        let strings = self.ids.iter().map(arc_str_block).sum::<usize>()
            + self.blob_names.iter().map(arc_str_block).sum::<usize>()
            + self.meta.iter().map(RowMeta::heap_bytes).sum::<usize>()
            + self.blob_names.capacity() * size_of::<Arc<str>>();
        let entry = size_of::<(Arc<str>, u32)>();
        let hash = hash_table_bytes(self.id_to_row.capacity(), entry)
            + hash_table_bytes(self.blob_index.capacity(), entry);
        let blob_rows = self.blob_rows.capacity() * size_of::<Vec<u32>>()
            + self
                .blob_rows
                .iter()
                .map(|v| heap_block(v.capacity() * size_of::<u32>()))
                .sum::<usize>();
        let resolve_cache = {
            let cache = self.resolve_cache.lock().unwrap_or_else(|p| p.into_inner());
            cache
                .iter()
                .map(|e| {
                    heap_block(2 * size_of::<usize>() + size_of::<ResolveEntry>())
                        + heap_block(e.flat.capacity())
                        + heap_block(e.ids.capacity() * size_of::<u32>())
                })
                .sum::<usize>()
        };
        let total =
            vector_alloc + quant_alloc + row_struct + strings + hash + blob_rows + resolve_cache;
        let n = |v: usize| i64::try_from(v).unwrap_or(i64::MAX);
        VectorMemoryStat {
            quant: self.has_quant(),
            vector_elem_bytes: n(elem),
            vector_bytes: n(rows * dim * elem),
            vector_alloc_bytes: n(vector_alloc),
            quant_bytes: n(quant_bytes),
            quant_alloc_bytes: n(quant_alloc),
            row_struct_bytes: n(row_struct),
            string_bytes: n(strings),
            hash_bytes: n(hash),
            blob_rows_bytes: n(blob_rows),
            resolve_cache_bytes: n(resolve_cache),
            total_bytes: n(total),
            interned_blobs: n(self.blob_names.len()),
            live_blobs: n(self.blob_rows.iter().filter(|v| !v.is_empty()).count()),
            segments: n(segments),
        }
    }

    pub(crate) fn meta(&self, r: u32) -> &M {
        &self.meta[r as usize]
    }

    pub(crate) fn blob_name(&self, r: u32) -> &Arc<str> {
        &self.blob_names[self.row_blob[r as usize] as usize]
    }

    pub(crate) fn iter_rows(&self) -> impl Iterator<Item = (&str, &str, &M)> {
        (0..self.len()).map(|r| {
            (
                &*self.ids[r],
                &*self.blob_names[self.row_blob[r] as usize],
                &self.meta[r],
            )
        })
    }

    fn intern_blob(&mut self, name: Arc<str>) -> u32 {
        if let Some(&b) = self.blob_index.get(&name) {
            return b;
        }
        let b = self.blob_names.len() as u32;
        self.blob_names.push(name.clone());
        self.blob_rows.push(Vec::new());
        self.blob_index.insert(name, b);
        b
    }

    pub(crate) fn upsert(&mut self, p: PreparedRow<M>) {
        self.upsert_parts(p.id, p.blob_name, &p.vector, &p.q8, p.q8_scale, p.meta);
    }

    /// 与 [`Self::upsert`] 同语义，但向量与 int8 副本以切片传入：启动加载可复用同一对缓冲，
    /// 不必为每行分配 `Vec<f32>`/`Vec<i8>`（未启用量化时 `q8` 传空切片）。
    pub(crate) fn upsert_parts(
        &mut self,
        id: Arc<str>,
        blob_name: Arc<str>,
        vector: &[f32],
        q8_row: &[i8],
        q8_scale: f32,
        meta: M,
    ) {
        let blob = self.intern_blob(blob_name);
        if let Some(&r) = self.id_to_row.get(&id) {
            let r = r as usize;
            let old = self.row_blob[r];
            if old != blob {
                let list = &mut self.blob_rows[old as usize];
                if let Some(pos) = list.iter().position(|&x| x as usize == r) {
                    list.swap_remove(pos);
                }
                self.blob_rows[blob as usize].push(r as u32);
                self.row_blob[r] = blob;
            }
            self.vecs.set(r, vector);
            if let Some((q8, scales)) = &mut self.q8 {
                q8.set(r, q8_row);
                scales[r] = q8_scale;
            }
            self.meta[r] = meta;
            return;
        }
        let r = self.ids.len();
        self.vecs.push(r, vector);
        if let Some((q8, scales)) = &mut self.q8 {
            q8.push(r, q8_row);
            scales.push(q8_scale);
        }
        self.ids.push(id.clone());
        self.row_blob.push(blob);
        self.meta.push(meta);
        self.blob_rows[blob as usize].push(r as u32);
        self.id_to_row.insert(id, r as u32);
    }

    pub(crate) fn remove_blobs(&mut self, blob_names: &[String]) {
        for name in blob_names {
            let Some(&b) = self.blob_index.get(name.as_str()) else {
                continue;
            };
            let mut rows = std::mem::take(&mut self.blob_rows[b as usize]);
            // 从大到小删：被搬进空位的末行一定不属于本 blob 待删集合。
            rows.sort_unstable_by(|a, c| c.cmp(a));
            for r in rows {
                self.swap_remove_row(r as usize);
            }
        }
    }

    fn swap_remove_row(&mut self, r: usize) {
        let last = self.ids.len() - 1;
        self.id_to_row.remove(&self.ids[r]);
        if r != last {
            self.vecs.copy_row(last, r);
            if let Some((q8, scales)) = &mut self.q8 {
                q8.copy_row(last, r);
                scales.swap_remove(r);
            }
        } else if let Some((_, scales)) = &mut self.q8 {
            scales.pop();
        }
        self.vecs.pop(last);
        if let Some((q8, _)) = &mut self.q8 {
            q8.pop(last);
        }
        self.ids.swap_remove(r);
        self.row_blob.swap_remove(r);
        self.meta.swap_remove(r);
        if r != last {
            // 被搬动的行：更新主键索引与所属 blob 的行号列表。
            if let Some(slot) = self.id_to_row.get_mut(&self.ids[r]) {
                *slot = r as u32;
            }
            let list = &mut self.blob_rows[self.row_blob[r] as usize];
            if let Some(pos) = list.iter().position(|&x| x as usize == last) {
                list[pos] = r as u32;
            }
        }
    }

    /// 把 blob 名一次性解析成 blob id（未知名字直接忽略，重复名字无妨）。
    pub(crate) fn resolve_blobs(&self, names: &[String]) -> Vec<u32> {
        if names.len() < RESOLVE_CACHE_MIN_NAMES
            || names.len() > RESOLVE_CACHE_MAX_NAMES / 2
            || names.iter().any(|n| n.len() > RESOLVE_CACHE_MAX_NAME_BYTES)
        {
            return self.resolve_blobs_uncached(names);
        }
        let interned = self.blob_names.len();
        // 锁内只挑候选并克隆句柄，逐字节比对放到锁外，避免并发检索互相排队。
        let candidates: Vec<Arc<ResolveEntry>> = self
            .resolve_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|e| e.interned == interned && e.count == names.len())
            .cloned()
            .collect();
        if let Some(hit) = candidates.into_iter().find(|e| e.matches(names)) {
            let ids = hit.ids.clone();
            let mut cache = self.resolve_cache.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(pos) = cache.iter().position(|e| Arc::ptr_eq(e, &hit)) {
                cache[..=pos].rotate_right(1);
            }
            return ids;
        }
        let ids = self.resolve_blobs_uncached(names);
        let entry = Arc::new(ResolveEntry::new(names, interned, ids.clone()));
        let mut cache = self.resolve_cache.lock().unwrap_or_else(|p| p.into_inner());
        // 过期条目（interned 已变）先清掉，再按最近使用顺序截断到条数与名字总数上界。
        cache.retain(|e| e.interned == interned);
        cache.insert(0, entry);
        let (mut total, mut keep) = (0, 0);
        for e in cache.iter() {
            total += e.count;
            if keep >= RESOLVE_CACHE_ENTRIES || (keep > 0 && total > RESOLVE_CACHE_MAX_NAMES) {
                break;
            }
            keep += 1;
        }
        cache.truncate(keep);
        ids
    }

    fn resolve_blobs_uncached(&self, names: &[String]) -> Vec<u32> {
        names
            .iter()
            .filter_map(|n| self.blob_index.get(n.as_str()).copied())
            .collect()
    }

    /// scope 覆盖的行数上界（blob 重复时会重复计数），只用来估算工作量。
    pub(crate) fn scope_rows(&self, blobs: Option<&[u32]>) -> usize {
        match blobs {
            None => self.len(),
            Some(b) => b
                .iter()
                .map(|&b| self.blob_rows.get(b as usize).map_or(0, Vec::len))
                .sum(),
        }
    }

    /// `None` = 全表；`Some(blob ids)` = 这些 blob 的行集合（位图，天然去重且按行号有序）。
    pub(crate) fn rowset(&self, blobs: Option<&[u32]>) -> RowSet {
        let Some(blobs) = blobs else {
            return RowSet::All(self.len());
        };
        let mut words = vec![0u64; self.len().div_ceil(64)];
        for &b in blobs {
            if let Some(rows) = self.blob_rows.get(b as usize) {
                for &r in rows {
                    words[(r >> 6) as usize] |= 1u64 << (r & 63);
                }
            }
        }
        let count = words.iter().map(|w| w.count_ones() as usize).sum();
        if count == self.len() {
            RowSet::All(count)
        } else {
            RowSet::Bits { words, count }
        }
    }
}

impl<M: Sync> RowStore for Table<M> {
    #[inline(always)]
    fn row_into<'s>(&'s self, r: u32, scratch: &'s mut Vec<f32>) -> &'s [f32] {
        match &self.vecs {
            VecStore::F32(s) => s.row(r as usize),
            VecStore::F16(s) => {
                let src = s.row(r as usize);
                // 长度由 resize 保证相等，`convert_to_f32_slice` 不会 panic；
                // half 在 x86 上带 F16C 时走硬件批量转换，否则走软件实现。
                scratch.resize(src.len(), 0.0);
                src.convert_to_f32_slice(scratch);
                scratch
            }
        }
    }

    #[inline(always)]
    fn id(&self, r: u32) -> &str {
        &self.ids[r as usize]
    }

    #[inline(always)]
    fn q8_row(&self, r: u32) -> Option<(&[i8], f32)> {
        let (q8, scales) = self.q8.as_ref()?;
        Some((q8.row(r as usize), scales[r as usize]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unit(seed: u32, dim: usize) -> Vec<f32> {
        let v: Vec<f32> = (0..dim)
            .map(|i| {
                (((i as u32).wrapping_mul(2654435761) ^ seed.wrapping_mul(40503)) % 2001) as f32
                    / 1000.0
                    - 1.0
            })
            .collect();
        let n = kernel::dot(&v, &v).sqrt();
        v.iter().map(|x| x / n).collect()
    }

    fn row(id: usize, blob: &str, v: Vec<f32>, quant: bool) -> PreparedRow<()> {
        PreparedRow::new(
            Arc::from(format!("c{id:05}").as_str()),
            Arc::from(blob),
            v,
            (),
            quant,
        )
    }

    fn rounded(v: &[f32]) -> Vec<f32> {
        v.iter().map(|x| f16::from_f32(*x).to_f32()).collect()
    }

    impl RowMeta for () {
        fn est_bytes(&self) -> usize {
            0
        }
        fn heap_bytes(&self) -> usize {
            0
        }
    }

    /// 内存分项：有效字节与行数严格对应，已分配容量按整段预留，合计等于各项之和；删 blob 后 id 不回收。
    #[test]
    fn memory_stat_counts_effective_and_allocated_bytes() {
        let dim = 16;
        for (quant, f16) in [(false, true), (true, true), (true, false)] {
            let mut t = Table::<()>::new(dim, quant, f16);
            let n = SEG_ROWS + 10;
            for i in 0..n {
                t.upsert(row(i, &format!("b{}", i % 5), unit(i as u32, dim), quant));
            }
            let m = t.memory_stat();
            let elem = if f16 { 2 } else { 4 };
            let ctx = format!("quant={quant} f16={f16}");
            assert_eq!(m.quant, quant, "{ctx}");
            assert_eq!(m.vector_elem_bytes, elem as i64);
            assert_eq!(m.vector_bytes, (n * dim * elem) as i64, "{ctx}");
            assert_eq!(m.segments, 2);
            assert!(
                m.vector_alloc_bytes >= (2 * SEG_ROWS * dim * elem) as i64,
                "{ctx}"
            );
            if quant {
                assert_eq!(m.quant_bytes, (n * dim + n * 4) as i64);
                assert!(m.quant_alloc_bytes >= (2 * SEG_ROWS * dim + n * 4) as i64);
            } else {
                assert_eq!((m.quant_bytes, m.quant_alloc_bytes), (0, 0));
            }
            assert_eq!((m.interned_blobs, m.live_blobs), (5, 5));
            // 行 id 形如 "c00001"：Arc 块 = 16 字节计数 + 6 字节，按块模型 32 字节；5 个 blob 名同理。
            assert!(m.string_bytes >= ((n + 5) * 32) as i64, "{ctx}");
            assert!(m.row_struct_bytes >= (n * (size_of::<Arc<str>>() + 4)) as i64);
            assert!(m.hash_bytes >= ((n + 5) * 24) as i64);
            assert!(m.blob_rows_bytes >= (n * 4) as i64);
            assert_eq!(
                m.total_bytes,
                m.vector_alloc_bytes
                    + m.quant_alloc_bytes
                    + m.row_struct_bytes
                    + m.string_bytes
                    + m.hash_bytes
                    + m.blob_rows_bytes
                    + m.resolve_cache_bytes
            );
            t.remove_blobs(&["b1".to_string()]);
            let after = t.memory_stat();
            assert_eq!((after.interned_blobs, after.live_blobs), (5, 4));
            assert!(after.vector_bytes < m.vector_bytes);
        }
    }

    /// 块模型与哈希表桶数反推：std HashMap 的容量反推出的桶数必须是 2 的幂且装得下全部条目。
    #[test]
    fn heap_block_and_hash_table_model() {
        assert_eq!(heap_block(0), 0);
        assert_eq!(heap_block(1), 32);
        assert_eq!(heap_block(24), 32);
        assert_eq!(heap_block(25), 48);
        assert_eq!(hash_table_bytes(0, 24), 0);
        for len in [1usize, 3, 7, 8, 100, 5000, 70_000] {
            let mut map: FastMap<Arc<str>, u32> = FastMap::default();
            for i in 0..len {
                map.insert(Arc::from(format!("k{i}").as_str()), i as u32);
            }
            let cap = map.capacity();
            let bytes = hash_table_bytes(cap, 24);
            let buckets = (bytes - 16) / 25;
            assert_eq!((bytes - 16) % 25, 0, "len={len}");
            assert!(
                buckets.is_power_of_two(),
                "len={len} cap={cap} buckets={buckets}"
            );
            assert!(buckets > len, "len={len}");
        }
    }

    /// f16 往返：读回值恰好等于 `f16::from_f32` 的舍入结果，相对误差不超过 2^-11；
    /// 覆盖跨段追加、覆盖写（set，含换 blob）与 swap-remove（copy_row/pop）。
    #[test]
    fn f16_rows_round_trip_across_segments_and_swap_remove() {
        let dim = 12;
        let n = SEG_ROWS + 50;
        let mut t = Table::<()>::new(dim, false, true);
        for i in 0..n {
            t.upsert(row(i, &format!("b{}", i % 3), unit(i as u32, dim), false));
        }
        t.upsert(row(3, "b2", unit(9999, dim), false));
        t.remove_blobs(&["b1".to_string()]);
        let mut scratch = Vec::new();
        assert!(t.len() < n && t.len() > n / 2);
        for r in 0..t.len() as u32 {
            let id: usize = t.id(r)[1..].parse().unwrap();
            let src = if id == 3 {
                unit(9999, dim)
            } else {
                unit(id as u32, dim)
            };
            let got = t.row_into(r, &mut scratch);
            assert_eq!(got, &rounded(&src)[..], "行 {id}");
            for (a, b) in got.iter().zip(&src) {
                assert!((a - b).abs() <= b.abs() * 2f32.powi(-11) + 1e-8);
            }
        }
        assert_eq!(t.vec_elem_bytes(), 2);
    }

    /// int8 粗排副本始终由原始 f32 量化得到，与精排副本是 f16 还是 f32 无关（逐位相同）。
    #[test]
    fn q8_comes_from_f32_regardless_of_f16() {
        let dim = 33;
        let mut a = Table::<()>::new(dim, true, false);
        let mut b = Table::<()>::new(dim, true, true);
        for i in 0..200 {
            let v = unit(i as u32 + 7, dim);
            a.upsert(row(i, "b", v.clone(), true));
            b.upsert(row(i, "b", v.clone(), true));
            let (q, s) = kernel::quantize(&v);
            let (gb, sb) = b.q8_row(i as u32).unwrap();
            assert_eq!((gb, sb.to_bits()), (&q[..], s.to_bits()));
            let (ga, sa) = a.q8_row(i as u32).unwrap();
            assert_eq!((ga, sa.to_bits()), (gb, sb.to_bits()));
        }
    }

    /// 关闭 f16 时精排副本与输入逐位相同（回到旧行为）。
    #[test]
    fn f32_mode_rows_are_bit_identical() {
        let dim = 20;
        let mut t = Table::<()>::new(dim, false, false);
        let v = unit(1, dim);
        t.upsert(row(0, "b", v.clone(), false));
        let mut scratch = Vec::new();
        assert_eq!(t.row_into(0, &mut scratch), &v[..]);
        assert_eq!(t.vec_elem_bytes(), 4);
    }

    /// 解析缓存：命中结果与未缓存逐项一致；新 blob 写入后立即失效；名单不同（含顺序、边界）不会误命中。
    #[test]
    fn resolve_blobs_cache_matches_uncached_and_invalidates() {
        let dim = 8;
        let mut t = Table::<()>::new(dim, false, false);
        let known: Vec<String> = (0..400).map(|i| format!("blob{i:04}")).collect();
        for (i, b) in known.iter().enumerate() {
            t.upsert(row(i, b, unit(i as u32, dim), false));
        }
        // 名单含重复与未知名字：输出必须与逐个查表一致（顺序、重复、忽略未知）。
        let mut names: Vec<String> = known.iter().rev().cloned().collect();
        names.push("ghost".into());
        names.push(known[7].clone());
        let expected = t.resolve_blobs_uncached(&names);
        assert_eq!(t.resolve_blobs(&names), expected);
        assert_eq!(t.resolve_blobs(&names), expected, "第二次走缓存");
        assert_eq!(t.resolve_cache.lock().unwrap().len(), 1);

        // 只改一个名字（同长度）或把边界挪一格，都必须重新解析。
        let mut other = names.clone();
        other[3] = known[0].clone();
        assert_eq!(t.resolve_blobs(&other), t.resolve_blobs_uncached(&other));
        assert_ne!(t.resolve_blobs(&other), expected);
        let mut shifted = names.clone();
        shifted[0].push('x');
        shifted[1].remove(0);
        assert_eq!(
            t.resolve_blobs(&shifted),
            t.resolve_blobs_uncached(&shifted)
        );

        // 此前未知的名字在新 blob 写入后变成已知：缓存不能再返回旧结果。
        t.upsert(row(9000, "ghost", unit(9000, dim), false));
        let after = t.resolve_blobs(&names);
        assert_eq!(after, t.resolve_blobs_uncached(&names));
        assert_eq!(after.len(), expected.len() + 1);

        // 删除 blob 的行不回收 id：解析结果不变，行集合由 blob_rows 决定。
        t.remove_blobs(&["blob0001".to_string()]);
        assert_eq!(t.resolve_blobs(&names), after);
        assert_eq!(t.resolve_blobs(&names), t.resolve_blobs_uncached(&names));
    }

    #[test]
    fn resolve_blobs_cache_skips_overlong_names() {
        let dim = 4;
        let mut t = Table::<()>::new(dim, false, false);
        for i in 0..300 {
            t.upsert(row(i, &format!("b{i:04}"), unit(i as u32, dim), false));
        }
        let mut names: Vec<String> = (0..300).map(|i| format!("b{i:04}")).collect();
        names.push("z".repeat(RESOLVE_CACHE_MAX_NAME_BYTES + 1));
        assert_eq!(t.resolve_blobs(&names).len(), 300);
        assert!(t.resolve_cache.lock().unwrap().is_empty());
        names.pop();
        assert_eq!(t.resolve_blobs(&names).len(), 300);
        assert_eq!(t.resolve_cache.lock().unwrap().len(), 1);
    }

    #[test]
    fn resolve_blobs_cache_is_bounded() {
        let dim = 4;
        let mut t = Table::<()>::new(dim, false, false);
        for i in 0..300 {
            t.upsert(row(i, &format!("b{i:04}"), unit(i as u32, dim), false));
        }
        for k in 0..(RESOLVE_CACHE_ENTRIES + 3) {
            let names: Vec<String> = (0..300 - k).map(|i| format!("b{i:04}")).collect();
            assert_eq!(t.resolve_blobs(&names), t.resolve_blobs_uncached(&names));
        }
        assert_eq!(t.resolve_cache.lock().unwrap().len(), RESOLVE_CACHE_ENTRIES);
        // 小名单与超大名单都不进缓存。
        let small: Vec<String> = (0..10).map(|i| format!("b{i:04}")).collect();
        t.resolve_blobs(&small);
        assert!(
            t.resolve_cache
                .lock()
                .unwrap()
                .iter()
                .all(|e| e.count >= RESOLVE_CACHE_MIN_NAMES)
        );
    }
}
