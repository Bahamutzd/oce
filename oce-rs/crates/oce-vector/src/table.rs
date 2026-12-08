//! 内存向量表：分段连续存储（行主序、已 L2 归一化）+ blob 倒排。
//!
//! - 精排向量副本默认以 f16 存储（`OCE_VECTOR_F16=off` 回到 f32），计算时批量转回 f32；
//! - 向量放进若干固定行数的大段 `Vec<f32>`：扫描是顺序内存访问，且增长时不会整体搬迁几百 MB；
//! - blob_name 只在入口处一次性映射成 `u32` blob id，扫描过程不再做字符串哈希/比较；
//! - 每个 blob 维护其行号列表（倒排），scope 过滤 = 把这些行置位到行位图；
//! - 删除用 swap-remove（把末行搬进空位并修正索引），不留墓碑，扫描区间始终稠密。

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

use half::f16;
use half::slice::HalfFloatSliceExt;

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
}

/// 估算内存占用用：每行元数据的字节数。
pub(crate) trait RowMeta {
    fn est_bytes(&self) -> usize;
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
}
