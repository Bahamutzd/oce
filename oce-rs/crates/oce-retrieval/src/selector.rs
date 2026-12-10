//! 覆盖度优先的最终选择器（对应 Python `selector/coverage_selector.py`）。

use std::collections::{HashMap, HashSet};

use oce_core::errors::{OceError, OceResult};
use oce_core::search::SearchHit;

pub type HitKey = (String, String, u32, u32, String);

/// 同一处源码出现位置的去重键（与 `SearchHit::key` 一致，但自有所有权便于放进集合）。
pub fn search_hit_key(hit: &SearchHit) -> HitKey {
    let (blob, path, start, end, discriminator) = hit.key();
    (
        blob.to_owned(),
        path.to_owned(),
        start,
        end,
        discriminator.to_owned(),
    )
}

#[derive(Debug, Clone)]
pub struct CoverageSelector {
    pub max_per_path: usize,
    pub max_chars: usize,
    pub overlap_threshold: f64,
}

impl CoverageSelector {
    pub fn new(max_per_path: usize, max_chars: usize, overlap_threshold: f64) -> OceResult<Self> {
        if max_per_path < 1 {
            return Err(OceError::domain("max_per_path must be positive"));
        }
        if max_chars < 1 {
            return Err(OceError::domain("max_chars must be positive"));
        }
        if !(0.0..=1.0).contains(&overlap_threshold) {
            return Err(OceError::domain(
                "overlap_threshold must be between zero and one",
            ));
        }
        Ok(Self {
            max_per_path,
            max_chars,
            overlap_threshold,
        })
    }

    /// 两轮贪心：第一轮每个文件至多取 1 段保证覆盖度，第二轮再补同文件的其它段。
    /// 字符预算是硬限制（放不下的大片段跳过，继续尝试后面的小片段；首段除外，保证非空）；
    /// `top_k` 是软上限，实际数量受预算与文件数约束。
    pub fn select(&self, hits: &[SearchHit], top_k: usize) -> Vec<SearchHit> {
        self.select_after(&[], hits, top_k)
    }

    /// 在已选结果 `kept` 之后，按与 [`CoverageSelector::select`] 相同的规则（两轮、单文件上限、重叠、字符预算、
    /// `top_k`）继续从 `hits` 里补选；`kept` 原样保留在最前面，不会被挤掉。`kept` 为空时等同 `select`。
    pub fn select_after(
        &self,
        kept: &[SearchHit],
        hits: &[SearchHit],
        top_k: usize,
    ) -> Vec<SearchHit> {
        if top_k == 0 || hits.is_empty() {
            return kept.to_vec();
        }
        let mut selected: Vec<SearchHit> = kept.to_vec();
        let mut path_counts: HashMap<&str, usize> = HashMap::new();
        let mut seen: HashSet<HitKey> = HashSet::new();
        let mut used_chars = 0usize;
        for hit in kept {
            *path_counts.entry(hit.path.as_str()).or_insert(0) += 1;
            seen.insert(search_hit_key(hit));
            used_chars += hit.content.chars().count();
        }

        for prefer_new_path in [true, false] {
            for hit in hits {
                if selected.len() >= top_k {
                    break;
                }
                let count = path_counts.get(hit.path.as_str()).copied().unwrap_or(0);
                if prefer_new_path != (count == 0) || count >= self.max_per_path {
                    continue;
                }
                let key = search_hit_key(hit);
                if seen.contains(&key) || self.overlaps_selected(hit, &selected) {
                    continue;
                }
                let hit_chars = hit.content.chars().count();
                if !selected.is_empty() && used_chars + hit_chars > self.max_chars {
                    continue;
                }
                selected.push(hit.clone());
                seen.insert(key);
                *path_counts.entry(hit.path.as_str()).or_insert(0) += 1;
                used_chars += hit_chars;
            }
        }
        selected
    }

    /// `candidate` 与 `selected` 里同文件的某段重叠比例达到 `overlap_threshold`。
    pub fn overlaps_selected(&self, candidate: &SearchHit, selected: &[SearchHit]) -> bool {
        selected
            .iter()
            .filter(|hit| hit.path == candidate.path)
            .any(|hit| {
                let overlap = (hit.end_line.min(candidate.end_line) as i64
                    - hit.start_line.max(candidate.start_line) as i64
                    + 1)
                .max(0);
                let shorter = (hit.end_line as i64 - hit.start_line as i64 + 1)
                    .min(candidate.end_line as i64 - candidate.start_line as i64 + 1)
                    .max(1);
                overlap as f64 / shorter as f64 >= self.overlap_threshold
            })
    }
}
