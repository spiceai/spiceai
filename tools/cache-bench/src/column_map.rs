/*
Copyright 2024-2026 The Spice.ai OSS Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

     https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

//! The byte ranges of each top-level column of a Vortex file, read from its
//! footer: every segment is assigned to the struct field it sits under (its
//! data, zone maps and dictionaries); segments under no field are `other`.
//! Used by column-aware completion and by `cache-bench columns`.

use std::collections::BTreeSet;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use vortex::VortexSessionDefault;
use vortex::file::OpenOptionsSessionExt;
use vortex::layout::{LayoutChildType, LayoutRef};
use vortex::session::VortexSession;

/// Byte ranges of one file, per column.
#[derive(Debug, Clone)]
pub struct ColumnMap {
    /// Column names, in schema order.
    pub names: Vec<String>,
    /// Sorted, merged byte ranges per column (same order as `names`).
    pub ranges: Vec<Vec<Range<u64>>>,
    /// Segments under no column (file-level metadata).
    pub other: Vec<Range<u64>>,
    /// Bytes after the last segment: the footer and postscript.
    pub tail: Range<u64>,
    /// Zone-map (per-chunk statistics) segments, sorted and merged: segments
    /// under a layout child named `zones`, of any column. They also count in
    /// their column's `ranges`.
    pub stats: Vec<Range<u64>>,
    /// Every column range, sorted by start, with its column index (lookup).
    flat: Vec<(u64, u64, usize)>,
}

fn merge(mut v: Vec<Range<u64>>) -> Vec<Range<u64>> {
    v.sort_by_key(|r| r.start);
    let mut out: Vec<Range<u64>> = Vec::with_capacity(v.len());
    for r in v {
        match out.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => out.push(r),
        }
    }
    out
}

/// One segment: its id, the column it sits under, and whether it sits under a
/// zone map.
type Assigned = (u32, Option<usize>, bool);

fn walk(
    layout: &LayoutRef,
    col: Option<usize>,
    zones: bool,
    names: &mut Vec<String>,
    out: &mut Vec<Assigned>,
) -> Result<()> {
    for sid in layout.segment_ids() {
        out.push((*sid, col, zones));
    }
    for slot in 0..layout.nslots() {
        let Some(child) = layout.slot(slot)? else {
            continue;
        };
        let c = match (col, layout.slot_type(slot)) {
            (None, Some(LayoutChildType::Field(name))) => {
                let name = name.to_string();
                Some(names.iter().position(|n| *n == name).unwrap_or_else(|| {
                    names.push(name);
                    names.len() - 1
                }))
            }
            _ => col,
        };
        let z = zones || matches!(layout.slot_type(slot), Some(LayoutChildType::Auxiliary(n)) if &*n == "zones");
        walk(&child, c, z, names, out)?;
    }
    Ok(())
}

impl ColumnMap {
    /// Reads the footer of `path` through `store` (an object of `size` bytes).
    pub async fn read(store: &Arc<dyn ObjectStore>, path: &Path, size: u64) -> Result<Self> {
        let file = VortexSession::default()
            .open_options()
            .with_file_size(size)
            .open_object_store(store, path.clone())
            .await
            .with_context(|| format!("opening the footer of {path}"))?;
        let footer = file.footer();
        let segs = footer.segment_map();
        let mut names = Vec::new();
        let mut assigned = Vec::new();
        walk(footer.layout(), None, false, &mut names, &mut assigned)?;
        let mut per: Vec<Vec<Range<u64>>> = vec![Vec::new(); names.len()];
        let mut other = Vec::new();
        let mut stats = Vec::new();
        let mut last_end = 0;
        for (sid, col, zones) in assigned {
            let Some(spec) = segs.get(usize::try_from(sid)?) else {
                continue;
            };
            let r = spec.byte_range();
            last_end = last_end.max(r.end);
            if zones {
                stats.push(r.clone());
            }
            match col {
                Some(c) => per[c].push(r),
                None => other.push(r),
            }
        }
        // Segments the layout tree does not reference (none expected) count as other.
        let referenced: BTreeSet<u64> = per.iter().flatten().chain(other.iter()).map(|r| r.start).collect();
        for s in segs.iter() {
            let r = s.byte_range();
            last_end = last_end.max(r.end);
            if !referenced.contains(&r.start) {
                other.push(r);
            }
        }
        let ranges: Vec<Vec<Range<u64>>> = per.into_iter().map(merge).collect();
        let mut flat: Vec<(u64, u64, usize)> =
            ranges.iter().enumerate().flat_map(|(c, v)| v.iter().map(move |r| (r.start, r.end, c))).collect();
        flat.sort_unstable();
        Ok(Self {
            names,
            ranges,
            other: merge(other),
            tail: last_end.min(size)..size,
            stats: merge(stats),
            flat,
        })
    }

    /// The column whose bytes contain `offset`, if any.
    pub fn column_at(&self, offset: u64) -> Option<usize> {
        let i = self.flat.partition_point(|(s, _, _)| *s <= offset);
        let (s, e, c) = *self.flat.get(i.checked_sub(1)?)?;
        (s <= offset && offset < e).then_some(c)
    }

    /// The columns with a byte in `r`, and for each the indices (into its
    /// `ranges`) of the ranges `r` overlaps.
    pub fn columns_in(&self, r: &Range<u64>) -> Vec<(usize, Range<usize>)> {
        let mut out: Vec<(usize, Range<usize>)> = Vec::new();
        let i = self.flat.partition_point(|(_, e, _)| *e <= r.start);
        for (s, _, c) in self.flat[i..].iter().take_while(|(s, _, _)| *s < r.end) {
            let idx = self.ranges[*c].partition_point(|x| x.start < *s);
            match out.iter_mut().find(|(oc, _)| oc == c) {
                Some((_, span)) => {
                    span.start = span.start.min(idx);
                    span.end = span.end.max(idx + 1);
                }
                None => out.push((*c, idx..idx + 1)),
            }
        }
        out
    }

    /// Whether any byte of `r` belongs to one of `cols`.
    pub fn touches(&self, r: &Range<u64>, cols: &BTreeSet<usize>) -> bool {
        let i = self.flat.partition_point(|(_, e, _)| *e <= r.start);
        self.flat[i..]
            .iter()
            .take_while(|(s, _, _)| *s < r.end)
            .any(|(_, _, c)| cols.contains(c))
    }

    /// What column-aware completion fetches: the ranges of `cols`, the
    /// file-level metadata and the footer, merged.
    pub fn plan(&self, cols: &BTreeSet<usize>) -> Vec<Range<u64>> {
        let mut v: Vec<Range<u64>> = cols.iter().filter_map(|c| self.ranges.get(*c)).flatten().cloned().collect();
        v.extend(self.other.iter().cloned());
        if !self.tail.is_empty() {
            v.push(self.tail.clone());
        }
        merge(v)
    }
}

/// Bytes of the `block`-aligned blocks that cover `ranges`.
pub fn block_bytes(ranges: &[Range<u64>], block: u64, size: u64) -> u64 {
    let mut blocks = BTreeSet::new();
    for r in ranges.iter().filter(|r| !r.is_empty()) {
        blocks.extend((r.start / block)..=((r.end - 1) / block));
    }
    blocks.iter().map(|b| ((b + 1) * block).min(size) - b * block).sum()
}

/// `cache-bench columns`: per-column bytes of a table, and what column-aware
/// completion would keep for a set of columns.
pub async fn report(data_dir: PathBuf, table: &str, cols: &[String], block_kb: u64) -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&data_dir)?);
    let dir = data_dir.join(table);
    let mut files: Vec<(String, u64)> = std::fs::read_dir(&dir)?
        .filter_map(std::result::Result::ok)
        .filter(|e| e.path().extension().is_some_and(|x| x == "vortex"))
        .map(|e| Ok((e.file_name().to_string_lossy().to_string(), e.metadata()?.len())))
        .collect::<Result<_>>()?;
    files.sort();
    let block = block_kb * 1024;
    let mut totals: Vec<(String, u64)> = Vec::new();
    let (mut size_all, mut other_all, mut tail_all, mut plan_raw, mut plan_blocks) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let (mut stats_all, mut stats_ranges, mut stats_blocks) = (0u64, 0usize, 0u64);
    for (name, size) in &files {
        let map = ColumnMap::read(&store, &Path::from(format!("{table}/{name}")), *size).await?;
        size_all += size;
        other_all += map.other.iter().map(|r| r.end - r.start).sum::<u64>();
        tail_all += map.tail.end - map.tail.start;
        stats_all += map.stats.iter().map(|r| r.end - r.start).sum::<u64>();
        stats_ranges += map.stats.len();
        let mut protected = map.stats.clone();
        protected.push(map.tail.clone());
        stats_blocks += block_bytes(&protected, block, *size);
        for (i, n) in map.names.iter().enumerate() {
            let b: u64 = map.ranges[i].iter().map(|r| r.end - r.start).sum();
            match totals.iter_mut().find(|(t, _)| t == n) {
                Some(t) => t.1 += b,
                None => totals.push((n.clone(), b)),
            }
        }
        let set: BTreeSet<usize> =
            cols.iter().filter_map(|c| map.names.iter().position(|n| n == c)).collect();
        let plan = map.plan(&set);
        plan_raw += plan.iter().map(|r| r.end - r.start).sum::<u64>();
        plan_blocks += block_bytes(&plan, block, *size);
        let runs: usize = set.iter().map(|c| map.ranges[*c].len()).sum();
        println!("file {name} size {size} columns {} ranges-of-selected {runs}", map.names.len());
    }
    #[expect(clippy::cast_precision_loss, reason = "display")]
    let mib = |v: u64| v as f64 / 1_048_576.0;
    #[expect(clippy::cast_precision_loss, reason = "display")]
    let share = |v: u64| 100.0 * v as f64 / size_all as f64;
    println!("table {table}: {} files, {:.1} MiB", files.len(), mib(size_all));
    for (n, b) in &totals {
        println!("  column {n}: {:.1} MiB ({:.1} %)", mib(*b), share(*b));
    }
    println!(
        "  other (file-level segments): {:.1} MiB; footers: {:.1} MiB; zone maps: {:.1} MiB in {} ranges ({:.1} MiB in {block_kb} KiB blocks with the footers)",
        mib(other_all),
        mib(tail_all),
        mib(stats_all),
        stats_ranges,
        mib(stats_blocks)
    );
    if !cols.is_empty() {
        println!(
            "selected {cols:?} + metadata + footers: {:.1} MiB raw ({:.1} %), {:.1} MiB in {block_kb} KiB blocks ({:.1} %)",
            mib(plan_raw),
            share(plan_raw),
            mib(plan_blocks),
            share(plan_blocks)
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_bytes_counts_each_block_once_and_clips_the_last() {
        assert_eq!(block_bytes(&[0..10, 5..20, 30..31], 16, 40), 16 + 16);
        assert_eq!(block_bytes(&[33..40, 34..35], 16, 40), 8);
        assert_eq!(block_bytes(&[], 16, 40), 0);
    }

    #[test]
    fn merge_joins_overlapping_and_adjacent_ranges() {
        assert_eq!(merge(vec![5..7, 0..2, 2..3, 6..9]), vec![0..3, 5..9]);
    }
}
