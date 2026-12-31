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

//! Maintain counts by two string dimensions (for example scope and severity)
//! on writes once queries repeatedly count those dimensions in a time range.
//! The immutable file is the unit of maintenance. Only files actually named
//! by a scan, wholly in range and with no deleted rows, can contribute. Thus
//! staging, a retry, snapshot replacement and retention need no notification.
//! An old file or one staged on a different instance takes the usual path.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use arrow::array::BooleanArray;
use arrow::compute::{cast, filter_record_batch};
use arrow_schema::DataType;
use datafusion::logical_expr::Operator;
use datafusion_common::ScalarValue;
use datafusion_execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion_physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal};
use datafusion_physical_expr::utils::{collect_columns, conjunction, reassign_expr_columns};
use vortex_datafusion::VortexWriteObserver;

use super::{
    Arc, EntryKey, FileAggregateCache, HashMap, MAX_ENTRY_BYTES, MAX_FILL_BUFFER_BYTES, Mutex,
    Ordering, Path, PhysicalExprRef, RecordBatch, SchemaRef, entry_bytes, file_name, fmt, total,
};
use crate::maintained_aggregate::file_counts::FileCounts;

type Dimensions = [String; 2];

/// Match the predicate cache's idle period. An infrequent dashboard can still
/// fill on read without charging all writes between visits.
const WRITE_IDLE: Duration = Duration::from_mins(15);

/// What this query asks of a shared count view.
#[derive(Clone, Debug)]
pub(crate) struct Window {
    pub(super) columns: Dimensions,
    schema: SchemaRef,
    predicate: PhysicalExprRef,
    group: Option<usize>,
}

fn equality(expr: &PhysicalExprRef) -> bool {
    expr.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
        *binary.op() == Operator::Eq
            && binary.left().is::<Column>()
            && binary.right().is::<Literal>()
    })
}

fn membership(expr: &PhysicalExprRef) -> bool {
    equality(expr)
        || expr.downcast_ref::<InListExpr>().is_some_and(|list| {
            list.expr().is::<Column>() && list.list().iter().all(|item| item.is::<Literal>())
        })
        || expr.downcast_ref::<BinaryExpr>().is_some_and(|binary| {
            *binary.op() == Operator::Or && membership(binary.left()) && membership(binary.right())
        })
}

impl Window {
    pub(crate) fn new(
        schema: &SchemaRef,
        group: Option<&str>,
        fixed: &[PhysicalExprRef],
    ) -> Option<Self> {
        if !fixed.iter().any(equality) || !fixed.iter().all(membership) {
            return None;
        }
        let predicate = conjunction(fixed.iter().cloned());
        let mut names = Vec::new();
        for column in collect_columns(&predicate) {
            if schema.index_of(column.name()).ok()? != column.index() {
                return None;
            }
            names.push(column.name().to_owned());
        }
        names.extend(group.map(str::to_owned));
        names.sort_unstable();
        names.dedup();
        let columns: Dimensions = names.try_into().ok()?;
        let group = group.and_then(|name| columns.iter().position(|col| col == name));
        let schema = Arc::new(
            schema
                .project(&[
                    schema.index_of(&columns[0]).ok()?,
                    schema.index_of(&columns[1]).ok()?,
                ])
                .ok()?,
        );
        if !schema
            .fields()
            .iter()
            .all(|f| matches!(f.data_type(), DataType::Utf8 | DataType::Utf8View))
        {
            return None;
        }
        let predicate = reassign_expr_columns(predicate, &schema).ok()?;
        Some(Self {
            columns,
            schema,
            predicate,
            group,
        })
    }

    /// Reapply every non-range conjunct to the group keys. A final COUNT
    /// merges partial counts, so even a total can consume multiple groups.
    pub(super) fn select(
        &self,
        batch: &RecordBatch,
        output: &SchemaRef,
    ) -> Option<Arc<[RecordBatch]>> {
        let keys = RecordBatch::try_new(
            Arc::clone(&self.schema),
            vec![
                cast(batch.column(0), self.schema.field(0).data_type()).ok()?,
                cast(batch.column(1), self.schema.field(1).data_type()).ok()?,
            ],
        )
        .ok()?;
        let values = self
            .predicate
            .evaluate(&keys)
            .ok()?
            .into_array(keys.num_rows())
            .ok()?;
        let mask = values.as_any().downcast_ref::<BooleanArray>()?;
        let selected = filter_record_batch(batch, mask).ok()?;
        let Some(group) = self.group else {
            return total(output, &[selected], 2);
        };
        let group = cast(selected.column(group), output.field(0).data_type()).ok()?;
        let result = RecordBatch::try_new(
            Arc::clone(output),
            vec![group, Arc::clone(selected.column(2))],
        )
        .ok()?;
        Some(Arc::from([result]))
    }
}

/// Bound the extra work of a write regardless of how many queries a table
/// sees. A pair has to recur before it costs anything on the write path.
#[derive(Default)]
pub(super) struct Windows(VecDeque<Candidate>);

#[derive(Clone)]
struct Candidate {
    columns: Dimensions,
    id: u64,
    state: Admission,
    used: Instant,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Admission {
    SeenOnce,
    Recurring,
    OfferedToWriter,
}

impl Windows {
    pub(super) fn observe(&mut self, columns: &Dimensions, last_id: &mut u64) -> Option<u64> {
        if let Some(index) = self.0.iter().position(|v| v.columns == *columns) {
            let mut view = self.0.remove(index)?;
            if view.state == Admission::SeenOnce {
                view.state = Admission::Recurring;
            }
            view.used = Instant::now();
            let id = (view.state == Admission::OfferedToWriter).then_some(view.id);
            self.0.push_front(view);
            return id;
        }
        *last_id += 1;
        self.0.push_front(Candidate {
            columns: columns.clone(),
            id: *last_id,
            state: Admission::SeenOnce,
            used: Instant::now(),
        });
        // Keep the identities of admitted views through one-off queries.
        self.0.truncate(32);
        None
    }
}

impl FileAggregateCache {
    pub(crate) fn write_observer(
        self: &Arc<Self>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Option<Arc<dyn VortexWriteObserver>> {
        let views: Vec<_> = self
            .seen
            .lock()
            .windows
            .0
            .iter_mut()
            .filter(|view| view.state != Admission::SeenOnce && view.used.elapsed() <= WRITE_IDLE)
            // At most two extra groupings per row, independent of query diversity.
            .take(2)
            .map(|view| {
                view.state = Admission::OfferedToWriter;
                view.clone()
            })
            .collect();
        (!views.is_empty()).then(|| {
            Arc::new(Observer {
                cache: Arc::clone(self),
                views,
                memory: MemoryConsumer::new("Cayenne window counts").register(pool),
                files: Mutex::default(),
                staged: Mutex::default(),
            }) as Arc<dyn VortexWriteObserver>
        })
    }
}

struct Observer {
    cache: Arc<FileAggregateCache>,
    views: Vec<Candidate>,
    memory: MemoryReservation,
    files: Mutex<HashMap<Path, Pending>>,
    staged: Mutex<Staged>,
}

/// The writer reports file sizes only after the whole write. Keep just
/// compacted batches in the meantime, bounded across all rolled files.
#[derive(Default)]
struct Staged {
    entries: HashMap<Path, Encoded>,
    bytes: usize,
}

struct Encoded {
    memory: MemoryReservation,
    entries: Vec<(u64, RecordBatch, usize)>,
}

struct Pending {
    memory: MemoryReservation,
    rows: u64,
    views: Vec<Option<FileCounts>>,
}

impl fmt::Debug for Observer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WindowCounts")
            .field("views", &self.views.len())
            .finish_non_exhaustive()
    }
}

impl VortexWriteObserver for Observer {
    fn batch_written(&self, path: &Path, offset: u64, batch: &RecordBatch) {
        // Each shard writes a different file. Don't serialize their deltas.
        let previous = self.files.lock().remove(path);
        let mut pending = if let Some(pending) = previous {
            pending
        } else {
            // Charge each shard while it builds groups, including scratch space
            // for reducing a batch and materializing the result. A refusal must
            // leave the write alone and the whole file on the scan path.
            let memory = self.memory.new_empty();
            if offset != 0
                || memory
                    .try_grow(2 * MAX_ENTRY_BYTES * self.views.len())
                    .is_err()
            {
                return;
            }
            Pending {
                memory,
                rows: 0,
                views: self
                    .views
                    .iter()
                    .map(|view| FileCounts::new(&view.columns, MAX_ENTRY_BYTES))
                    .collect(),
            }
        };
        if offset != pending.rows {
            return;
        }
        for view in &mut pending.views {
            if let Some(counts) = view
                && counts.append(batch).is_none()
            {
                *view = None;
            }
        }
        pending.rows += batch.num_rows() as u64;
        self.files.lock().insert(path.clone(), pending);
    }

    fn file_staged(&self, path: &Path, footer: &vortex::file::Footer) {
        let Some(file) = self.files.lock().remove(path) else {
            return;
        };
        if file.rows != footer.row_count() {
            return;
        }
        let mut entries = Vec::new();
        let mut bytes = 0;
        for (candidate, view) in self.views.iter().zip(file.views) {
            let Some(batch) = view.and_then(FileCounts::finish) else {
                continue;
            };
            let size = entry_bytes(batch.schema_ref(), std::slice::from_ref(&batch));
            if size <= MAX_ENTRY_BYTES {
                bytes += size;
                entries.push((candidate.id, batch, size));
            }
        }
        if entries.is_empty() {
            return;
        }
        file.memory.resize(bytes);
        let mut staged = self.staged.lock();
        if staged.bytes + bytes <= MAX_FILL_BUFFER_BYTES {
            staged.bytes += bytes;
            staged.entries.insert(
                path.clone(),
                Encoded {
                    memory: file.memory,
                    entries,
                },
            );
        }
    }

    fn file_written(
        &self,
        path: &Path,
        size: u64,
        footer: &vortex::file::Footer,
        _: Option<&[ScalarValue]>,
        _: Option<u128>,
        _: Option<&str>,
    ) {
        // Some writers only report the completed file.
        self.file_staged(path, footer);
        let file = {
            let mut staged = self.staged.lock();
            let Some(file) = staged.entries.remove(path) else {
                return;
            };
            staged.bytes -= file.memory.size();
            file
        };
        // An upload can still be abandoned before commit. Protect used
        // entries until a scan actually sees this file and promotes it.
        for (id, batch, bytes) in file.entries {
            let key = EntryKey {
                cache: self.cache.id,
                name: Arc::from(file_name(path)),
                size,
                deletions: None,
                shape: id,
            };
            if self
                .cache
                .store
                .lock()
                .insert_unused(key, Arc::from([batch]), bytes)
            {
                self.cache.counters.inserts.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}
