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

//! Run alone with `cargo test --release -p cayenne --lib small_file_merge_cpu -- --ignored --nocapture`.
//! The same committed inputs feed every pass. Time through the last upload, before publication.

use super::*;
use crate::metadata::CompressionStrategy;
use arrow::array::StringBuilder;
use datafusion::prelude::{col, lit};
use std::time::Instant;
use vortex::VortexSessionDefault;
use vortex::file::OpenOptionsSessionExt;
use vortex_session::VortexSession;

const FILES: u64 = 32;
const ROWS_PER_FILE: u64 = 73_728;
const ROWS: u64 = FILES * ROWS_PER_FILE;
const ROUNDS: usize = 3;

fn logs(schema: &SchemaRef, run: u64) -> RecordBatch {
    let mut scopes = StringBuilder::new();
    let mut bodies = StringBuilder::new();
    let mut severity = StringBuilder::new();
    let mut attributes = StringBuilder::new();
    let mut timestamps =
        TimestampNanosecondArray::builder(usize::try_from(ROWS_PER_FILE).expect("rows"));
    for row in 0..ROWS_PER_FILE {
        // Interleave runs within every tenant so their time ranges overlap.
        let tenant = row % 64;
        let id = row * FILES + run;
        let trace = hash_index::hash_key_128(&id.to_le_bytes());
        let request = hash_index::hash_key_128(&trace.to_le_bytes());
        let item = hash_index::hash_key_128(&request.to_le_bytes());
        let elapsed = item % 100_000;
        let (status, level) = match trace % 20 {
            0 => (503, "ERROR"),
            1 | 2 => (404, "WARN"),
            _ => (200, "INFO"),
        };
        scopes.append_value(format!("tenant-{tenant:02}"));
        timestamps.append_value(i64::try_from(id * 1_500_000).expect("time within the hour"));
        bodies.append_value(format!(
            "completed GET /api/v1/items/{item:032x} status={status} duration_us={elapsed} request_id={request:032x} trace_id={trace:032x} upstream=inventory"
        ));
        severity.append_value(level);
        // Only the merged head, sorted by tenant, has a majority of rows with zone.
        let zone = if tenant < 16 { r#","zone":"west""# } else { "" };
        let retry = if request.is_multiple_of(5) {
            r#","retry":true"#
        } else {
            ""
        };
        attributes.append_value(format!(
            r#"{{"method":"GET","status":{status},"duration_us":{elapsed},"service":"inventory","host":"node-{}","bytes":{}{zone}{retry}}}"#,
            request % 128, trace % 1_000_000
        ));
    }
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(scopes.finish()),
            Arc::new(timestamps.finish()),
            Arc::new(bodies.finish()),
            Arc::new(severity.finish()),
            Arc::new(attributes.finish()),
        ],
    )
    .expect("log batch")
}

async fn inputs() -> PlacedTable {
    let schema = Arc::new(Schema::new(vec![
        Field::new("scope_name", DataType::Utf8, false),
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, None),
            false,
        ),
        Field::new("body", DataType::Utf8, false),
        Field::new("severity_text", DataType::Utf8, false),
        Field::new("attributes", DataType::Utf8, false),
    ]));
    let placed = PlacedTable::with_partition_key(
        "logs",
        VortexConfig {
            sort_columns: vec!["scope_name".into(), "timestamp".into()],
            ..one_file_per_append()
        },
        Arc::clone(&schema),
        vec![PartitionKeyField {
            name: "hour".into(),
            expression: "date_trunc('hour', timestamp)".into(),
            expr: datafusion::functions::expr_fn::date_trunc(lit("hour"), col("timestamp")),
        }],
    )
    .await;
    // Appends can schedule their own merge even with the periodic worker idle.
    let guard = placed.provider.compaction_lock.write().await;
    for run in 0..FILES {
        insert_batch(&placed.provider, logs(&schema, run)).await;
    }
    release_compaction_quiet(&placed.provider, guard).await;
    placed
}

fn process_cpu() -> f64 {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: RUSAGE_SELF fills the entire rusage on success.
    let usage = unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()), 0);
        usage.assume_init()
    };
    let seconds = |t: libc::timeval| {
        Duration::new(
            u64::try_from(t.tv_sec).expect("seconds"),
            u32::try_from(t.tv_usec).expect("micros") * 1000,
        )
        .as_secs_f64()
    };
    seconds(usage.ru_utime) + seconds(usage.ru_stime)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Default,
    NoJsonKeys,
    Zstd,
}

async fn check_files(
    provider: &CayenneTableProvider,
    snapshot: &str,
    files: &[(String, u64)],
    keys: usize,
) {
    use json_shred::JsonAnswer::{Int, Str};
    let expected = [
        ("method", Str),
        ("status", Int),
        ("duration_us", Int),
        ("service", Str),
        ("host", Str),
        ("bytes", Int),
        ("zone", Str),
    ];
    let session = VortexSession::default();
    let mut rows = 0;
    for (name, size) in files {
        let bytes = provider
            .read_data_file_bytes(snapshot, name)
            .await
            .expect("read Vortex file");
        assert_eq!(bytes.len() as u64, *size);
        let file = session
            .open_options()
            .open_buffer(bytes)
            .expect("open Vortex file");
        rows += file.row_count();
        let fields = file.dtype().as_struct_fields();
        // Each common key has a stored text column and a typed answer.
        assert_eq!(fields.nfields(), 5 + keys * 2, "{:?}", fields.names());
        for field in provider.table_schema().fields() {
            assert!(fields.find(field.name()).is_some(), "{}", field.name());
        }
        for &(key, answer) in &expected[..keys] {
            let text = json_shred::hidden_column_name("attributes", key);
            let typed = json_shred::hidden_answer_column_name("attributes", key, answer);
            assert!(fields.find(&text).is_some(), "{text}");
            assert!(fields.find(&typed).is_some(), "{typed}");
        }
    }
    assert_eq!(rows, ROWS);
}

#[derive(Clone, Copy, Default)]
struct Sample {
    cpu: f64,
    wall: f64,
}

fn spread(values: [f64; ROUNDS]) -> String {
    let mean = values.iter().sum::<f64>() / f64::from(u32::try_from(ROUNDS).expect("rounds"));
    let min = values.into_iter().fold(f64::INFINITY, f64::min);
    let max = values.into_iter().fold(0.0, f64::max);
    format!("{mean:.5} [{min:.5}, {max:.5}]")
}

async fn check_merge_plan(
    provider: &CayenneTableProvider,
    snapshot: &str,
    files: &CapturedSnapshotFiles,
) {
    let ordering = SortedScanOrdering::Runs {
        order: provider
            .sorted_file_order(&provider.table_schema())
            .expect("sort order"),
        max_partitions: crate::provider::sorted_runs::MAX_REWRITE_SORTED_RUNS,
    };
    let (plans, _, _) = provider
        .plan_subset_merge_groups(
            &provider.create_compaction_session_context().state(),
            snapshot,
            &ordering,
            &provider.subset_rewrite_order(),
            std::slice::from_ref(files),
        )
        .await
        .expect("plan the merge");
    assert_eq!(plans[0].name(), "SortPreservingMergeExec");
    assert!(
        !plan_sorts(&plans[0]),
        "every input must already be a sorted run"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark using process-wide CPU time"]
async fn small_file_merge_cpu() {
    let placed = inputs().await;
    let provider = &placed.provider;
    let listed = list_current(provider).await;
    let pick = whole_set(&listed.files);
    let (files, _, _) = provider
        .committed_rows_named(&listed.snapshot_id, &pick.paths, &[])
        .await
        .expect("capture files")
        .expect("all files committed");
    assert_eq!(files.files.len() as u64, FILES);
    assert!(files.files.iter().all(|f| file_partition_tags(f).is_some()));
    assert!(provider.passes_stay_within_one_merge());
    // Keep host CPU pressure from changing the number of writers between arms.
    provider.test_merge_groups.store(1, Ordering::Release);
    check_files(provider, &listed.snapshot_id, &listed.files, 6).await;
    check_merge_plan(provider, &listed.snapshot_id, &files).await;
    println!(
        "input files={FILES} rows={ROWS} bytes={} stored_keys=6 plan=SortPreservingMergeExec",
        pick.total_bytes
    );
    let mb = f64::from(u32::try_from(pick.total_bytes).expect("input bytes")) / 1e6;
    let millions = f64::from(u32::try_from(ROWS).expect("input rows")) / 1e6;
    let arms = [Arm::Default, Arm::NoJsonKeys, Arm::Zstd];
    let mut samples = [arms.map(|_| Sample::default()); ROUNDS];
    for (round, results) in samples.iter_mut().enumerate() {
        for offset in 0..arms.len() {
            let index = (round + offset) % arms.len();
            let arm = arms[index];
            let mut writer = provider.clone_for_write();
            writer.test_skip_json_shred = arm == Arm::NoJsonKeys;
            let mut config = provider.context.config().clone();
            if arm == Arm::Zstd {
                config.compression_strategy = CompressionStrategy::Zstd;
            }
            writer.context = CayenneContext::new(
                &config,
                Arc::clone(provider.context.runtime_env()),
                provider.table_name(),
            );
            let output = uuid::Uuid::now_v7().to_string();
            let pass = SubsetEncode {
                tier: pick.tier,
                picked_files: files.clone(),
                picked_bytes: pick.total_bytes,
                picked_row_count: Some(ROWS),
                positions_applied: 0,
                scan_snapshot_id: &listed.snapshot_id,
                new_snapshot_id: &output,
            };
            let start_cpu = process_cpu();
            let start = Instant::now();
            let result = writer.encode_subset_rewrite(pass).await.expect("merge");
            let wall = start.elapsed().as_secs_f64();
            let cpu = process_cpu() - start_cpu;
            assert_eq!(result.rows_written, ROWS);
            let outputs = writer.uncommitted_files.files(&output);
            let bytes = outputs.iter().map(|(_, size)| size).sum::<u64>();
            let keys = if arm == Arm::NoJsonKeys { 0 } else { 7 };
            check_files(&writer, &output, &outputs, keys).await;
            println!(
                "round={} {arm:?} files={} bytes={bytes} stored_keys={keys} wall_s={wall:.5} cpu_s={cpu:.5} cpu_s/MB={:.5} cpu_s/Mrows={:.5}",
                round + 1,
                outputs.len(),
                cpu / mb,
                cpu / millions
            );
            results[index] = Sample { cpu, wall };
            writer
                .discard_uncommitted_snapshot(&output)
                .await
                .expect("release output");
        }
    }
    println!("mean [min, max], n={ROUNDS}, MB=1000000 bytes");
    let baseline = samples.iter().map(|round| round[0].cpu).sum::<f64>();
    for (index, arm) in arms.into_iter().enumerate() {
        let runs = samples.map(|round| round[index]);
        let delta = 100.0 * (runs.iter().map(|s| s.cpu).sum::<f64>() / baseline - 1.0);
        println!(
            "{arm:?} wall_s={} cpu_s={} cpu_s/MB={} cpu_s/Mrows={} cpu_delta={delta:+.2}%",
            spread(runs.map(|s| s.wall)),
            spread(runs.map(|s| s.cpu)),
            spread(runs.map(|s| s.cpu / mb)),
            spread(runs.map(|s| s.cpu / millions))
        );
    }
}
