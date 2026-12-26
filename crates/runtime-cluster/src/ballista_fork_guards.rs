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

//! Guards for the planner, shuffle and executor patches Spice carries on
//! `spiceai/datafusion-ballista` (see `docs/dev/fork_patches.md`). The scheduler's
//! are in `shared_job_state::tests::scheduler_guards`.

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};

fn keys(values: std::ops::Range<i64>) -> RecordBatch {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let values = Int64Array::from_iter_values(values);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(values)]).expect("batch matches schema")
}

mod planner {
    use std::sync::Arc;

    use ballista_core::extension::{SessionConfigExt, SessionConfigHelperExt};
    use ballista_scheduler::planner::{DefaultDistributedPlanner, DistributedPlanner};
    use datafusion::common::JoinType;
    use datafusion::datasource::MemTable;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
    use datafusion::physical_plan::coop::CooperativeExec;
    use datafusion::physical_plan::joins::{CrossJoinExec, NestedLoopJoinExec};
    use datafusion::physical_plan::union::UnionExec;
    use datafusion::physical_plan::{ExecutionPlan, displayable};
    use datafusion::prelude::{SessionConfig, SessionContext};

    use super::keys;

    /// The physical plan of `sql` over a one-partition table `small` and a
    /// two-partition table `big`.
    async fn physical_plan(config: SessionConfig, sql: &str) -> Arc<dyn ExecutionPlan> {
        let ctx = SessionContext::new_with_config(config.with_target_partitions(2));
        ctx.register_batch("small", keys(0..2)).expect("register");
        let partitions = vec![vec![keys(0..100)], vec![keys(100..200)]];
        let big = MemTable::try_new(keys(0..0).schema(), partitions).expect("table");
        ctx.register_table("big", Arc::new(big)).expect("register");
        let query = ctx.sql(sql).await.expect("the query parses");
        query.create_physical_plan().await.expect("the query plans")
    }

    /// The text of each stage the scheduler splits `plan` into.
    fn stages(plan: Arc<dyn ExecutionPlan>) -> Vec<String> {
        let config = SessionConfig::new_with_ballista();
        DefaultDistributedPlanner::new()
            .plan_query_stages(&"job".into(), plan, config.options())
            .expect("the plan splits into stages")
            .iter()
            .map(|stage| displayable(stage.as_ref()).indent(false).to_string())
            .collect()
    }

    /// The scheduler can swap such a join's sides once its stage resolves, after
    /// which each task of the union's stage would run the whole branch.
    #[tokio::test]
    async fn a_union_branch_with_a_swappable_join_gets_its_own_stage() {
        let scan = |sql| physical_plan(SessionConfig::new_with_ballista(), sql);
        let (one, two) = (
            scan("SELECT k FROM small").await,
            scan("SELECT k FROM big").await,
        );
        let branches = |right: &Arc<dyn ExecutionPlan>| -> [Arc<dyn ExecutionPlan>; 3] {
            let left = Arc::new(CoalescePartitionsExec::new(Arc::clone(&two)));
            let nested_loop = NestedLoopJoinExec::try_new(
                Arc::clone(&left) as _,
                Arc::clone(right),
                None,
                &JoinType::Inner,
                None,
            );
            let cross = Arc::new(CrossJoinExec::new(left, Arc::clone(right)));
            [
                Arc::new(nested_loop.expect("join")),
                Arc::clone(&cross) as _,
                Arc::new(CooperativeExec::new(cross)),
            ]
        };
        let inline = |branch: Arc<dyn ExecutionPlan>| {
            let union = UnionExec::try_new(vec![Arc::clone(&branch), branch]).expect("union");
            let stages = stages(union);
            let union = stages.iter().find(|stage| stage.contains("UnionExec"));
            union.expect("a stage has the union").contains("JoinExec")
        };

        // One right partition: the sides can be swapped.
        assert_eq!(branches(&one).map(inline), [false; 3]);
        // Several: they cannot, so a branch of these tables can stay in the union's stage.
        assert_eq!(branches(&two).map(inline), [true; 3]);
    }

    /// Up to a limit of 1,000, the sorted partitions are merged in the stage that
    /// sorts them, without a shuffle.
    #[tokio::test]
    async fn a_small_top_k_is_merged_in_the_stage_that_sorts() {
        for (limit, expected) in [(10, 1), (1_000, 1), (1_001, 2)] {
            let sql = format!("SELECT k FROM big ORDER BY k LIMIT {limit}");
            let plan = physical_plan(SessionConfig::new_with_ballista(), &sql).await;
            let stages = stages(plan);
            assert_eq!(stages.len(), expected, "LIMIT {limit}: {stages:#?}");
            assert!(stages[expected - 1].contains("SortPreservingMergeExec"));
        }
    }

    /// An executor cannot decode a `ScalarSubqueryExec` that stage splitting has
    /// parted from its expression, so a distributed session plans a join instead.
    #[tokio::test]
    async fn a_scalar_subquery_is_planned_as_a_join() {
        let sql = "SELECT k FROM big WHERE k > (SELECT max(k) FROM small)";
        for (config, expected) in [
            (SessionConfig::new(), true),
            (SessionConfig::new_with_ballista(), false),
            (
                SessionConfig::new().ballista_restricted_configuration(),
                false,
            ),
        ] {
            let plan = physical_plan(config, sql).await;
            let plan = displayable(plan.as_ref()).indent(false).to_string();
            assert_eq!(plan.contains("ScalarSubqueryExec"), expected, "{plan}");
            assert_eq!(plan.contains("JoinExec"), !expected, "{plan}");
        }
    }
}

mod shuffle {
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray};
    use arrow_flight::flight_service_server::FlightServiceServer;
    use arrow_ipc::writer::StreamWriter;
    use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
    use ballista_core::error::BallistaError;
    use ballista_core::execution_plans::ShuffleReaderExec;
    use ballista_core::extension::{SessionConfigExt, SessionConfigHelperExt};
    use ballista_core::serde::protobuf::{
        FailedTask, FetchPartitionError, failed_task::FailedReason,
    };
    use ballista_core::serde::scheduler::{
        ExecutorEndpoint, PartitionId, PartitionLocation, PartitionStats,
    };
    use ballista_executor::flight_service::BallistaFlightService;
    use datafusion::error::{DataFusionError, Result};
    use datafusion::execution::{RecordBatchStream, TaskContext};
    use datafusion::physical_plan::metrics::Time;
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::physical_plan::{ExecutionPlan, Partitioning, common::collect};
    use datafusion::prelude::SessionConfig;
    use tonic::transport::server::{Server, TcpIncoming};

    use super::keys;

    /// Serves shuffle files as an executor does, and returns the port.
    fn serve_shuffle_files() -> u16 {
        let address = "127.0.0.1:0".parse().expect("address");
        let incoming = TcpIncoming::bind(address).expect("bind");
        let port = incoming.local_addr().expect("local address").port();
        let service = FlightServiceServer::new(BallistaFlightService::new());
        let server = Server::builder().add_service(service);
        tokio::spawn(server.serve_with_incoming(incoming));
        port
    }

    fn write_shuffle_file(path: &Path, batch: &RecordBatch) {
        let file = std::fs::File::create(path).expect("create");
        let mut writer = StreamWriter::try_new(file, &batch.schema()).expect("writer");
        writer.write(batch).expect("write");
        writer.finish().expect("finish");
    }

    /// Reads, as a later stage does, the shuffle file at `path` that another executor
    /// wrote with `num_rows` rows and serves on `port`.
    async fn read(
        path: &Path,
        num_rows: Option<u64>,
        port: u16,
        schema: SchemaRef,
        config: SessionConfig,
    ) -> Result<Vec<RecordBatch>> {
        let location = PartitionLocation {
            map_partition_id: 0,
            partition_id: PartitionId {
                job_id: "job".into(),
                stage_id: 1,
                partition_id: 0,
            },
            executor_meta: Arc::new(ExecutorEndpoint {
                id: "executor-1".to_string(),
                host: "127.0.0.1".to_string(),
                port,
            }),
            partition_stats: PartitionStats::new(num_rows, None, None),
            path: path.to_string_lossy().into_owned(),
            file_id: None,
            is_sort_shuffle: false,
        };
        let one = Partitioning::UnknownPartitioning(1);
        let reader = ShuffleReaderExec::try_new(1, vec![vec![location]], schema, one)?;
        let config = config.set_str("ballista.client.io_retry_wait_time_ms", "0");
        let context = TaskContext::default().with_session_config(config);
        collect(reader.execute(0, Arc::new(context))?).await
    }

    /// A map task writes no file for a partition it has no rows for.
    #[tokio::test]
    async fn a_missing_file_is_an_empty_partition_unless_it_had_rows() {
        let dir = tempfile::tempdir().expect("dir");
        let (path, port) = (dir.path().join("missing.arrow"), serve_shuffle_files());
        let read = async |path: &Path, num_rows| {
            let config = SessionConfig::new_with_ballista();
            read(path, num_rows, port, keys(0..0).schema(), config).await
        };

        for num_rows in [Some(0), None] {
            let rows = read(&path, num_rows).await.expect("an empty partition");
            assert_eq!(rows, vec![], "{num_rows:?}");
        }
        // A partition kept in memory is there even without rows.
        for (path, num_rows) in [(&*path, 5), (Path::new("memory://job/1/0"), 0)] {
            let lost = read(path, Some(num_rows)).await;
            assert!(matches!(
                BallistaError::from(lost.expect_err("the partition is lost")),
                BallistaError::FetchFailed(executor, 1, 0, _) if executor == "executor-1"
            ));
        }
    }

    /// A fetch that cannot connect tries again on a new connection.
    #[tokio::test]
    async fn a_fetch_is_retried_on_a_new_connection() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("data.arrow");
        write_shuffle_file(&path, &keys(0..3));
        let connections = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&connections);
        let config = SessionConfig::new_with_ballista()
            .with_ballista_shuffle_reader_force_remote_read(true)
            .with_ballista_override_create_grpc_client_endpoint(Arc::new(move |endpoint| {
                match counted.fetch_add(1, Ordering::Relaxed) {
                    0 => Err("connection reset by peer".into()),
                    _ => Ok(endpoint),
                }
            }));

        let port = serve_shuffle_files();
        let rows = read(&path, Some(3), port, keys(0..0).schema(), config).await;
        assert_eq!(rows.expect("the retry succeeds"), vec![keys(0..3)]);
        assert_eq!(connections.load(Ordering::Relaxed), 2);
    }

    /// With TLS on, a fetch dials `https` and passes the endpoint through the override
    /// that gives it the node's certificate.
    #[tokio::test]
    async fn a_fetch_uses_the_clusters_tls_settings() {
        let dialled = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&dialled);
        let config = SessionConfig::new_with_ballista()
            .with_ballista_use_tls(true)
            .with_ballista_override_create_grpc_client_endpoint(Arc::new(move |endpoint| {
                seen.lock().expect("lock").push(endpoint.uri().to_string());
                Err("refused by the test".into())
            }));

        let missing = Path::new("/no-such-shuffle-file.arrow");
        let result = read(missing, Some(1), 1, keys(0..0).schema(), config).await;
        result.expect_err("the test refuses every connection");
        let mut dialled = dialled.lock().expect("lock").clone();
        dialled.dedup();
        assert_eq!(dialled, ["https://127.0.0.1:1/"]);
    }

    /// Only a Flight read decodes a Vortex shuffle file.
    #[test]
    fn remote_reads_use_flight_by_default() {
        for config in [
            SessionConfig::new_with_ballista(),
            SessionConfig::new().ballista_restricted_configuration(),
        ] {
            assert!(config.ballista_shuffle_reader_remote_prefer_flight());
        }
    }

    /// A column can be planned as `LargeUtf8` and written as `Utf8`.
    #[tokio::test]
    async fn a_shuffle_file_can_hold_another_string_type_than_planned() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("data.arrow");
        let values: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), None, Some("b")]));
        let batch = RecordBatch::try_from_iter([("s", values)]).expect("batch");
        write_shuffle_file(&path, &batch);

        let planned = Schema::new(vec![Field::new("s", DataType::LargeUtf8, true)]);
        let config = SessionConfig::new_with_ballista();
        let rows = read(&path, Some(3), 1, Arc::new(planned), config).await;
        let rows = rows.expect("the file is read");
        let [rows] = &rows[..] else {
            panic!("three rows make one batch: {rows:?}");
        };
        let read = arrow::compute::cast(rows.column(0), &DataType::Utf8).expect("cast");
        let read: Vec<_> = read.as_string::<i32>().iter().collect();
        assert_eq!(read, [Some("a"), None, Some("b")]);
    }

    /// The scheduler reruns the map stage only when it is told which fetch failed, and
    /// a failure reaches the task shared and wrapped in an Arrow error.
    #[test]
    fn a_fetch_failure_inside_a_shared_error_is_reported_as_one() {
        let lost = BallistaError::FetchFailed("executor-1".to_string(), 2, 3, "gone".to_string());
        let arrow = ArrowError::ExternalError(Box::new(lost));
        let shared = Arc::new(DataFusionError::ArrowError(Box::new(arrow), None));
        let error = BallistaError::from(DataFusionError::Shared(Arc::clone(&shared)));

        let expected = FetchPartitionError {
            executor_id: "executor-1".to_string(),
            map_stage_id: 2,
            map_partition_id: 3,
        };
        assert_eq!(
            FailedTask::from(error).failed_reason,
            Some(FailedReason::FetchPartitionError(expected))
        );
    }

    /// A batch that arrives during a write goes to disk when that write ends, not when
    /// the next batch arrives.
    #[tokio::test]
    async fn a_buffered_batch_is_written_while_the_input_waits() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("data.arrow");
        // Large enough that the second batch arrives while the first is written.
        let batch = keys(0..1_000_000);
        let both = 2 * 8 * 1_000_000;
        let (input, receiver) = tokio::sync::mpsc::channel(3);
        for _ in 0..2 {
            input.send(Ok(batch.clone())).await.expect("send");
        }
        let input_stream = tokio_stream::wrappers::ReceiverStream::new(receiver);
        let mut stream: std::pin::Pin<Box<dyn RecordBatchStream + Send>> =
            Box::pin(RecordBatchStreamAdapter::new(batch.schema(), input_stream));
        let target = path.clone();
        let write = tokio::spawn(async move {
            let time = Time::new();
            ballista_core::utils::write_stream_to_disk(&mut stream, &target, &time, 8, None).await
        });

        let written = async {
            while std::fs::metadata(&path).map_or(0, |file| file.len()) < both {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(30), written)
            .await
            .expect("both batches are on disk while the input waits");

        input.send(Ok(batch)).await.expect("send");
        drop(input);
        let stats = write.await.expect("join").expect("the write ends");
        assert_eq!(stats.num_rows(), Some(3_000_000));
    }
}

mod poll_loop {
    use std::convert::Infallible;
    use std::future::poll_fn;
    use std::pin::pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use ballista_core::extension::SessionConfigExt;
    use ballista_core::serde::BallistaCodec;
    use ballista_core::serde::protobuf::{
        ExecutorRegistration, PollWorkParams, PollWorkResult, TaskDefinition,
        scheduler_grpc_client::SchedulerGrpcClient,
    };
    use ballista_core::serde::scheduler::ExecutorSpecification;
    use ballista_executor::{execution_loop, executor::Executor, health::ExecutorHealth};
    use datafusion::prelude::SessionConfig;
    use datafusion_proto::protobuf::{LogicalPlanNode, PhysicalPlanNode};
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use prost::Message;
    use tokio::time::Instant;
    use tonic::codegen::{Body as _, Service, http};
    use tonic::{Status, body::Body};

    use crate::metrics_collector::tests::run_test_in_own_process;

    /// The polls an executor has made, and when.
    type Polls = Arc<Mutex<Vec<(Instant, PollWorkParams)>>>;

    /// A scheduler that records each poll, answers the first with `tasks`, and fails the
    /// rest.
    #[derive(Clone)]
    struct FailingScheduler {
        tasks: Option<Vec<TaskDefinition>>,
        polls: Polls,
    }

    impl Service<http::Request<Body>> for FailingScheduler {
        type Response = http::Response<Body>;
        type Error = Infallible;
        type Future = BoxFuture<'static, Result<Self::Response, Infallible>>;

        fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<Body>) -> Self::Future {
            let (tasks, polls) = (self.tasks.take(), Arc::clone(&self.polls));
            Box::pin(async move {
                let (mut body, mut message) = (pin!(request.into_body()), vec![]);
                while let Some(frame) = poll_fn(|cx| body.as_mut().poll_frame(cx)).await {
                    message.extend(frame.expect("frame").into_data().expect("data"));
                }
                // A gRPC message follows a flag and its length, five bytes in all.
                let params = PollWorkParams::decode(&message[5..]).expect("a poll");
                polls.lock().push((Instant::now(), params));

                let Some(tasks) = tasks else {
                    return Ok(Status::unavailable("the scheduler is down").into_http());
                };
                let result = PollWorkResult {
                    tasks,
                    jobs_to_clean: vec![],
                }
                .encode_to_vec();
                let length = u8::try_from(result.len()).expect("a short message");
                let message = [&[0, 0, 0, 0, length], &result[..]].concat();
                // Short ASCII fields make a message that is valid UTF-8.
                let body = String::from_utf8(message).expect("ASCII");
                let response = http::Response::builder().header("grpc-status", "0");
                Ok(response.body(Body::new(body)).expect("response"))
            })
        }
    }

    /// The poll loop makes its runtime the one that all shuffle fetches of the process
    /// connect on, so a test that starts it runs alone.
    fn in_own_process(name: &str) -> bool {
        run_test_in_own_process(&format!("ballista_fork_guards::poll_loop::{name}"))
    }

    /// Runs an executor against a [`FailingScheduler`] until it has polled `count` times.
    async fn polls(tasks: Vec<TaskDefinition>, count: usize) -> Vec<(Instant, PollWorkParams)> {
        let work_dir = tempfile::tempdir().expect("dir");
        let executor = Executor::new_basic(
            ExecutorRegistration {
                id: "executor-1".to_string(),
                specification: Some(ExecutorSpecification::default().with_vcores(1).into()),
                ..Default::default()
            },
            &work_dir.path().to_string_lossy(),
            Arc::new(|_| Ok(Arc::default())),
            Arc::new(SessionConfig::new_with_ballista),
            1,
        );
        let polls = Polls::default();
        let scheduler = FailingScheduler {
            tasks: Some(tasks),
            polls: Arc::clone(&polls),
        };
        let poll_loop = execution_loop::poll_loop(
            SchedulerGrpcClient::new(scheduler),
            Arc::new(executor),
            BallistaCodec::<LogicalPlanNode, PhysicalPlanNode>::default(),
            None,
            None,
            None,
            ExecutorHealth::new(),
        );
        let enough = async {
            while polls.lock().len() < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        };
        tokio::select! {
            result = poll_loop => panic!("the poll loop ended: {result:?}"),
            () = enough => {}
            () = tokio::time::sleep(Duration::from_hours(1)) => panic!("the executor stopped polling"),
        }
        std::mem::take(&mut *polls.lock())
    }

    /// The scheduler waits forever for a task whose status was lost with a failed poll.
    #[tokio::test(start_paused = true)]
    async fn a_task_status_is_sent_again_after_a_failed_poll() {
        if !in_own_process("a_task_status_is_sent_again_after_a_failed_poll") {
            return;
        }
        let task = TaskDefinition {
            task_id: 7,
            job_id: "job".to_string(),
            stage_id: 1,
            plan: b"not a plan, so the task fails at once".to_vec(),
            ..Default::default()
        };
        let polls = polls(vec![task], 3).await;
        let sent = |poll: usize| -> Vec<u32> {
            let statuses = &polls[poll].1.task_status;
            statuses.iter().map(|status| status.task_id).collect()
        };
        assert_eq!([sent(0), sent(1), sent(2)], [vec![], vec![7], vec![7]]);
    }

    /// The first retry comes after about 100 ms, later ones up to 30 seconds apart. Each
    /// wait is drawn from within half of its length.
    #[tokio::test(start_paused = true)]
    async fn an_executor_backs_off_while_its_scheduler_is_down() {
        if !in_own_process("an_executor_backs_off_while_its_scheduler_is_down") {
            return;
        }
        let polls = polls(vec![], 30).await;
        // The polls from the first that failed.
        let waits: Vec<Duration> = polls[1..]
            .windows(2)
            .map(|pair| pair[1].0 - pair[0].0)
            .collect();
        let first = Duration::from_millis(50)..=Duration::from_millis(151);
        assert!(first.contains(&waits[0]), "{waits:?}");
        let soon: Duration = waits[..5].iter().sum();
        assert!(soon < Duration::from_secs(5), "{waits:?}");
        for wait in &waits[20..] {
            let expected = Duration::from_secs(15)..=Duration::from_millis(45_001);
            assert!(expected.contains(wait), "{waits:?}");
        }
    }
}
