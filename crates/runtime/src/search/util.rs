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
#![allow(clippy::implicit_hasher)]

use std::sync::Arc;

use crate::accelerated::{AcceleratedTable, ScanReadiness};
use datafusion::datasource::TableProvider;
use datafusion::error::DataFusionError;
use runtime_search::table_provider_explorer::TableProviderExplorer;
use spice_table::{Index, LayerWalk, find_concrete};

/// Attempt to return a concrete [`TableProvider`] type from a given
/// [`impl TableProvider`], stepping through every runtime wrapper layer that
/// is read-transparent (including `AcceleratedTable`, which routes a read walk
/// to its federated source). Use [`find_concrete`] directly to walk with a
/// different [`LayerWalk`].
pub fn find_concrete_table_provider<T: TableProvider + 'static>(
    tbl: &Arc<dyn TableProvider>,
) -> Option<&T> {
    find_concrete::<T>(tbl.as_ref(), LayerWalk::Read)
}

pub fn find_index_in_table_provider<T: Index + 'static>(
    tbl: &Arc<dyn TableProvider>,
) -> Option<(Vec<&T>, Arc<dyn TableProvider>)> {
    spice_table::nodes(tbl.as_ref(), LayerWalk::Index).find_map(|node| {
        let found: Vec<&T> = node
            .indexes()
            .iter()
            .filter_map(|index| index.as_any().downcast_ref::<T>())
            .collect();
        (!found.is_empty()).then(|| (found, Arc::clone(node.below())))
    })
}

/// Runtime's implementation of [`TableProviderExplorer`].
#[derive(Debug, Clone)]
pub struct RuntimeTableProviderExplorer;

impl TableProviderExplorer for RuntimeTableProviderExplorer {
    fn find_concrete<'a, T: TableProvider + 'static>(
        &self,
        tbl: &'a Arc<dyn TableProvider>,
    ) -> Option<&'a T> {
        find_concrete_table_provider::<T>(tbl)
    }

    fn find_index<'a, T: Index + 'static>(
        &self,
        tbl: &'a Arc<dyn TableProvider>,
    ) -> Option<(Vec<&'a T>, Arc<dyn TableProvider>)> {
        find_index_in_table_provider::<T>(tbl)
    }

    fn not_ready_error(&self, tbl: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
        spice_table::find_layer::<AcceleratedTable>(tbl.as_ref(), spice_table::LayerWalk::Read)?
            .not_ready_error()
    }

    fn full_text_unavailable_error(&self, tbl: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
        spice_table::find_layer::<AcceleratedTable>(tbl.as_ref(), spice_table::LayerWalk::Read)?
            .full_text_unavailable_error()
    }

    fn text_match_unavailable_error(
        &self,
        tbl: &Arc<dyn TableProvider>,
    ) -> Option<DataFusionError> {
        let table = spice_table::find_layer::<AcceleratedTable>(
            tbl.as_ref(),
            spice_table::LayerWalk::Read,
        )?;
        if table.scan_readiness() == ScanReadiness::ReadyStateFallback {
            table.full_text_unavailable_error()
        } else {
            None
        }
    }

    fn search_not_ready_error(&self, tbl: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
        spice_table::find_layer::<AcceleratedTable>(tbl.as_ref(), spice_table::LayerWalk::Read)?
            .search_not_ready_error()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dataconnector::iceberg_cluster::IcebergClusterTableProvider;
    use arrow_schema::{DataType, Field, Schema};
    use data_components::arrow::write::MemTable;
    use datafusion::common::TableReference;
    use runtime_search::embeddings::table::EmbeddingTable;
    use search::generation::text_search::index::FullTextDatabaseIndex;
    use spice_table::{IndexLayer, SpiceTable};
    use std::sync::Arc;

    fn base_table() -> Arc<dyn TableProvider> {
        Arc::new(
            MemTable::try_new(
                Arc::new(Schema::new(vec![Field::new(
                    "search_field",
                    DataType::Utf8,
                    false,
                )])),
                vec![vec![]],
            )
            .expect("failed to make table"),
        )
    }

    fn full_text_index(base: &Arc<dyn TableProvider>) -> Arc<dyn Index + Send + Sync> {
        Arc::new(
            FullTextDatabaseIndex::try_new(
                Arc::clone(base),
                vec!["search_field".to_string()],
                Some(vec!["search_field".to_string()]),
                None,
                &[],
                false,
            )
            .expect("cannot make full text table"),
        )
    }

    /// An index layer over `base`, as full-text registration builds it.
    fn indexed(base: &Arc<dyn TableProvider>) -> Arc<dyn TableProvider> {
        let index = full_text_index(base);
        SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![index])),
            Arc::clone(base),
        ) as Arc<dyn TableProvider>
    }

    #[test]
    fn a_bare_provider_carries_no_layers() {
        let base = base_table();
        assert!(
            spice_table::find_layer::<EmbeddingTable>(base.as_ref(), LayerWalk::Read).is_none()
        );
        assert!(spice_table::find_layer::<IndexLayer>(base.as_ref(), LayerWalk::Index).is_none());
    }

    #[test]
    fn an_index_layer_is_discoverable_and_does_not_invent_others() {
        let wrapped = indexed(&base_table());

        assert!(
            spice_table::find_layer::<IndexLayer>(wrapped.as_ref(), LayerWalk::Index).is_some()
        );
        assert!(
            spice_table::find_layer::<EmbeddingTable>(wrapped.as_ref(), LayerWalk::Read).is_none()
        );
    }

    /// A provider with no accelerator behind it has no load to wait on, so it
    /// must never be reported as not-ready — otherwise search would reject
    /// federated-only datasets outright (#10956).
    #[test]
    fn not_ready_error_is_none_without_an_accelerated_table() {
        let base = base_table();
        assert!(
            RuntimeTableProviderExplorer
                .not_ready_error(&base)
                .is_none(),
            "a non-accelerated provider must be scannable"
        );

        let wrapped = indexed(&base);
        assert!(
            RuntimeTableProviderExplorer
                .not_ready_error(&wrapped)
                .is_none(),
            "a layered non-accelerated provider must be scannable"
        );
    }

    /// Until this instance's index holds the rows another one committed, scans are
    /// served and searches are not.
    #[tokio::test]
    async fn a_table_whose_index_lacks_committed_rows_is_not_searched() {
        use runtime_table::accelerated::{Builder, SharedAcceleration, refresh::Refresh};
        struct NotLoaded;
        #[async_trait::async_trait]
        impl runtime_checkpoint_api::BlobCheckpointStore for NotLoaded {
            async fn get(
                &self,
            ) -> Result<
                Option<runtime_checkpoint_api::BlobCheckpoint>,
                runtime_checkpoint_api::CheckpointError,
            > {
                Ok(None)
            }
            async fn upsert(
                &self,
                _data: &str,
            ) -> Result<(), runtime_checkpoint_api::CheckpointError> {
                Ok(())
            }
            async fn delete(&self) -> Result<(), runtime_checkpoint_api::CheckpointError> {
                Ok(())
            }
        }

        for (accelerator, searched) in [(base_table(), true), (indexed(&base_table()), false)] {
            let mut builder = Builder::new(
                runtime_status::RuntimeStatus::new(),
                TableReference::bare("joined"),
                Arc::new(runtime_table::federated::FederatedTable::new_unchecked(
                    base_table(),
                )),
                "arrow".into(),
                accelerator,
                Refresh::new(runtime_component::dataset::acceleration::RefreshMode::Disabled),
                tokio::runtime::Handle::current(),
            );
            builder.initial_load_complete(true);
            builder.shared(SharedAcceleration::Replica {
                initial_load: Arc::new(NotLoaded),
                writer: tokio::sync::watch::channel(None).1,
            });
            let table = Arc::new(builder.build().await.expect("table"));
            let table: Arc<dyn TableProvider> = table.into_table();
            let scan = RuntimeTableProviderExplorer.not_ready_error(&table);
            assert!(scan.is_none(), "scans are served: {scan:?}");
            let error = RuntimeTableProviderExplorer.search_not_ready_error(&table);
            assert_eq!(error.is_none(), searched, "{error:?}");
        }
    }

    #[test]
    fn read_discovery_sees_through_the_iceberg_cluster_layer() {
        let base = base_table();
        let wrapped: Arc<dyn TableProvider> = Arc::new(IcebergClusterTableProvider::new(
            TableReference::bare("trips"),
            Arc::clone(&base),
        ))
        .into_table();

        assert!(
            find_concrete_table_provider::<MemTable>(&wrapped).is_some(),
            "read discovery must see through the Iceberg cluster layer"
        );
    }

    /// A vector-enabled dataset nests its source under a vector-scan layer;
    /// read-path discovery (health checks, CDC ingest lookup) must see the
    /// source through it.
    #[test]
    fn read_discovery_sees_through_the_vector_scan_layer() {
        use search::index::VectorScanTableProvider;

        let base = base_table();
        let plan = datafusion::logical_expr::LogicalPlanBuilder::empty(false)
            .build()
            .expect("empty logical plan should build");
        let wrapped: Arc<dyn TableProvider> = Arc::new(VectorScanTableProvider {
            table_provider: Arc::clone(&base),
            primary_key: vec![],
            index_list_plans: vec![Arc::new(plan)],
        })
        .into_table();

        assert!(
            find_concrete_table_provider::<MemTable>(&wrapped).is_some(),
            "read discovery must see through the vector-scan layer"
        );
    }

    /// The gap that forced the `install()` seam: an index nested under a wrapper
    /// only `runtime` can name. `runtime-table` drives index discovery but
    /// cannot name `IcebergClusterTableProvider`, so it used to be handed a
    /// table of layer accessors at startup — and a missing entry meant discovery
    /// stopped here and silently reported no indexes.
    ///
    /// Nothing is handed down now: the cluster layer answers for itself, so the
    /// index below it is found. This is the regression test for that whole class
    /// of silent short traversal.
    #[test]
    fn an_index_below_a_runtime_owned_wrapper_is_still_discovered() {
        let base = base_table();
        let outer: Arc<dyn TableProvider> = Arc::new(IcebergClusterTableProvider::new(
            TableReference::bare("trips"),
            indexed(&base),
        ))
        .into_table();

        let (found, bound) = find_index_in_table_provider::<FullTextDatabaseIndex>(&outer)
            .expect("an index below a runtime-owned wrapper must be discovered");
        assert_eq!(found.len(), 1);
        assert!(
            bound.downcast_ref::<MemTable>().is_some(),
            "the index must be bound to the table beneath its own layer"
        );
    }

    /// CDC detection looks *for* an index layer, so it must not see past one.
    /// Were it transparent, a dataset whose indexes a change stream is supposed
    /// to maintain would be treated as having none.
    #[test]
    fn cdc_detection_stops_at_an_index_layer_that_reads_see_through() {
        let base = base_table();
        let wrapped = indexed(&base);

        assert!(
            Arc::ptr_eq(spice_table::peel_to(&wrapped, LayerWalk::Read), &base),
            "a read walk must see past an index layer"
        );
        assert!(
            Arc::ptr_eq(
                spice_table::peel_to(&wrapped, LayerWalk::CdcDetection),
                &wrapped
            ),
            "CDC detection must stop at the index layer it is looking for"
        );
    }

    /// Finds everything searchable, except that check number `fails_at` of `late` fails.
    #[derive(Debug, Clone)]
    struct UnavailableOnce {
        late: Arc<dyn TableProvider>,
        checks: Arc<std::sync::atomic::AtomicUsize>,
        fails_at: usize,
    }

    impl TableProviderExplorer for UnavailableOnce {
        fn find_concrete<'a, T: TableProvider + 'static>(
            &self,
            tbl: &'a Arc<dyn TableProvider>,
        ) -> Option<&'a T> {
            RuntimeTableProviderExplorer.find_concrete(tbl)
        }

        fn find_index<'a, T: Index + 'static>(
            &self,
            tbl: &'a Arc<dyn TableProvider>,
        ) -> Option<(Vec<&'a T>, Arc<dyn TableProvider>)> {
            RuntimeTableProviderExplorer.find_index(tbl)
        }

        fn not_ready_error(&self, _: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
            None
        }

        fn search_not_ready_error(&self, _: &Arc<dyn TableProvider>) -> Option<DataFusionError> {
            None
        }

        fn full_text_unavailable_error(
            &self,
            tbl: &Arc<dyn TableProvider>,
        ) -> Option<DataFusionError> {
            if !Arc::ptr_eq(tbl, &self.late) {
                return None;
            }
            let check = self
                .checks
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            (check == self.fails_at)
                .then(|| DataFusionError::Execution("index not filled".to_string()))
        }

        fn text_match_unavailable_error(
            &self,
            _: &Arc<dyn TableProvider>,
        ) -> Option<DataFusionError> {
            None
        }
    }

    /// A table of one document, with a full-text index that holds it.
    async fn searchable() -> Arc<dyn TableProvider> {
        let batch = arrow::array::record_batch!(("id", Int64, [1]), ("body", Utf8, ["apple"]))
            .expect("valid batch");
        let base: Arc<dyn TableProvider> = Arc::new(
            MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).expect("valid table"),
        );
        let index = FullTextDatabaseIndex::try_new(
            Arc::clone(&base),
            vec!["body".to_string()],
            Some(vec!["id".to_string()]),
            None,
            &[],
            false,
        )
        .expect("valid index");
        index.compute_index(vec![batch]).await.expect("indexed");
        SpiceTable::over(
            Arc::new(IndexLayer::with_indexes(vec![Arc::new(index)])),
            base,
        ) as Arc<dyn TableProvider>
    }

    fn searching(
        df: &Arc<crate::datafusion::DataFusion>,
        late: &Arc<dyn TableProvider>,
        fails_at: usize,
    ) -> runtime_search::search_engine::SearchEngine<UnavailableOnce> {
        runtime_search::search_engine::SearchEngine::new(
            Arc::clone(df) as Arc<dyn runtime_query_engine::query_engine::QueryEngine>,
            std::collections::HashMap::new().into(),
            UnavailableOnce {
                late: Arc::clone(late),
                checks: Arc::default(),
                fails_at,
            },
        )
    }

    /// An index that awaits its source is not attached, so the dataset looks as if it had
    /// none. The search says why it cannot run, with or without a search cache.
    #[tokio::test]
    async fn a_search_without_a_cache_says_that_the_index_is_unavailable() {
        use runtime_request_context::{CacheControl, CacheKeyType, Protocol, RequestContext};
        use runtime_search::{error::Error, request::SearchRequest};

        let runtime = crate::Runtime::builder().build().await;
        let df = runtime.datafusion();
        let batch = arrow::array::record_batch!(("id", Int64, [1])).expect("valid batch");
        let late: Arc<dyn TableProvider> =
            Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).expect("valid table"));
        df.ctx
            .register_table("late", Arc::clone(&late))
            .expect("registers");
        let request = SearchRequest::new(
            "apple".to_string(),
            Some(vec!["late".to_string()]),
            10,
            None,
            vec![],
            vec![],
        );
        let search = |cached: bool, control: CacheControl| {
            let engine = searching(&df, &late, 0);
            let cache = cached.then(|| df.search_cache_provider().expect("the search cache is on"));
            let context = Arc::new(
                RequestContext::builder(Protocol::Internal)
                    .with_cache_control(control)
                    .build(),
            );
            let request = &request;
            async move {
                Arc::clone(&context)
                    .scope(engine.search_with_cache(request, cache, Arc::clone(&context)))
                    .await
                    .expect_err("the search is refused")
            }
        };
        let plain = CacheControl::Cache(CacheKeyType::Default);
        let error = search(false, plain).await;
        assert!(matches!(error, Error::DataFusionError { .. }), "{error}");
        let refused = search(true, CacheControl::OnlyIfCached(CacheKeyType::Default)).await;
        assert!(matches!(refused, Error::NotCached {}), "{refused}");
    }

    /// The answer to a search of every dataset is not reused once another can be searched.
    #[tokio::test]
    async fn a_cached_answer_is_not_reused_once_another_dataset_is_searchable() {
        use futures::TryStreamExt;
        use runtime_request_context::{Protocol, RequestContext};
        use runtime_search::request::SearchRequest;

        let runtime = crate::Runtime::builder().build().await;
        let df = runtime.datafusion();
        df.ctx
            .register_table("early", searchable().await)
            .expect("registers");
        let late = searchable().await;
        let engine = searching(&df, &late, usize::MAX);
        let context = Arc::new(RequestContext::builder(Protocol::Internal).build());
        let request = SearchRequest::new("apple".to_string(), None, 10, None, vec![], vec![]);
        let search = || async {
            let (results, status) = Arc::clone(&context)
                .scope(engine.search_with_cache(
                    &request,
                    Some(df.search_cache_provider().expect("the search cache is on")),
                    Arc::clone(&context),
                ))
                .await
                .expect("the search runs");
            let mut names = Vec::new();
            for (name, result) in results {
                let _: Vec<_> = result.data.try_collect().await.expect("rows");
                names.push(name.table().to_string());
            }
            names.sort();
            // The answer is cached after its last row is read.
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            (names, status == cache::result::CacheStatus::CacheHit)
        };
        let early = vec!["early".to_string()];
        assert_eq!(search().await, (early.clone(), false));
        assert_eq!(search().await, (early, true), "premise: it is cached");
        df.ctx
            .register_table("late", Arc::clone(&late))
            .expect("registers");
        let both = vec!["early".to_string(), "late".to_string()];
        assert_eq!(search().await, (both.clone(), false));
        assert_eq!(search().await, (both, true));
        df.ctx.deregister_table("late").expect("deregisters");
        assert_eq!(search().await, (vec!["early".to_string()], false));
    }

    /// A view and a cached plan keep the plan of a search for later queries.
    #[tokio::test]
    #[expect(deprecated)] // `TableFunctionImpl::call`, as the planner calls it
    async fn a_planned_search_is_refused_while_its_index_misses_rows() {
        use datafusion::{catalog::TableFunctionImpl, logical_expr::col, prelude::lit};
        use runtime_search::full_text_udtf::TextSearchTableFunc;

        let runtime = crate::Runtime::builder().build().await;
        let df = runtime.datafusion();
        let docs = searchable().await;
        df.ctx
            .register_table("docs", Arc::clone(&docs))
            .expect("registers");
        let engine: Arc<dyn runtime_query_engine::query_engine::QueryEngine> = Arc::clone(&df) as _;
        let search = TextSearchTableFunc::new(
            Arc::downgrade(&engine),
            // The first check is the planner's.
            UnavailableOnce {
                late: docs,
                checks: Arc::default(),
                fails_at: 1,
            },
        )
        .call(&[col("docs"), lit("apple")])
        .expect("the index is complete when the search is planned");

        let rows = || async { df.ctx.read_table(Arc::clone(&search))?.count().await };
        let error = rows().await.expect_err("the index misses rows now");
        assert!(error.to_string().contains("index not filled"), "{error}");
        assert_eq!(rows().await.expect("it was filled again"), 1);
    }

    /// An answer that leaves a dataset out is never cached, so `only-if-cached` refuses it
    /// instead of running the search.
    #[tokio::test]
    async fn only_if_cached_refuses_a_search_that_leaves_a_dataset_out() {
        use runtime_request_context::{CacheControl, CacheKeyType, Protocol, RequestContext};
        use runtime_search::{error::Error, request::SearchRequest, search_engine::SearchEngine};

        let runtime = crate::Runtime::builder().build().await;
        let df = runtime.datafusion();
        let late = searchable().await;
        for (name, table) in [("early", searchable().await), ("late", Arc::clone(&late))] {
            df.ctx.register_table(name, table).expect("registers");
        }
        let engine = SearchEngine::new(
            Arc::clone(&df) as Arc<dyn runtime_query_engine::query_engine::QueryEngine>,
            std::collections::HashMap::new().into(),
            UnavailableOnce {
                late,
                checks: Arc::default(),
                fails_at: 0,
            },
        );
        let context = Arc::new(
            RequestContext::builder(Protocol::Internal)
                .with_cache_control(CacheControl::OnlyIfCached(CacheKeyType::Default))
                .build(),
        );
        let request = SearchRequest::new("apple".to_string(), None, 10, None, vec![], vec![]);
        let outcome = Arc::clone(&context)
            .scope(engine.search_with_cache(
                &request,
                Some(df.search_cache_provider().expect("the search cache is on")),
                Arc::clone(&context),
            ))
            .await;
        assert!(matches!(outcome, Err(Error::NotCached {})));
    }

    /// A search of every dataset checks each one more than once. Whichever check finds one
    /// unavailable, the answer without it must not be served to a later search.
    #[tokio::test]
    async fn an_answer_that_left_a_dataset_out_is_not_cached() {
        use futures::TryStreamExt;
        use runtime_request_context::{Protocol, RequestContext};
        use runtime_search::{request::SearchRequest, search_engine::SearchEngine};

        for fails_at in [2, 1, 0] {
            let runtime = crate::Runtime::builder().build().await;
            let df = runtime.datafusion();
            let late = searchable().await;
            for (name, table) in [("early", searchable().await), ("late", Arc::clone(&late))] {
                df.ctx.register_table(name, table).expect("registers");
            }
            let engine = SearchEngine::new(
                Arc::clone(&df) as Arc<dyn runtime_query_engine::query_engine::QueryEngine>,
                std::collections::HashMap::new().into(),
                UnavailableOnce {
                    late,
                    checks: Arc::default(),
                    fails_at,
                },
            );
            let context = Arc::new(RequestContext::builder(Protocol::Internal).build());
            let request = SearchRequest::new("apple".to_string(), None, 10, None, vec![], vec![]);
            let search = || async {
                let (results, status) = Arc::clone(&context)
                    .scope(engine.search_with_cache(
                        &request,
                        Some(df.search_cache_provider().expect("the search cache is on")),
                        Arc::clone(&context),
                    ))
                    .await
                    .expect("the search runs");
                let mut names = Vec::new();
                for (name, result) in results {
                    let rows: Vec<_> = result.data.try_collect().await.expect("rows");
                    assert_eq!(
                        rows.iter()
                            .map(arrow::array::RecordBatch::num_rows)
                            .sum::<usize>(),
                        1,
                        "{name}"
                    );
                    names.push(name.table().to_string());
                }
                names.sort();
                // The answer is cached after its last row is read.
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                (names, status == cache::result::CacheStatus::CacheHit)
            };
            let both = vec!["early".to_string(), "late".to_string()];
            let first = search().await;
            assert!(!first.1, "fails_at={fails_at}");
            // Only the last check decides what the answer holds.
            let answered = if fails_at == 2 { &both[..1] } else { &both[..] };
            assert_eq!(first.0, answered, "fails_at={fails_at}");
            assert_eq!(search().await, (both.clone(), false), "fails_at={fails_at}");
            assert_eq!(
                search().await,
                (both, true),
                "premise: a full answer is cached, fails_at={fails_at}"
            );
        }
    }
}
