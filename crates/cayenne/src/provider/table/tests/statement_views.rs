/*
Copyright 2026 The Spice.ai OSS Authors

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

//! The scans of one statement read the view its first scan of the table took,
//! whatever is written between them, and the statement holds that view no longer
//! than its plan does.

use super::*;
use crate::metadata::CdcDurability;
use util::session_state::StatementViews;

/// An upsert table keyed by `id` in the object-native location, with a context
/// of its own.
#[derive(Clone)]
struct Table {
    provider: Arc<CayenneTableProvider>,
    ctx: SessionContext,
}

impl Table {
    async fn create(name: &str) -> Self {
        Self::with_durability(name, CdcDurability::File).await
    }

    async fn with_durability(name: &str, cdc_durability: CdcDurability) -> Self {
        let ctx = SessionContext::new();
        let config = VortexConfig {
            cdc_durability,
            // The tests decide when the in-memory tier is written out.
            cdc_mem_tier_min_flush_bytes: 0,
            ..VortexConfig::default()
        };
        let (provider, _catalog, _store) =
            create_object_native_upsert_table(name, &ctx, config).await;
        let provider = Arc::new(provider);
        provider.init_scan_view_cache();
        // Changes stay in the in-memory tier only once someone waits for their
        // checkpoint.
        provider.install_slot_advancer(Arc::new(EpochRecorder(Arc::default())));
        Self { provider, ctx }
    }

    fn batch(&self, ids: &[i64], value: i64) -> RecordBatch {
        let schema = Arc::clone(&self.provider.table_metadata.schema);
        id_value_batch(schema, ids, &vec![value; ids.len()])
    }

    async fn write(&self, ids: &[i64], value: i64) {
        insert_batch(&self.provider, self.batch(ids, value)).await;
    }

    /// Plan a scan of the statement whose scans share `views`.
    async fn try_plan(
        &self,
        views: &Arc<StatementViews>,
    ) -> datafusion_common::Result<Arc<dyn ExecutionPlan>> {
        let mut state = self.ctx.state();
        state.config_mut().set_extension(Arc::clone(views));
        self.provider.scan(&state, None, &[], None).await
    }

    async fn plan(&self, views: &Arc<StatementViews>) -> Arc<dyn ExecutionPlan> {
        self.try_plan(views).await.expect("plan a scan")
    }

    async fn rows(&self, plan: Arc<dyn ExecutionPlan>) -> Vec<(i64, i64)> {
        let batches = collect(plan, self.ctx.task_ctx()).await.expect("scan");
        let mut rows = collect_id_value_pairs_from_batches(&batches);
        rows.sort_unstable();
        rows
    }
}

/// A write that replaces a row and adds one between the two scans, committed to
/// storage or kept in the in-memory tier.
#[tokio::test(flavor = "multi_thread")]
async fn a_write_between_two_scans_is_in_neither() {
    for in_memory in [false, true] {
        let durability = if in_memory {
            CdcDurability::Memory
        } else {
            CdcDurability::File
        };
        let table = Table::with_durability("write_between", durability).await;
        let change = async |ids: &[i64], value: i64| {
            let written = table
                .provider
                .write_cdc_append_stream(
                    single_batch_stream(table.batch(ids, value)),
                    &table.ctx.task_ctx(),
                )
                .await
                .expect("write a change batch");
            assert_eq!(written.in_memory_epoch().is_some(), in_memory);
        };
        change(&[1, 2], 10).await;

        let views = Arc::new(StatementViews::default());
        let first = table.plan(&views).await;
        change(&[2, 3], 20).await;
        let second = table.plan(&views).await;
        views.close();
        let after = table.plan(&views).await;

        let before = vec![(1, 10), (2, 10)];
        assert_eq!(table.rows(first).await, before, "in_memory={in_memory}");
        assert_eq!(table.rows(second).await, before, "in_memory={in_memory}");
        assert_eq!(
            table.rows(after).await,
            vec![(1, 10), (2, 20), (3, 20)],
            "in_memory={in_memory}: a scan planned after the views are closed reads the table as it is"
        );
    }
}

/// A first scan whose view fails, or that is cancelled while it waits for it,
/// leaves the next scan to take its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_after_a_failed_or_cancelled_one_takes_its_own_view() {
    for cancelled in [false, true] {
        let table = Table::create("first_scan_fails").await;
        table.write(&[1, 2], 10).await;
        let views = Arc::new(StatementViews::default());
        if cancelled {
            let (waiting, waits) = tokio::sync::oneshot::channel();
            *table.provider.test_pre_scan_view_admission_hook.lock() = Some(Box::new(move || {
                Box::pin(async move {
                    waiting.send(()).expect("the test waits");
                    futures::future::pending::<()>().await;
                })
            }));
            tokio::select! {
                planned = table.try_plan(&views) => {
                    panic!("the first scan waits: {:?}", planned.is_ok())
                }
                waited = waits => waited.expect("the first scan reached its capture"),
            }
        } else {
            *table.provider.test_scan_view_build_wait_hook.lock() = Some(Box::new(|build| {
                drop(build);
                Box::pin(async {
                    Err(Arc::new(DataFusionError::Execution(
                        "the view failed".to_string(),
                    )))
                })
            }));
            let error = table
                .try_plan(&views)
                .await
                .expect_err("the first scan fails");
            assert!(error.to_string().contains("the view failed"), "{error}");
        }
        let second = tokio::time::timeout(Duration::from_secs(30), table.plan(&views))
            .await
            .expect("the second scan waits for nobody");
        assert_eq!(table.rows(second).await, vec![(1, 10), (2, 10)]);
    }
}

/// A scan planned while the first one still captures the table waits for that
/// view, and takes one of its own if the first scan is cancelled.
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_planned_beside_the_first_waits_for_its_view() {
    for cancelled in [false, true] {
        let table = Table::create("planned_together").await;
        table.write(&[1, 2], 10).await;
        let views = Arc::new(StatementViews::default());
        let (captured, first_captured) = tokio::sync::oneshot::channel();
        let (resume, resumed) = tokio::sync::oneshot::channel::<()>();
        *table.provider.test_post_scan_view_selection_hook.lock() = Some(Box::new(move || {
            Box::pin(async move {
                captured.send(()).expect("the test waits");
                let _ = resumed.await;
            })
        }));
        let mut first = Box::pin(table.plan(&views));
        tokio::select! {
            _ = &mut first => panic!("the first scan holds its view back"),
            reached = first_captured => reached.expect("the first scan captured the table"),
        }
        let second = tokio::spawn({
            let (table, views) = (table.clone(), Arc::clone(&views));
            async move { table.plan(&views).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !second.is_finished(),
            "the second scan did not wait for the first"
        );
        table.write(&[3], 20).await;

        let limit = Duration::from_secs(30);
        if cancelled {
            drop(first);
            let second = tokio::time::timeout(limit, second)
                .await
                .expect("the second scan waits for nobody")
                .expect("the second scan is planned");
            assert_eq!(table.rows(second).await, vec![(1, 10), (2, 10), (3, 20)]);
        } else {
            resume.send(()).expect("the first scan waits");
            let (first, second) =
                tokio::time::timeout(limit, async { tokio::join!(first, second) })
                    .await
                    .expect("the scans do not wait for each other");
            let second = second.expect("the second scan is planned");
            assert_eq!(table.rows(first).await, vec![(1, 10), (2, 10)]);
            assert_eq!(table.rows(second).await, vec![(1, 10), (2, 10)]);
        }
    }
}

/// The views are kept per table, not per name: a table dropped and created
/// again, and a table of the same name in another schema, are read themselves.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_of_the_same_name_gets_its_own_view() {
    let views = Arc::new(StatementViews::default());
    let old = Table::create("same_name").await;
    old.write(&[1], 10).await;
    assert_eq!(old.rows(old.plan(&views).await).await, vec![(1, 10)]);

    let other = Table::create("same_name").await;
    other.write(&[2], 20).await;
    assert_eq!(other.rows(other.plan(&views).await).await, vec![(2, 20)]);

    drop(old);
    for id in 3..20 {
        // A table created after the drop could take the dropped one's address.
        let new = Table::create("same_name").await;
        new.write(&[id], 30).await;
        assert_eq!(new.rows(new.plan(&views).await).await, vec![(id, 30)]);
    }
}

/// A closed statement holds no view, whether its plan ran, never ran or was
/// dropped, and neither does one dropped while it was planned.
#[tokio::test(flavor = "multi_thread")]
async fn a_statement_holds_its_view_no_longer_than_its_plan() {
    for closed in [true, false] {
        let table = Table::create("held_view").await;
        table.write(&[1], 10).await;
        let views = Arc::new(StatementViews::default());
        let planned = table.plan(&views).await;
        let pinned = views
            .slot::<_, tokio::sync::OnceCell<QueryView>>(&table.provider.scan_view_cache)
            .and_then(|slot| {
                slot.get()
                    .map(|read| Arc::downgrade(&read.view.raw.scan_guard))
            })
            .expect("the view pins its files");
        // The table's own cache moves on to a newer view.
        table.write(&[2], 20).await;
        assert_eq!(scan_id_values(&table.provider).await.len(), 2);
        assert!(pinned.upgrade().is_some(), "the statement reads the files");
        if closed {
            views.close();
            assert!(pinned.upgrade().is_some(), "the plan reads the files");
            drop(planned);
        } else {
            drop((planned, views));
        }
        assert!(
            pinned.upgrade().is_none(),
            "closed={closed}: the files are pinned"
        );
    }
}
