// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Benchmark access to the real buffer, without timing storage or growing pending records.

use super::{Domain, NativeCatalogConfig};
use crate::catalog::CatalogResult;
use cayenne_metastore_actions::{Action, Kind, Record, proto};
use object_store::{memory::InMemory, path::Path};
use std::sync::Arc;

/// A native dataset log with one partitioned parent and its children.
pub struct GroupingBench {
    domain: Domain,
    record: Record,
}

impl GroupingBench {
    /// Create the dataset through the native domain's write API, outside measurement.
    /// # Errors
    /// Returns a catalog error if setup cannot be committed.
    pub async fn new(partitions: usize) -> CatalogResult<Self> {
        if partitions == 0 {
            return Err(super::invalid(
                "grouping benchmark needs at least one partition",
            ));
        }
        let domain = Domain::create_with_config(
            Arc::new(InMemory::new()),
            Path::from("grouping"),
            NativeCatalogConfig {
                log: object_store_occ::headlog::HeadLogConfig {
                    max_record_bytes: 4 * 1024 * 1024,
                    batch_budget_bytes: 8 * 1024 * 1024,
                    head_budget_bytes: 16 * 1024 * 1024,
                    ..Default::default()
                },
                ..Default::default()
            },
            false,
            None,
            "events",
            None,
        )
        .await?;
        let create = |id: String, name: String| {
            Action::new(Kind::CreateTable(proto::CreateTable {
                table_id: id,
                name,
                ..Default::default()
            }))
        };
        let mut actions = vec![create("parent".into(), "events".into())];
        for partition in 0..partitions {
            let values = vec![partition.to_string()];
            actions.push(Action::new(Kind::AddPartition(proto::AddPartition {
                table_id: "parent".into(),
                partition_id: format!("{partition:08}"),
                values: values.clone(),
                ..Default::default()
            })));
            actions.push(create(
                format!("child-{partition:08}"),
                crate::partition_naming::partition_child_candidate_names("events", &values)[0]
                    .clone(),
            ));
        }
        domain.commit_actions(actions).await?;
        let child = format!("child-{:08}", partitions - 1);
        let record = Record {
            actions: vec![
                Action::new(Kind::ClearInsertRecords(proto::ClearInsertRecords {
                    table_id: child.clone(),
                    seq_le: None,
                })),
                Action::new(Kind::ClearInsertRecords(proto::ClearInsertRecords {
                    table_id: child.clone(),
                    seq_le: None,
                })),
                Action::new(Kind::ClearInsertRecords(proto::ClearInsertRecords {
                    table_id: child,
                    seq_le: None,
                })),
                super::position("source/events", "", Some(vec![1])),
            ],
        };
        Ok(Self { domain, record })
    }

    /// Buffer a fixed record through `Inner::buffer`. The caller enters a deferred scope.
    /// # Errors
    /// Returns a catalog error if buffering fails.
    pub async fn buffer(&self) -> CatalogResult<()> {
        self.domain
            .inner
            .take()
            .await
            .buffer(self.record.clone())
            .await
    }

    /// Reset the pending record outside measurement so the next sample has identical work.
    /// # Panics
    /// Panics if the real buffer did not group all four actions with the parent.
    pub async fn reset(&self) {
        let mut inner = self.domain.inner.take().await;
        assert_eq!(inner.pending.len(), 1, "the real deferred buffer must run");
        assert_eq!(
            inner.pending[0].tables,
            std::collections::BTreeSet::from(["parent".to_string()])
        );
        assert_eq!(inner.pending[0].actions.len(), 4);
        inner.pending.clear();
    }
}
