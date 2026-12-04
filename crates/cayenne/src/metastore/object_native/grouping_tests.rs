// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Differential checks of derived grouping against the original name scan,
//! through native writes and actual checkpoint reopen.
use super::{Access, Domain, NativeCatalogConfig, position};
use cayenne_metastore_actions::{Action, DatasetState, Kind, Record, proto};
use object_store::{ObjectStore, memory::InMemory, path::Path};
use prost::Message;
use std::sync::Arc;

fn create(id: &str, name: &str) -> Action {
    Action::new(Kind::CreateTable(proto::CreateTable {
        table_id: id.into(),
        name: name.into(),
        ..Default::default()
    }))
}
fn partition(id: &str, key: &str, values: &[&str]) -> Action {
    Action::new(Kind::AddPartition(proto::AddPartition {
        table_id: id.into(),
        partition_id: key.into(),
        values: values.iter().map(ToString::to_string).collect(),
        ..Default::default()
    }))
}
fn scan<'a>(state: &'a DatasetState, id: &'a str) -> &'a str {
    let Some(child) = state.tables.get(id) else {
        return id;
    };
    state
        .tables
        .iter()
        .find(|(_, parent)| {
            parent.partitions.values().any(|partition| {
                crate::partition_naming::partition_child_candidate_names(
                    &parent.name,
                    &partition.values,
                )
                .contains(&child.name)
            })
        })
        .map_or(id, |(id, _)| id)
}
async fn check(domain: &Domain, step: usize, seed: u64) {
    let inner = domain.inner.take().await;
    let state = &inner.reader.state;
    for (id, table) in &state.tables {
        assert_eq!(
            inner.reader.dataset_table(id),
            scan(state, id),
            "seed={seed:#x} step={step} id={id}"
        );
        let expected = state
            .tables
            .iter()
            .find(|(_, t)| t.name == table.name)
            .map(|(id, _)| id);
        assert_eq!(
            inner.reader.table_named(&table.name),
            expected,
            "seed={seed:#x} step={step} name={}",
            table.name
        );
    }
    assert_eq!(inner.reader.dataset_table("absent"), "absent");
    assert_eq!(inner.reader.table_named("absent"), None);
}

// Previous-step identities include just-dropped tables and their old names.
async fn check_previous(domain: &Domain, ids: &[String], names: &[String], step: usize, seed: u64) {
    let inner = domain.inner.take().await;
    let state = &inner.reader.state;
    for id in ids {
        assert_eq!(
            inner.reader.dataset_table(id),
            scan(state, id),
            "seed={seed:#x} step={step} previous id={id}"
        );
    }
    for name in names {
        let expected = state
            .tables
            .iter()
            .find(|(_, table)| &table.name == name)
            .map(|(id, _)| id);
        assert_eq!(
            inner.reader.table_named(name),
            expected,
            "seed={seed:#x} step={step} previous name={name}"
        );
    }
}

#[tokio::test]
async fn object_native_grouping_index_matches_scan_across_checkpoint_reopen() {
    const SEED: u64 = 0x824e_17cd_601a_935b;
    eprintln!("object_native grouping seed={SEED:#x}");
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let prefix = Path::from("grouping-index");
    let config = NativeCatalogConfig {
        access: Access::Writer,
        log: object_store_occ::headlog::HeadLogConfig {
            batch_max_records: 2,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut domain = Domain::create_with_config(
        Arc::clone(&store),
        prefix.clone(),
        config,
        false,
        None,
        "a",
        None,
    )
    .await
    .expect("create log");
    // Both candidate forms, ambiguous legacy names, duplicate partition values,
    // and children that predate their parents.
    let current =
        crate::partition_naming::partition_child_candidate_names("a", &["b_c".into()])[0].clone();
    domain
        .commit_actions(vec![
            create("child", "a_b_c"),
            create("modern", &current),
            create("z-parent", "a"),
            partition("z-parent", "p", &["b_c"]),
            partition("z-parent", "duplicate", &["b_c"]),
            create("a-parent", "a_b"),
            partition("a-parent", "p", &["c"]),
            create("ordinary", "unrelated"),
        ])
        .await
        .expect("initial topology");
    check(&domain, 0, SEED).await;
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("child"),
        "a-parent"
    );
    domain
        .commit_actions(vec![Action::new(Kind::DropTable(proto::TableRef {
            table_id: "a-parent".into(),
        }))])
        .await
        .expect("drop winner");
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("child"),
        "z-parent"
    );
    domain
        .commit_actions(vec![partition("z-parent", "p", &["other"])])
        .await
        .expect("replace first duplicate");
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("child"),
        "z-parent"
    );
    domain
        .commit_actions(vec![partition("z-parent", "duplicate", &["other"])])
        .await
        .expect("replace last duplicate");
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("child"),
        "child"
    );
    domain
        .commit_actions(vec![
            create("a-parent", "a_b"),
            partition("a-parent", "p", &["c"]),
        ])
        .await
        .expect("recreate winner");
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("child"),
        "a-parent"
    );
    domain
        .commit_actions(vec![
            Action::new(Kind::DropTable(proto::TableRef {
                table_id: "child".into(),
            })),
            create("child", "renamed"),
        ])
        .await
        .expect("rename child by recreation");
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("child"),
        "child"
    );
    // A prepared topology change stays invisible until a committing Resolve.
    domain
        .commit_actions(vec![create("txn-child", "a_pending")])
        .await
        .expect("transaction child");
    for (txn, commit) in [("abort", false), ("commit", true)] {
        let prepare = proto::Prepare {
            txn: txn.into(),
            footprint: vec!["z-parent".into()],
            actions: Record {
                committed_unix_ms: 0,
                actions: vec![partition("z-parent", "txn", &["pending"])],
            }
            .encode_to_vec(),
        };
        domain
            .inner
            .take()
            .await
            .commit_now(Action::new(Kind::Prepare(prepare)))
            .await
            .expect("prepare partition");
        check(&domain, 0, SEED).await;
        assert_eq!(
            domain.inner.take().await.reader.dataset_table("txn-child"),
            "txn-child"
        );
        domain
            .inner
            .take()
            .await
            .commit_now(Action::new(Kind::Resolve(proto::Resolve {
                txn: txn.into(),
                footprint: vec!["z-parent".into()],
                commit,
            })))
            .await
            .expect("resolve partition");
        check(&domain, 0, SEED).await;
        assert_eq!(
            domain.inner.take().await.reader.dataset_table("txn-child"),
            if commit { "z-parent" } else { "txn-child" }
        );
    }
    domain
        .commit_actions(vec![
            Action::new(Kind::DropTable(proto::TableRef {
                table_id: "z-parent".into(),
            })),
            create("z-parent", "renamed-parent"),
            partition("z-parent", "new", &["pending"]),
            create("renamed-child", "renamed-parent_pending"),
        ])
        .await
        .expect("rename parent by recreation");
    assert_eq!(
        domain.inner.take().await.reader.dataset_table("txn-child"),
        "txn-child"
    );
    assert_eq!(
        domain
            .inner
            .take()
            .await
            .reader
            .dataset_table("renamed-child"),
        "z-parent"
    );
    check(&domain, 0, SEED).await;
    let replica = Domain::open_with_config(
        Arc::clone(&store),
        prefix.clone(),
        NativeCatalogConfig {
            access: Access::Replica,
            ..config
        },
        false,
        None,
        "a",
        None,
    )
    .await
    .expect("open replica");
    let mut random = SEED;
    for step in 1..=240 {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        let (ids, names) = {
            let inner = domain.inner.take().await;
            (
                inner
                    .reader
                    .state
                    .tables
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>(),
                inner
                    .reader
                    .state
                    .tables
                    .values()
                    .map(|t| t.name.clone())
                    .collect::<Vec<_>>(),
            )
        };
        let choice = usize::try_from(random % 5).expect("small choice");
        let selected = if ids.is_empty() {
            None
        } else {
            Some(&ids[usize::try_from(random >> 16).expect("64-bit host") % ids.len()])
        };
        let action = match (choice, selected) {
            (0, _) | (_, None) => Some(create(&format!("id-{step}"), &format!("table-{step}"))),
            (1 | 2, Some(id)) => {
                let values = match random % 4 {
                    0 => vec!["b_c"],
                    1 => vec!["c"],
                    2 => vec!["b", "c"],
                    _ => vec![""],
                };
                Some(partition(id, &format!("p{}", random % 3), &values))
            }
            (3, Some(id)) => Some(Action::new(Kind::DropTable(proto::TableRef {
                table_id: id.clone(),
            }))),
            (_, Some(id)) => {
                let inner = domain.inner.take().await;
                let table = &inner.reader.state.tables[id];
                table.partitions.values().next().and_then(|p| {
                    let candidates = crate::partition_naming::partition_child_candidate_names(
                        &table.name,
                        &p.values,
                    );
                    let name = &candidates[usize::try_from(random % 2).expect("candidate")];
                    (!names.contains(name)).then(|| create(&format!("child-{step}"), name))
                })
            }
        };
        if let Some(action) = action {
            domain
                .commit_actions(vec![action])
                .await
                .expect("generated write");
        }
        check(&domain, step, SEED).await;
        check_previous(&domain, &ids, &names, step, SEED).await;
        {
            let mut inner = replica.inner.take().await;
            let served = inner.revision;
            inner.follow(served).await.expect("follow writes");
        }
        check(&replica, step, SEED).await;
        check_previous(&replica, &ids, &names, step, SEED).await;
        assert_eq!(
            replica.inner.take().await.reader.state,
            domain.inner.take().await.reader.state,
            "seed={SEED:#x} step={step}: replica must see the writer's state"
        );
        if step % 40 == 0 {
            // Publish a staged checkpoint's floor, then reopen from storage.
            domain
                .commit_actions(vec![position("source/a", "", Some(vec![1]))])
                .await
                .expect("publish floor");
            let opened =
                object_store_occ::headlog::Reader::open(Arc::clone(&store), prefix.clone())
                    .await
                    .expect("read head")
                    .1;
            assert!(
                opened.checkpoint_root.is_some(),
                "seed={SEED:#x} step={step}: checkpoint must be exercised"
            );
            domain = Domain::open_with_config(
                Arc::clone(&store),
                prefix.clone(),
                config,
                false,
                None,
                "a",
                None,
            )
            .await
            .expect("checkpoint reopen");
            check(&domain, step, SEED).await;
        }
    }
}
