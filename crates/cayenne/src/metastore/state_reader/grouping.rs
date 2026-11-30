// Copyright 2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Derived grouping indexes; never serialized into the authoritative state.

use cayenne_metastore_actions::{
    DatasetState, Kind, Record,
    state::{SharedMap, SharedSet},
};
use std::collections::BTreeSet;

/// Kept in the same persistent collections as the [`DatasetState`] it is
/// derived from, nested ones included: a copy of the reader shares them, so a
/// record applied to the copy costs what it changes, not the partition count.
#[derive(Clone, Default)]
pub(super) struct GroupingIndex {
    names: SharedMap<String, SharedSet<String>>,
    table_names: SharedMap<String, String>,
    partitions: SharedMap<String, SharedMap<String, [String; 2]>>,
    // Counts retain a candidate when several partitions of a parent name it.
    parents: SharedMap<String, SharedMap<String, usize>>,
    children: SharedMap<String, String>,
}

impl GroupingIndex {
    pub(super) fn from_state(state: &DatasetState) -> Self {
        let mut index = Self::default();
        let mut changed = BTreeSet::new();
        for id in state.tables.keys() {
            index.add_table(state, id, &mut changed);
        }
        index.refresh_children(changed);
        index
    }

    pub(super) fn dataset_table<'a>(&'a self, id: &'a str) -> &'a str {
        self.children.get(id).map_or(id, String::as_str)
    }

    pub(super) fn table_named(&self, name: &str) -> Option<&String> {
        self.names.get(name)?.get_min()
    }

    /// Update only identities touched by structural actions. A committing
    /// Resolve can apply a prepared partition change within its footprint.
    pub(super) fn update(&mut self, state: &DatasetState, record: &Record) {
        let mut tables = BTreeSet::new();
        let mut partitions = BTreeSet::new();
        for action in &record.actions {
            match action.kind.as_ref() {
                Some(Kind::CreateTable(table)) => {
                    tables.insert(table.table_id.as_str());
                }
                Some(Kind::DropTable(table)) => {
                    tables.insert(table.table_id.as_str());
                }
                Some(Kind::AddPartition(partition)) => {
                    partitions
                        .insert((partition.table_id.as_str(), partition.partition_id.as_str()));
                }
                Some(Kind::Resolve(resolve)) if resolve.commit => {
                    tables.extend(resolve.footprint.iter().map(String::as_str));
                }
                _ => {}
            }
        }
        let mut changed = BTreeSet::new();
        // Remove every old identity before installing the final state: a record
        // may drop and recreate a name, or replace a partition's values.
        for id in &tables {
            self.remove_table(id, &mut changed);
        }
        for id in &tables {
            self.add_table(state, id, &mut changed);
        }
        for (id, partition) in partitions {
            if tables.contains(id) {
                continue;
            }
            self.remove_partition(id, partition, &mut changed);
            self.add_partition(state, id, partition, &mut changed);
        }
        self.refresh_children(changed);
    }

    fn add_table(&mut self, state: &DatasetState, id: &str, changed: &mut BTreeSet<String>) {
        let Some(table) = state.tables.get(id) else {
            return;
        };
        self.names
            .entry(table.name.clone())
            .or_default()
            .insert(id.to_string());
        self.table_names.insert(id.to_string(), table.name.clone());
        changed.insert(table.name.clone());
        for partition in table.partitions.keys() {
            self.add_partition(state, id, partition, changed);
        }
    }

    fn remove_table(&mut self, id: &str, changed: &mut BTreeSet<String>) {
        if let Some(name) = self.table_names.remove(id) {
            if let Some(ids) = self.names.get_mut(&name) {
                ids.remove(id);
                if ids.is_empty() {
                    self.names.remove(&name);
                }
            }
            changed.insert(name);
        }
        self.children.remove(id);
        if let Some(partitions) = self.partitions.remove(id) {
            for (_, candidates) in partitions {
                self.remove_candidates(id, candidates, changed);
            }
        }
    }

    fn add_partition(
        &mut self,
        state: &DatasetState,
        id: &str,
        partition: &str,
        changed: &mut BTreeSet<String>,
    ) {
        let Some(table) = state.tables.get(id) else {
            return;
        };
        let Some(values) = table.partitions.get(partition) else {
            return;
        };
        let candidates =
            crate::partition_naming::partition_child_candidate_names(&table.name, &values.values);
        for name in &candidates {
            *self
                .parents
                .entry(name.clone())
                .or_default()
                .entry(id.to_string())
                .or_default() += 1;
            changed.insert(name.clone());
        }
        self.partitions
            .entry(id.to_string())
            .or_default()
            .insert(partition.to_string(), candidates);
    }

    fn remove_partition(&mut self, id: &str, partition: &str, changed: &mut BTreeSet<String>) {
        if let Some(candidates) = self
            .partitions
            .get_mut(id)
            .and_then(|partitions| partitions.remove(partition))
        {
            self.remove_candidates(id, candidates, changed);
        }
    }

    fn remove_candidates(
        &mut self,
        id: &str,
        candidates: [String; 2],
        changed: &mut BTreeSet<String>,
    ) {
        for name in candidates {
            if let Some(parents) = self.parents.get_mut(&name) {
                if let Some(count) = parents.get_mut(id) {
                    *count -= 1;
                    if *count == 0 {
                        parents.remove(id);
                    }
                }
                if parents.is_empty() {
                    self.parents.remove(&name);
                }
            }
            changed.insert(name);
        }
    }

    fn refresh_children(&mut self, changed: BTreeSet<String>) {
        for name in changed {
            if let Some(ids) = self.names.get(&name) {
                for id in ids {
                    if let Some(parent) = self
                        .parents
                        .get(&name)
                        .and_then(SharedMap::get_min)
                        .map(|(id, _)| id)
                    {
                        self.children.insert(id.clone(), parent.clone());
                    } else {
                        self.children.remove(id);
                    }
                }
            }
        }
    }
}
