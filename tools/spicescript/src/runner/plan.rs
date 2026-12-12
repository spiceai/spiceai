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

//! Structural source checks for differential corpora. These preserve the
//! runtime differential suite's contract: every source must read Cayenne,
//! or federation must evaluate the whole query except a named local expression.

use anyhow::{Result, ensure};

use crate::script::PlanEvaluation;

/// One operator of a physical plan: its name, and its depth in the tree.
struct Operator<'a> {
    name: &'a str,
    depth: usize,
    /// The operator's whole line, with its details.
    line: &'a str,
}

/// The operators of `physical`, in plan order, each with its indentation as
/// its depth.
fn operators(physical: &str) -> Vec<Operator<'_>> {
    physical
        .lines()
        .filter_map(|line| {
            let name = line.split([':', ' ']).find(|token| !token.is_empty())?;
            Some(Operator {
                name,
                depth: line.len() - line.trim_start().len(),
                line,
            })
        })
        .collect()
}

/// Each operator of `operators` with no child, a source its rows come from,
/// with the names of the operators above it.
fn leaves<'o, 'a>(operators: &'o [Operator<'a>]) -> Vec<(&'o Operator<'a>, Vec<&'a str>)> {
    let mut above: Vec<&Operator<'a>> = Vec::new();
    let mut leaves = Vec::new();
    for (i, op) in operators.iter().enumerate() {
        while above.last().is_some_and(|parent| parent.depth >= op.depth) {
            above.pop();
        }
        if operators
            .get(i + 1)
            .is_none_or(|next| next.depth <= op.depth)
        {
            leaves.push((op, above.iter().map(|parent| parent.name).collect()));
        }
        above.push(op);
    }
    leaves
}

pub(super) fn check(physical: &str, evaluation: PlanEvaluation, kept_local: &str) -> Result<()> {
    const REMOTE: &[&str] = &["VirtualExecutionPlan", "SqlExec", "DuckSqlExec"];
    const WRAPPERS: &[&str] = &[
        "SchemaCastScanExec",
        "CooperativeExec",
        "BytesProcessedExec",
    ];
    const PLUMBING: &[&str] = &["RepartitionExec", "CoalesceBatchesExec"];
    let ops = operators(physical);
    ensure!(!ops.is_empty(), "physical plan has no operators");
    if matches!(evaluation, PlanEvaluation::Cayenne) {
        for (leaf, above) in leaves(&ops) {
            ensure!(
                leaf.name == "CayenneAccelerationExec"
                    || above.contains(&"CayenneAccelerationExec")
                    || ["PlaceholderRowExec", "EmptyExec"].contains(&leaf.name),
                "the plan reads {}, outside Cayenne:\n{physical}",
                leaf.name
            );
        }
        return Ok(());
    }
    let remote: Vec<_> = ops.iter().filter(|op| REMOTE.contains(&op.name)).collect();
    ensure!(
        !remote.is_empty(),
        "the plan sends no SQL to the source:\n{physical}"
    );
    let local: Vec<_> = ops
        .iter()
        .filter(|op| !WRAPPERS.contains(&op.name) && !REMOTE.contains(&op.name))
        .collect();
    if kept_local.is_empty() {
        ensure!(
            local.is_empty(),
            "Spice evaluates part of the query instead of federating it:\n{physical}"
        );
    } else {
        let expression = kept_local.to_uppercase();
        let keeps = |op: &&Operator<'_>| op.line.to_uppercase().contains(&expression);
        ensure!(
            local.iter().any(keeps)
                && local
                    .iter()
                    .all(|op| keeps(op) || PLUMBING.contains(&op.name)),
            "Spice must evaluate only `{kept_local}` locally:\n{physical}"
        );
        ensure!(
            !remote.iter().any(|op| op
                .line
                .find("sql=")
                .is_some_and(|at| op.line[at + 4..].to_uppercase().contains(&expression))),
            "`{kept_local}` was sent to the source:\n{physical}"
        );
    }
    Ok(())
}
