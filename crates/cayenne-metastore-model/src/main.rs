// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

use cayenne_metastore_model::{Kind, cite_check, run, runs, serve};

// Checking clones and drops a state per transition; allocation dominates the
// system allocator's profile.
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<(), String> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        Some("list") => {
            let filter = args.get(1).map(String::as_str);
            if let Some(f) = filter
                && f != "replayed"
                && !Kind::ALL.iter().any(|k| k.name() == f)
            {
                let kinds: Vec<&str> = Kind::ALL.iter().map(|k| k.name()).collect();
                return Err(format!(
                    "Unknown filter {f}; use {} or replayed",
                    kinds.join(", ")
                ));
            }
            for r in runs() {
                let shown = match filter {
                    None => true,
                    Some("replayed") => r.replayed(),
                    Some(kind) => r.kind().name() == kind,
                };
                if shown {
                    println!(
                        "{:<17} {:<8} {r:?}",
                        r.kind().name(),
                        if r.replayed() { "replayed" } else { "-" }
                    );
                }
            }
        }
        Some("run") => run(args.get(1).ok_or("Usage: run <name>")?)?,
        Some("serve") => serve(
            args.get(1).ok_or("Usage: serve <name> [address]")?,
            args.get(2).map_or("127.0.0.1:3000", String::as_str),
        )?,
        Some("quick") => {
            let mut failed = false;
            for name in [
                "remote-maintenance-minimal",
                "read-transaction-widened-1",
                "position-delete",
                "read-rule2",
                "read-widened-rule2-3",
                "read-widened-delivery-1",
                "cold-promotion",
                "compaction-handout-reached",
                "compaction-handout-keyed-reached",
                "compaction-handout-protected-reached",
                "read-progress",
                "read-same-key",
                "source-positions",
                "ingest-update-design-1-exhaust",
                "dataset-create",
                "dataset-drop",
                "registry-create",
                "definitions",
                "definitions-unrecorded",
                "schema",
                "commits-restart-turnover",
                "unknown-action-refusal",
                "naming",
                "object-names",
                "data-files",
                "data-files-retire",
                "data-files-retire-remote",
                "reads-linearizable",
                "reads-bounded",
                "table-seq",
                "delete-coverage",
                "delete-coverage-inline",
                "pk-index-checkpoint",
                "mem-tier-seal-delete-only",
                "seq-order-2-exhaust",
                "seq-order-two-writers-2-exhaust",
                "commits-retry",
                "commits-retry-expiry",
                "standby",
                "standby-reads",
                "standby-reads-install",
                "standby-reads-lost-response",
                "standby-reads-reclaim",
                "commits-etag",
                "commits-commit-focus-copy-2-exhaust",
                "commits-storage-2-exhaust",
                "window-storage-7-exhaust",
                "concurrent-floor-aligned-6-exhaust",
                "unknown-outcome-wait-2-exhaust",
                "retention",
                "retention-deadline",
                "window-txn-0-exhaust",
                "concurrent-txn-overlap-0-exhaust",
                "concurrent-txn-disjoint-0-exhaust",
            ] {
                if let Err(error) = run(name) {
                    eprintln!("{error}");
                    failed = true;
                }
            }
            if failed {
                return Err("Unexpected outcomes; see RESULT lines".into());
            }
        }
        Some("all") => {
            let mut failed = false;
            for r in runs() {
                if let Err(e) = run(r.name) {
                    eprintln!("{e}");
                    failed = true;
                }
            }
            if failed {
                return Err("Unexpected outcomes; see RESULT lines".into());
            }
        }
        Some("cite-check") => {
            let mut docs = Vec::new();
            for path in &args[1..] {
                let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
                docs.push((path.clone(), text));
            }
            let problems = cite_check(&docs);
            for p in &problems {
                println!("{p}");
            }
            if !problems.is_empty() {
                return Err(format!("{} citation problems", problems.len()));
            }
            println!("CITATIONS ok: {} documents", docs.len());
        }
        _ => {
            return Err(
                "Usage: cayenne-metastore-model list [kind|replayed] | run <name> | serve <name> [address] | quick | all | cite-check <doc>…"
                    .into(),
            );
        }
    }
    Ok(())
}
