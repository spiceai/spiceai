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

//! Cayenne integration tests that share the default allocator, linked once.
//!
//! Each `tests/<name>.rs` is a module here rather than its own test target, so
//! the crate's dependencies are linked once instead of once per file. Tests that
//! measure process-wide live bytes share the `isolated` target and its counting
//! global allocator. The `chDB` result-correctness lane stays separate because
//! `chDB` and `DuckDB` cannot both run in one process; the `DuckDB` lanes are
//! modules here.
//!
//! nextest runs every test in a process of its own, so a test here may change
//! process-global state as long as it calls `common::require_process_per_test`
//! first; under plain `cargo test` that call fails the test before it changes
//! anything its neighbours would see.

#![expect(
    clippy::expect_used,
    reason = "set-up and helpers outside `#[test]` functions fail fast with `expect`"
)]

#[macro_use]
mod common;
#[path = "correctness/support/mod.rs"]
mod support;

mod acid_compliance_test;
mod adaptive_layout_test;
mod anti_join_sort_merge_null_aware_test;
mod bake_inline_rows_test;
mod bulk_load_fold_test;
mod bulk_load_index_coverage_test;
mod catalog_concurrency_test;
mod catalog_same_size_damage_test;
mod catalog_selector_test;
mod cdc_compaction_delete_race_test;
mod checkpoint_write_sizing_test;
mod cold_planning_cost_test;
mod cold_promotion_warm_only_test;
mod cold_tier_pruning_test;
mod cold_tier_statistics_test;
mod cold_tier_test;
mod cold_tier_trigger_test;
mod column_stats_test;
mod commit_overwrite_atomicity_test;
mod cross_partition_overwrite_test;
mod cte_materialization_query_test;
mod data_file_lifecycle_test;
mod data_inlining_test;
mod datafusion_dictionary_group_by_backport_test;
mod datafusion_dynamic_filter_backports_test;
mod datafusion_ordered_scan_backport_test;
mod datafusion_tdigest_radix_sort_test;
mod datalake_merge_protected_snapshot_test;
mod deletion_mode_harness;
mod deletion_strategy_detection_test;
mod deletion_strategy_test;
mod deletion_test;
mod deletion_vector_bug_test;
mod deletion_vector_integration_test;
mod delta_encoding_test;
mod disk_cache_process_lifecycle_test;
mod disk_cache_test;
mod dynamic_filter_sharing_lineage_test;
mod file_aggregate_cache_test;
mod file_based_retention_delete_test;
mod file_pruning_test;
mod file_scan_statistics_source_test;
mod filtered_delete_scan_test;
mod fixed_offset_timezone_test;
mod fixture_lock_test;
mod fixture_pairing_test;
mod float_equality_pushdown_test;
mod float_nan_predicate_test;
mod float_zero_predicate_test;
mod fold_listing_cache_test;
mod hour_key_planning_bench;
mod in_list_null_semantics_test;
mod incremental_stats_test;
mod indexed_upsert_test;
mod ingest_fsync_regression_test;
mod inline_flush_concurrency_test;
mod inline_flush_latency_bench;
mod inline_tombstone_reclaim_test;
mod inline_with_pending_deletions_test;
mod instance_isolation_test;
mod int64_pk_deletion_test;
mod integration_test;
mod json_key_rewrite_test;
mod keybased_deletion_test;
mod large_upsert_test;
mod layout_pruning_ab_test;
mod light_encode_roundtrip;
mod limit_underdelivery_key_deletion_regression_test;
mod listing_cache_retention_race_test;
mod lookup_index_budget_test;
mod lookup_index_composition_test;
mod lookup_index_lifecycle_test;
mod lookup_index_memory_mode_test;
mod lookup_index_paging_test;
mod lookup_index_test;
mod lookup_index_widening_test;
mod maintained_aggregate_filter_test;
mod maintained_aggregate_pushed_filter_test;
mod maintained_aggregate_serve_soundness_test;
mod max_column_count_test;
mod mem_tier_budget_fallback_upsert_test;
mod mem_tier_budget_sharded_release_test;
mod mem_tier_durable_atomicity_test;
mod mem_tier_overwrite_retention_test;
mod mem_tier_seal_restart_test;
mod memory_accounting_test;
mod memory_mode_cdc_delete_test;
mod memory_mode_dml_semantics_test;
mod multi_partition_test;
mod mutation_model_test;
mod mutation_property_test;
mod mutation_roundtrip_test;
mod null_equal_join_dynamic_filter_test;
mod object_native_commit_fault_test;
mod object_native_data_test;
mod object_native_local_location_test;
mod object_native_log_collection_test;
mod object_native_mem_tier_publication_test;
mod object_native_partition_key_test;
mod object_native_replica_test;
mod object_native_schema_replay_test;
mod object_native_source_replay_test;
mod object_native_transaction_test;
mod object_native_whole_file_delete_test;
mod object_native_writer_lease_test;
mod object_store_reclaim_test;
mod on_conflict_edge_cases_test;
mod on_conflict_test;
mod orphan_dv_compaction_test;
mod orphan_sweep_test;
mod overtaken_staged_write_test;
mod overwrite_concurrent_scan_atomicity_test;
mod overwrite_resurrection_test;
mod p1_subset_path_test;
mod partition_chunking_test;
mod partition_pruning_test;
mod partitioned_overlay_test;
mod per_dataset_store_test;
mod position_based_deletion_test;
mod position_delete_inline_test;
mod position_mode_reclaim_test;
mod position_mode_upsert_test;
mod predicate_cache_test;
mod predicate_delete_ram_tier_rows;
mod protected_snapshot_projection_test;
mod proven_conjunct_removal_test;
mod proven_true_filter_test;
mod read_time_filtering_test;
mod result_correctness_census_test;
mod result_correctness_inventory_test;
#[cfg(feature = "result-correctness-duckdb")]
mod result_correctness_standalone_engines_test;
#[cfg(feature = "result-correctness-duckdb")]
mod result_correctness_vs_duckdb_test;
mod result_correctness_vs_sqlite_test;
mod retention_test;
mod rustfs_store_conformance_test;
mod scalar_function_pushdown_test;
mod scan_projection_pushdown_test;
mod scan_view_retention_test;
mod selective_join_pk_probe_test;
mod selective_scan_memory_branch_test;
mod shared_metastore_concurrency_test;
mod similar_to_semantics_test;
mod small_file_compaction_position_mode_test;
mod small_files_compaction_test;
mod snapshot_cleanup_convergence_test;
mod sort_merge_join_filter_column_order_test;
mod sort_merge_join_limit_test;
mod sort_rewrite_test;
mod staged_append_test;
mod stats_aggregate_decimal_avg_test;
mod stats_edge_cases_test;
mod string_bounds_statistics_test;
mod timestamp_unit_roundtrip_test;
mod topk_file_order_test;
mod uncommitted_file_adoption_test;
mod unfinished_upload_sweep_test;
mod update_test;
mod upsert_with_pending_deletions_test;
mod vortex_compressible_test;
mod vortex_task_cancellation;
mod write_back_pk_shapes_test;
mod zone_filter_test;
