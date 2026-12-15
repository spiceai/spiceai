/*
Copyright 2024-2025 The Spice.ai OSS Authors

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

use aws_config::Region;
use aws_credential_types::Credentials;
use aws_sdk_credential_bridge::default_aws_config;
use s3_vectors::{Client, DeleteIndexInput, S3Vectors};
use serde_json::json;
use spicepod::{
    acceleration::Acceleration,
    component::dataset::Dataset,
    param::Params,
    semantic::{Column, ColumnLevelEmbeddingConfig},
};

use crate::models::search::{SearchTestCase, SearchTestType, vectors_nonfilterable_col};

pub(crate) mod search {
    use crate::{
        configure_test_datafusion,
        models::{
            get_mega_science_dataset, get_mega_science_view,
            hf::get_model_to_vec_embeddings,
            s3_vectors::{
                basic_vector_search_tests, basic_vector_search_tests_on_table, delete_index,
                vectors_filterable_col,
            },
            search::{
                SearchTestCase, SearchTestType, replace_s3_vector_index_names,
                run_search_w_explain, vectors_nonfilterable_col,
            },
        },
        utils::verify_env_secret_exists,
    };

    use anyhow::anyhow;
    use app::AppBuilder;
    use datafusion::common::TableReference;
    use serde_json::json;
    use spicepod::{
        component::{dataset::Dataset, embeddings::EmbeddingChunkConfig},
        param::ParamValue,
        semantic::{Column, ColumnLevelEmbeddingConfig, FullTextSearchConfig},
        vector::VectorStore,
    };
    use std::sync::Arc;

    use app::App;
    use futures::StreamExt;
    use runtime::Runtime;

    use crate::DEFAULT_TRACING_MODELS;
    use crate::models::s3_vectors::get_package_delivery_dataset;
    use crate::utils::{register_test_connectors, runtime_ready_check};

    async fn add_mega_science_view_from_ds(
        mut app: AppBuilder,
        ds: &Dataset,
    ) -> Result<AppBuilder, anyhow::Error> {
        let (view_ds, mut views) = get_mega_science_view(
            Some("qs_view"),
            ds.columns.iter().find(|c| c.name == "question").cloned(),
            ds.columns.iter().find(|c| c.name == "answer").cloned(),
        );
        app = app.with_dataset(view_ds);

        let bkt = ds
            .vectors
            .as_ref()
            .and_then(|v| v.params.as_ref())
            .and_then(|p| p.data.get("s3_vectors_bucket"))
            .map(ParamValue::as_string)
            .ok_or(anyhow!("Dataset has no 's3_vectors_bucket'"))?;

        let idx = ds
            .vectors
            .as_ref()
            .and_then(|v| v.params.as_ref())
            .and_then(|p| p.data.get("s3_vectors_index"))
            .map(ParamValue::as_string)
            .ok_or(anyhow!("Dataset has no 's3_vectors_index'"))?;

        // Last is `view` we want to test upon
        if let Some(mut v) = views.pop() {
            let store =
                init_vector_store_w_index_name(&bkt, format!("{idx}-view").as_str(), true).await?;
            v.vectors = Some(store);

            app = app.with_view(v);
        }

        // Add dependent views.
        for v in views {
            app = app.with_view(v);
        }

        Ok(app)
    }

    #[tokio::test]
    async fn basic_functionality() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));

        let mut ds = get_mega_science_dataset(
            Some("qs"),
            None,
            Some(Column::new("answer").with_embedding(
                ColumnLevelEmbeddingConfig::model("potion-base-2M").with_row_id("id"),
            )),
        );
        ds.vectors = Some(init_vector_store("spice-ci-tests-s3-vectors-basic", true).await?);
        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        run_search_w_explain(
            app.build(),
            [
                basic_vector_search_tests("s3vectors_basic"),
                basic_vector_search_tests_on_table("s3vectors_basic_view", "qs_view"),
            ]
            .concat(),
            true,
            true,
        )
        .await
    }

    #[tokio::test]
    async fn hybrid_w_vector_engine() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));
        let mut ds = get_mega_science_dataset(
            Some("qs"),
            Some(
                Column::new("question")
                    .with_full_text_search(FullTextSearchConfig::enabled().with_row_id("id")),
            ),
            Some(Column::new("answer").with_embedding(
                ColumnLevelEmbeddingConfig::model("potion-base-2M").with_row_id("id"),
            )),
        );
        ds.vectors = Some(init_vector_store("spice-ci-tests-s3-vectors-hybrid", true).await?);
        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        let cases = vec![
            SearchTestCase::new(
                "s3vectors_hybrid_basic",
                SearchTestType::Http(json!({
                    "text": "second",
                    "limit": 4,
                    "datasets": ["qs"],
                })),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_additional_columns",
                SearchTestType::Http(json!({
                    "text": "second",
                    "limit": 4,
                    "datasets": ["qs"],
                    "additional_columns": ["question"],
                })),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_additional_columns2",
                SearchTestType::Http(json!({
                    "text": "second",
                    "limit": 4,
                    "datasets": ["qs"],
                    "additional_columns": ["answer"],
                })),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_with_where",
                SearchTestType::Http(json!({
                    "text": "secondary",
                    "datasets": ["qs"],
                    "where": "subject!='math'",
                    "limit": 4,
                })),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_vector_search_sql_basic",
                SearchTestType::from_sql(
                    "SELECT id, answer, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                ),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_vector_search_sql_w_question",
                SearchTestType::from_sql(
                    "SELECT id, question, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                ),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_vector_search_text_search",
                SearchTestType::from_sql(
                    "SELECT id, answer, trunc(_score, 3) FROM text_search(qs, 'second') order by _score desc, id LIMIT 4",
                ),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_vector_search_text_search_w_embedding",
                SearchTestType::from_sql(
                    "SELECT id, answer, array_length(answer_embedding), trunc(_score, 3) FROM text_search(qs, 'second') order by _score desc, id LIMIT 4",
                ),
            ),
            SearchTestCase::new(
                "s3vectors_hybrid_vector_search_text_search_w_answer",
                SearchTestType::from_sql(
                    "SELECT id, answer, trunc(_score, 3) FROM text_search(qs, 'second') order by _score desc, id LIMIT 4",
                ),
            ),
        ];
        run_search_w_explain(
            app.build(),
            [
                // Run all tests cases on dataset `qs`, and view `qs_view`.
                cases
                    .iter()
                    .map(|c| {
                        let mut case = c.replace_table(
                            &TableReference::parse_str("qs"),
                            &TableReference::parse_str("qs_view"),
                        );
                        case.name = case
                            .name
                            .replace("s3vectors_hybrid_", "s3vectors_hybrid_view_");
                        case
                    })
                    .collect(),
                cases,
            ]
            .concat(),
            true,
            true,
        )
        .await
    }

    #[tokio::test]
    async fn multiple_embeddings() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));

        let mut ds = get_mega_science_dataset(
            Some("qs"),
            Some(Column::new("question").with_embedding(
                ColumnLevelEmbeddingConfig::model("potion-base-2M").with_row_id("id"),
            )),
            Some(Column::new("answer").with_embedding(
                ColumnLevelEmbeddingConfig::model("potion-base-2M").with_row_id("id"),
            )),
        );
        let vector_store = init_vector_store("spice-ci-tests-s3-vectors-hybrid", true).await?;
        ds.vectors = Some(vector_store);

        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        run_search_w_explain(
            app.build(),
            [
                basic_vector_search_tests("s3vectors_multiple_embeddings"),
                basic_vector_search_tests_on_table("s3vectors_multiple_embeddings_view", "qs_view"),
                vec![
                SearchTestCase::new(
                    "s3vectors_multiple_embeddings_additional_columns2",
                    SearchTestType::Http(json!({
                        "text": "second",
                        "limit": 4,
                        "datasets": ["qs"],
                        "additional_columns": ["answer"],
                    })),
                ),
                SearchTestCase::new(
                    "s3vectors_multiple_embeddings_view_additional_columns2",
                    SearchTestType::Http(json!({
                        "text": "second",
                        "limit": 4,
                        "datasets": ["qs_view"],
                        "additional_columns": ["answer"],
                    })),
                ),
                SearchTestCase::new(
                    "s3vectors_multiple_embeddings_vector_search_questions",
                    SearchTestType::from_sql(
                        "SELECT id, answer, trunc(_score, 3) FROM vector_search(qs, 'second', question) order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vectors_multiple_embeddings_view_vector_search_questions",
                    SearchTestType::from_sql(
                        "SELECT id, answer, trunc(_score, 3) FROM vector_search(qs_view, 'second', question) order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vectors_multiple_embeddings_vector_search_w_embeddings",
                    SearchTestType::from_sql(
                        "SELECT id, answer, array_length(question_embedding), array_length(answer_embedding), trunc(_score, 3) FROM vector_search(qs, 'second', question) order by _score desc, id LIMIT 4",
                    ),
                ),

                SearchTestCase::new(
                    "s3vectors_multiple_embeddings_view_vector_search_w_embeddings",
                    SearchTestType::from_sql(
                        "SELECT id, answer, array_length(question_embedding), array_length(answer_embedding), trunc(_score, 3) FROM vector_search(qs_view, 'second', question) order by _score desc, id LIMIT 4",
                    ),
                ),
                ]].concat(),
            true,
            true,
        )
        .await
    }

    #[tokio::test]
    async fn multi_column_primary_key() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));
        let mut ds = get_mega_science_dataset(
            Some("qs"),
            None,
            Some(
                Column::new("answer").with_embedding(
                    ColumnLevelEmbeddingConfig::model("potion-base-2M")
                        .with_row_id("id")
                        .with_row_id("question"),
                ),
            ),
        );
        let vector_store = init_vector_store("spice-ci-tests-s3-vectors-compose-pk", true).await?;
        ds.vectors = Some(vector_store);
        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        run_search_w_explain(
            app.build(),

            [basic_vector_search_tests("s3vectors_composite"),
                basic_vector_search_tests_on_table("s3vectors_composite_view", "qs_view"),
                vec![
                SearchTestCase::new(
                    "s3vector_composite_vector_search_sql_composite_key",
                    SearchTestType::from_sql(
                        "SELECT id, question, answer, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_composite_view_vector_search_sql_composite_key",
                    SearchTestType::from_sql(
                        "SELECT id, question, answer, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_composite_vector_search_sql_filters",
                    SearchTestType::from_sql(
                        "SELECT question, answer, trunc(_score, 3) as _score FROM vector_search(qs, 'secondary') where id > 10 order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_composite_view_vector_search_sql_filters",
                    SearchTestType::from_sql(
                        "SELECT question, answer, trunc(_score, 3) as _score FROM vector_search(qs_view, 'secondary') where id > 10 order by _score desc, id LIMIT 4",
                    ),
                )]].concat(),
            true,
            true,
        )
        .await
    }

    /// A row whose `row_id` has a NULL component is found and read back like any other row:
    /// `vector_search` returns it with its own columns, and a scan of the dataset reads its
    /// embedding back from the index. The key is (question, id); rows 2, 4 and 5 have no
    /// `question`. Every expected value comes from the rows written below.
    #[tokio::test]
    async fn null_primary_key_component() -> Result<(), anyhow::Error> {
        let _tracing = crate::init_tracing(DEFAULT_TRACING_MODELS);

        let dir = tempfile::tempdir()?;
        let jsonl = dir.path().join("docs.jsonl");
        std::fs::write(
            &jsonl,
            [
                r#"{"id": 0, "question": "q0", "tag": "t0", "answer": "shared answer zero"}"#,
                r#"{"id": 1, "question": "q1", "tag": "t1", "answer": "shared answer one"}"#,
                r#"{"id": 2, "question": null, "tag": "t2", "answer": "shared answer two"}"#,
                r#"{"id": 3, "question": "q3", "tag": "t3", "answer": "other text three"}"#,
                r#"{"id": 4, "question": null, "tag": "t4", "answer": "other text four"}"#,
                r#"{"id": 5, "question": null, "tag": "t5", "answer": "shared answer five"}"#,
            ]
            .join("\n"),
        )?;
        let mut ds = Dataset::new(format!("file://{}", jsonl.display()), "docs");
        ds.columns = vec![
            Column::new("answer").with_embedding(
                ColumnLevelEmbeddingConfig::model("potion-base-2M")
                    .with_row_id("question")
                    .with_row_id("id"),
            ),
        ];
        ds.acceleration = Some(spicepod::acceleration::Acceleration {
            enabled: true,
            ..Default::default()
        });
        // A bounded set of index names, as `init_vector_store` keeps, under a prefix of its own.
        ds.vectors = Some(
            init_vector_store_w_index_name(
                "spice-ci-tests-s3-vectors-compose-pk",
                format!("test-null-key-{}", rand::random::<u8>()).as_str(),
                true,
            )
            .await?,
        );

        let app = AppBuilder::new("search_app")
            .with_embedding(get_model_to_vec_embeddings(
                "minishlab/potion-base-2M",
                "potion-base-2M",
            ))
            .with_dataset(ds)
            .build();
        let rt = start_app(app).await?;

        // Every row, each with its own `tag`.
        let found = query_strings(
            &rt,
            "SELECT concat_ws('|', CAST(id AS VARCHAR), coalesce(question, '<null>'), tag) \
             FROM vector_search(docs, 'shared', 10) ORDER BY id",
        )
        .await?;
        assert_eq!(
            found,
            [
                "0|q0|t0",
                "1|q1|t1",
                "2|<null>|t2",
                "3|q3|t3",
                "4|<null>|t4",
                "5|<null>|t5"
            ]
        );

        // Every row's embedding, read back from the index.
        let embedded = query_strings(
            &rt,
            "SELECT concat_ws('|', CAST(id AS VARCHAR), coalesce(question, '<null>'), \
             CAST(array_length(answer_embedding) > 0 AS VARCHAR)) FROM docs ORDER BY id",
        )
        .await?;
        assert_eq!(
            embedded,
            [
                "0|q0|true",
                "1|q1|true",
                "2|<null>|true",
                "3|q3|true",
                "4|<null>|true",
                "5|<null>|true"
            ]
        );
        Ok(())
    }

    /// The first column of every row a query returns, as text.
    async fn query_strings(rt: &Runtime, query: &str) -> Result<Vec<String>, anyhow::Error> {
        let mut query_result = rt
            .datafusion()
            .query_builder(query)
            .build()
            .run()
            .await
            .map_err(|e| anyhow::anyhow!(e))?;

        let mut values = vec![];
        while let Some(batch) = query_result.data.next().await {
            let batch = batch?;
            for row in 0..batch.num_rows() {
                values.push(arrow::util::display::array_value_to_string(
                    batch.column(0),
                    row,
                )?);
            }
        }
        Ok(values)
    }

    #[tokio::test]
    async fn with_chunking_metadata() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));
        let mut ds = get_mega_science_dataset(
            Some("qs"),
            None,
            Some(vectors_nonfilterable_col(
                Column::new("answer").with_embedding(
                    ColumnLevelEmbeddingConfig::model("potion-base-2M")
                        .with_row_id("id")
                        .chunking(
                            EmbeddingChunkConfig::enabled()
                                .target_chunk_size(64)
                                .trim_whitespace(true),
                        ),
                ),
            )),
        );
        let vector_store =
            init_vector_store("spice-ci-tests-s3-vectors-chunking-metadata", true).await?;
        ds.vectors = Some(vector_store);

        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        run_search_w_explain(
            app.build(),
            [basic_vector_search_tests("s3vectors_chunking_metadata"),
                basic_vector_search_tests_on_table("s3vectors_chunking_metadata_view", "qs_view"),
                vec![
                SearchTestCase::new(
                    "s3vector_chunking_metadata_vector_search_sql_match",
                    SearchTestType::from_sql(
                        "SELECT id, _match, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_metadata_view_vector_search_sql_match",
                    SearchTestType::from_sql(
                        "SELECT id, _match, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_metadata_vector_search_sql_offset",
                    SearchTestType::from_sql(
                        "SELECT id, answer_offset, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score DESC, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_metadata_view_vector_search_sql_offset",
                    SearchTestType::from_sql(
                        "SELECT id, answer_offset, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score DESC, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_metadata_vector_search_sql_match_and_underlying",
                    SearchTestType::from_sql(
                        "SELECT id, _match, answer, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_metadata_view_vector_search_sql_match_and_underlying",
                    SearchTestType::from_sql(
                        "SELECT id, _match, answer, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score desc, id LIMIT 4",
                    ),
                )]].concat(),
            true,
            true,
        )
        .await
    }

    #[tokio::test]
    async fn with_chunking() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));
        let mut ds = get_mega_science_dataset(
            Some("qs"),
            None,
            Some(
                Column::new("answer").with_embedding(
                    ColumnLevelEmbeddingConfig::model("potion-base-2M")
                        .with_row_id("id")
                        .chunking(
                            EmbeddingChunkConfig::enabled()
                                .target_chunk_size(64)
                                .trim_whitespace(true),
                        ),
                ),
            ),
        );
        let vector_store = init_vector_store("spice-ci-tests-s3-vectors-chunking", true).await?;
        ds.vectors = Some(vector_store);

        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        run_search_w_explain(
            app.build(),
            [
                basic_vector_search_tests("s3vectors_chunking"),
                basic_vector_search_tests_on_table("s3vectors_chunking_view", "qs_view"),
                vec![
                SearchTestCase::new(
                    "s3vector_chunking_vector_search_sql_match",
                    SearchTestType::from_sql(
                        "SELECT id, _match, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_view_vector_search_sql_match",
                    SearchTestType::from_sql(
                        "SELECT id, _match, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_vector_search_sql_offset",
                    SearchTestType::from_sql(
                        "SELECT id, answer_offset, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score DESC, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_view_vector_search_sql_offset",
                    SearchTestType::from_sql(
                        "SELECT id, answer_offset, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score DESC, id LIMIT 4",
                    ),
                ),
                // TODO: This is performing a needless join (since search_field is in vector index, `match` can be computed without base table).
                // Tracking: `<https://github.com/spiceai/spiceai/issues/7512>`
                SearchTestCase::new(
                    "s3vector_chunking_vector_search_sql_match_and_underlying",
                    SearchTestType::from_sql(
                        "SELECT id, _match, answer, trunc(_score, 3) FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                    ),
                ),
                SearchTestCase::new(
                    "s3vector_chunking_view_vector_search_sql_match_and_underlying",
                    SearchTestType::from_sql(
                        "SELECT id, _match, answer, trunc(_score, 3) FROM vector_search(qs_view, 'second') order by _score desc, id LIMIT 4",
                    ),
                )]].concat(),
            true,
            true,
        )
        .await
    }

    #[tokio::test]
    async fn metadata_columns() -> Result<(), anyhow::Error> {
        let mut app = AppBuilder::new("search_app").with_embedding(get_model_to_vec_embeddings(
            "minishlab/potion-base-2M",
            "potion-base-2M",
        ));
        // Metadata columns: question, subject (filterable), answer
        // Base columns:     reference_answer,source
        let mut ds = get_mega_science_dataset(
            Some("qs"),
            None,
            Some(
                Column::new("answer")
                    .with_embedding(
                        ColumnLevelEmbeddingConfig::model("potion-base-2M").with_row_id("id"),
                    )
                    .with_metadata(
                        [(
                            "vectors".to_string(),
                            serde_json::Value::String("non-filterable".to_string()),
                        )]
                        .into(),
                    ),
            ),
        );
        ds.columns.extend([
            vectors_nonfilterable_col("question"),
            vectors_filterable_col("subject"),
        ]);

        let vector_store =
            init_vector_store("spice-ci-tests-s3-vectors-metadata-columns", true).await?;
        ds.vectors = Some(vector_store);

        app = add_mega_science_view_from_ds(app, &ds).await?;
        app = app.with_dataset(ds);

        let mut app = app.build();
        if let Some(v) = app.views.iter_mut().find(|v| v.name == "qs_view") {
            v.columns.extend([
                // `question` column already added in `add_mega_science_view_from_ds`.
                // vectors_nonfilterable_col("question"),
                vectors_filterable_col("subject"),
            ]);
        }

        run_search_w_explain(
            app,
            [
                basic_vector_search_tests("s3vectors_metadata"),
                basic_vector_search_tests_on_table("s3vectors_metadata_view", "qs_view"),
                vec![
                    SearchTestCase::new(
                        "s3vector_metadata_additional_columns_metadata",
                        SearchTestType::Http(json!({
                            "text": "second",
                            "limit": 4,
                            "datasets": ["qs"],
                            "additional_columns": ["reference_answer", "source"],
                        })),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_view_additional_columns_metadata",
                        SearchTestType::Http(json!({
                            "text": "second",
                            "limit": 4,
                            "datasets": ["qs_view"],
                            "additional_columns": ["reference_answer", "source"],
                        })),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_with_where_metadata",
                        SearchTestType::Http(json!({
                            "text": "secondary",
                            "datasets": ["qs"],
                            "where": "subject!='math'",
                            "limit": 4,
                        })),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_view_with_where_metadata",
                        SearchTestType::Http(json!({
                            "text": "secondary",
                            "datasets": ["qs_view"],
                            "where": "subject!='math'",
                            "limit": 4,
                        })),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_vector_search_sql_projection_metadata",
                        SearchTestType::from_sql(
                            "SELECT id, answer, question, subject, trunc(_score, 3) as _score FROM vector_search(qs, 'second') order by _score desc, id LIMIT 4",
                        ),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_view_vector_search_sql_projection_metadata",
                        SearchTestType::from_sql(
                            "SELECT id, answer, question, subject, trunc(_score, 3) as _score FROM vector_search(qs_view, 'second') order by _score desc, id LIMIT 4",
                        ),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_vector_search_sql_filters_metadata",
                        SearchTestType::from_sql(
                            "SELECT id, answer, trunc(_score, 3) as _score FROM vector_search(qs, 'secondary') where subject!='math' order by _score desc, id LIMIT 4",
                        ),
                    ),
                    SearchTestCase::new(
                        "s3vector_metadata_view_vector_search_sql_filters_metadata",
                        SearchTestType::from_sql(
                            "SELECT id, answer, trunc(_score, 3) as _score FROM vector_search(qs_view, 'secondary') where subject!='math' order by _score desc, id LIMIT 4",
                        ),
                    ),
                ],
            ]
            .concat(),
            true,
            true,
        )
        .await
    }

    #[tokio::test]
    async fn s3_vectors_filters_pushdown() -> Result<(), anyhow::Error> {
        let _tracing = crate::init_tracing(DEFAULT_TRACING_MODELS);

        let bucket_name = "spice-ci-tests-s3-vectors-filters-pushdown";
        let vector_store = init_vector_store(bucket_name, true).await?;

        // Use a single JSON file instead of the entire data/ directory to reduce embedding time
        let mut test_dataset =
            get_package_delivery_dataset("data/01.json", "delivery", None, "potion-base-2M");
        test_dataset.vectors = Some(vector_store);

        let app = AppBuilder::new("search_app")
            .with_dataset(test_dataset)
            .with_embedding(get_model_to_vec_embeddings(
                "minishlab/potion-base-2M",
                "potion-base-2M",
            ))
            .build();

        let rt = start_app(app).await?;

        // Failed sms notifications on heavy deliveries sent to the wrong location"
        run_and_snapshot_query(
            &rt,
            r#"
            explain SELECT
                "message.body",
                attempt_count, "message.status",
                package_weight_kg,
                round(_score, 1)
            FROM vector_search(delivery, 'wrong location')
            WHERE attempt_count > 1 AND package_weight_kg > 5.0 AND "message.status"='FAILED'
            ORDER BY package_weight_kg desc, _score DESC
            LIMIT 10;
            "#,
            "filters_pushdown_explain",
        )
        .await?;

        run_and_snapshot_query(
            &rt,
            r#"
            SELECT
              "message.body",
              attempt_count, "message.status",
              package_weight_kg,
              round(_score, 1)
            FROM vector_search(delivery, 'wrong location')
            WHERE attempt_count > 1 AND package_weight_kg > 5.0 AND "message.status"='FAILED'
            ORDER BY package_weight_kg desc, _score DESC
            LIMIT 10;
            "#,
            "filters_pushdown",
        )
        .await?;

        // WHERE clause on non-filterable column should not pushdown filter to S3vector.
        run_and_snapshot_query(
            &rt,
            r#"
            explain SELECT
              "event.id",
              round(_score, 1)
            FROM vector_search(delivery, 'wrong location')
            WHERE "account.tier" = 'BUSINESS'
            ORDER BY "event.id" desc, _score DESC
            LIMIT 10;
            "#,
            "non_filters_pushdown_explain",
        )
        .await?;

        Ok(())
    }

    #[tokio::test]
    async fn s3_vectors_data_update() -> Result<(), anyhow::Error> {
        let _tracing = crate::init_tracing(DEFAULT_TRACING_MODELS);

        // Generate a unique index name so the same test can be run in parallel
        let bucket_name = "spice-ci-tests-s3-vectors-overwrite";

        for (data_path, test_name) in [
            ("update/data_v1.json", "data_v1"),
            ("update/data_v2.json", "data_v2"),
        ] {
            let vector_store = init_vector_store(bucket_name, true).await?;

            let mut ds =
                get_package_delivery_dataset(data_path, "delivery", None, "potion-base-2M");
            ds.vectors = Some(vector_store);

            let app = AppBuilder::new("search_app")
                .with_dataset(ds)
                .with_embedding(get_model_to_vec_embeddings(
                    "minishlab/potion-base-2M",
                    "potion-base-2M",
                ))
                .build();

            let rt = start_app(app).await?;

            run_and_snapshot_query(
                &rt,
                r#"SELECT "account.account_sid", "message.body", round(_score, 1) as _score, attempt_count, customer_note FROM vector_search(delivery, 'delivery issue') WHERE "event.id" = 'SM8856d9da23ab4a7c8b26'"#,
                test_name,
            )
            .await?;
        }

        Ok(())
    }

    #[cfg(feature = "kafka")]
    #[tokio::test]
    async fn s3_vectors_kafka_stream() -> Result<(), anyhow::Error> {
        use crate::utils::test_request_context;

        let _tracing: tracing::subscriber::DefaultGuard =
            crate::init_tracing(DEFAULT_TRACING_MODELS);

        // Skip test if Docker is not available (e.g., on macOS CI runners without Docker)
        if !crate::docker::is_docker_available().await {
            tracing::info!("Docker is not available, skipping s3_vectors_kafka_stream test");
            return Ok(());
        }

        test_request_context()
            .scope(async {
                let (running_container, producer) =
                    crate::kafka::bootstrap::start_kafka_docker_container(&["megascience"])
                    .await?;
                let port = running_container.host_port(19092)?;

                tracing::debug!("Container started");

                // Load test data for orders representing the simple case where all fields are present in the first topic message
                let test_data: Vec<serde_json::Value> =
                    serde_json::from_str(include_str!("./test_data/mega-science-sample.json"))?;
                crate::kafka::bootstrap::send_messages_to_kafka(&producer, "megascience", &test_data).await?;

                let mut ds = crate::kafka::bootstrap::make_kafka_dataset(
                    "megascience",
                    "qs",
                    port,
                    None,
                );

                let bucket_name = "spice-ci-tests-s3-vectors-kafka-stream";
                let vector_store = init_vector_store(bucket_name, true).await?;
                ds.vectors = Some(vector_store);
                ds.columns = vec![
                    Column::new("answer").with_embeddings(vec![ColumnLevelEmbeddingConfig {
                        model: "potion-base-2M".to_string(),
                        chunking: None,
                        row_ids: Some(vec!["id".to_string()]),
                        vector_size: None,
                        engine: None,
                        params: None,
                        aggregation: None,
                        max_elements_per_row: None,
                    }])];

                let app = AppBuilder::new("search_app")
                    .with_dataset(ds)
                    .with_embedding(get_model_to_vec_embeddings(
                        "minishlab/potion-base-2M",
                        "potion-base-2M",
                    ))
                    .build();

                let rt = start_app(app).await?;

                // Ensure all messages are processed/including embeddings calculation
                tokio::time::sleep(std::time::Duration::from_secs(20)).await;

                run_and_snapshot_query(
                    &rt,
                    "SELECT id, answer, trunc(_score, 3) as _score FROM vector_search(qs, 'second') order by _score desc LIMIT 3",
                    "s3vector_kafka_sql_basic",
                )
                .await?;

                rt.shutdown().await;
                drop(rt);

                running_container.cleanup().await;

                Ok(())
            })
            .await
    }

    async fn init_vector_store(
        bucket_name: &str,
        predelete_index: bool,
    ) -> Result<VectorStore, anyhow::Error> {
        // Use full u8 range (0-255) for index naming to reduce collision risk in parallel test runs
        init_vector_store_w_index_name(
            bucket_name,
            format!("test-index-{}", rand::random::<u8>()).as_str(),
            predelete_index,
        )
        .await
    }

    pub(crate) async fn prepare_for_aws_tests(
        store: &VectorStore,
        predelete_index: bool,
    ) -> Result<(), anyhow::Error> {
        for env_var in ["AWS_S3_VECTORS_KEY", "AWS_S3_VECTORS_SECRET"] {
            verify_env_secret_exists(env_var)
                .await
                .map_err(anyhow::Error::msg)?;
        }

        let bucket_name = store
            .params
            .as_ref()
            .and_then(|p| p.as_string_map().get("s3_vectors_bucket").cloned())
            .unwrap_or_default();
        let index_name = store
            .params
            .as_ref()
            .and_then(|p| p.as_string_map().get("s3_vectors_index").cloned())
            .unwrap_or_default();

        if predelete_index {
            let _ = delete_index(bucket_name.as_str(), index_name.as_str())
                .await
                .inspect_err(|e| {
                    tracing::debug!("Failed to pre-delete index '{index_name}' in bucket '{bucket_name}': {e}. This is expected if the index does not exist yet.");
                });
        }
        Ok(())
    }

    pub(crate) async fn init_vector_store_w_index_name(
        bucket_name: &str,
        index_name: &str,
        predelete_index: bool,
    ) -> Result<VectorStore, anyhow::Error> {
        let mut param_map = vec![
            ("s3_vectors_aws_region".to_string(), "us-east-2".to_string()),
            ("s3_vectors_bucket".to_string(), bucket_name.to_string()),
            ("s3_vectors_index".to_string(), index_name.to_string()),
            (
                "s3_vectors_aws_access_key_id".to_string(),
                "${env:AWS_S3_VECTORS_KEY}".to_string(),
            ),
            (
                "s3_vectors_aws_secret_access_key".to_string(),
                "${env:AWS_S3_VECTORS_SECRET}".to_string(),
            ),
        ];
        param_map.extend(crate::utils::aws_session_token_param(
            "s3_vectors_aws_session_token",
            "AWS_S3_VECTORS_SESSION_TOKEN",
        ));
        let params = spicepod::param::Params::from_string_map(param_map.into_iter().collect());

        let store = VectorStore {
            enabled: true,
            engine: Some("s3_vectors".to_string()),
            params: Some(params),
            partition_by: vec![],
        };
        let () = prepare_for_aws_tests(&store, predelete_index).await?;
        Ok(store)
    }

    async fn start_app(app: App) -> Result<Arc<Runtime>, anyhow::Error> {
        register_test_connectors().await;
        configure_test_datafusion();
        let rt = Arc::new(Runtime::builder().with_app(app).build().await);

        tokio::select! {
            () = tokio::time::sleep(std::time::Duration::from_mins(2)) => {
                return Err(anyhow::anyhow!("Timed out waiting for components to load"));
            }
            () = Arc::clone(&rt).load_components() => {}
        }

        runtime_ready_check(&rt).await;

        Ok(rt)
    }

    async fn run_and_snapshot_query(
        rt: &Runtime,
        query: &str,
        test_name: &str,
    ) -> Result<(), anyhow::Error> {
        let mut query_result = rt
            .datafusion()
            .query_builder(query)
            .build()
            .run()
            .await
            .map_err(|e| anyhow::anyhow!(e))?;

        let mut batches = vec![];
        while let Some(batch) = query_result.data.next().await {
            batches.push(batch?);
        }

        let formatted = arrow::util::pretty::pretty_format_batches(&batches)
            .map_err(|e| anyhow::Error::msg(e.to_string()))?
            .to_string();
        insta::assert_snapshot!(test_name, replace_s3_vector_index_names(&formatted));
        Ok(())
    }
}

pub fn get_package_delivery_dataset(
    path: &str,
    ds_name: &str,
    refresh_sql: Option<&str>,
    embedding_model: &str,
) -> Dataset {
    let mut dataset = Dataset::new(
        format!("s3://spice-datasets-gjezag77s0hu/test_array_json/package-delivery/{path}"),
        ds_name.to_string(),
    );
    dataset.params = Some(Params::from_string_map(
        vec![
            ("file_format".to_string(), "json".to_string()),
            ("json_format".to_string(), "array".to_string()),
            ("flatten_json".to_string(), "true".to_string()),
            (
                "schema_source_path".to_string(),
                "s3://spice-datasets-gjezag77s0hu/test_array_json/package-delivery/data/01.json"
                    .to_string(),
            ),
            ("client_timeout".to_string(), "120s".to_string()),
        ]
        .into_iter()
        .collect(),
    ));
    dataset.acceleration = Some(Acceleration {
        enabled: true,
        refresh_sql: Some(
            refresh_sql
                .unwrap_or(&format!("SELECT * FROM {ds_name}"))
                .to_string(),
        ),
        ..Default::default()
    });

    dataset.columns = vec![
        Column::new("message.body").with_embeddings(vec![ColumnLevelEmbeddingConfig {
            model: embedding_model.to_string(),
            chunking: None,
            row_ids: Some(vec!["event.id".to_string()]),
            vector_size: None,
            engine: None,
            params: None,
            aggregation: None,
            max_elements_per_row: None,
        }]),
        vectors_filterable_col("message.status"),
        vectors_filterable_col("event.created"),
        vectors_nonfilterable_col("account.tier"),
        vectors_filterable_col("account.account_sid"),
        vectors_filterable_col("package_weight_kg"),
        vectors_filterable_col("attempt_count"),
    ];

    dataset
}

async fn delete_index(
    bucket_name: &str,
    index_name: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let config = default_aws_config()
        .region(Region::from_static("us-east-2"))
        .credentials_provider(Credentials::new(
            std::env::var("AWS_S3_VECTORS_KEY").ok().unwrap_or_default(),
            std::env::var("AWS_S3_VECTORS_SECRET")
                .ok()
                .unwrap_or_default(),
            crate::utils::nonempty_env("AWS_S3_VECTORS_SESSION_TOKEN"),
            None,
            "S3Vectors",
        ))
        .load()
        .await;

    let s3_vector_client = Client::new(&config);

    let input = DeleteIndexInput::builder()
        .set_index_name(Some(index_name.to_string()))
        .set_vector_bucket_name(Some(bucket_name.to_string()))
        .build()?;

    // Don't return error if delete fails, as index may not exist
    if let Err(e) = s3_vector_client.delete_index(&input).await {
        tracing::debug!(
            "failed to delete index {index_name} before test. This may just be because index does not exist. Error: {e}."
        );
    }
    Ok(())
}

fn vectors_filterable_col(col: impl Into<Column>) -> Column {
    col.into().with_metadata(
        [(
            "vectors".to_string(),
            serde_json::Value::String("filterable".to_string()),
        )]
        .into(),
    )
}

/// Returns common test cases for vector search on the [`get_mega_science_dataset`] dataset
///
/// Assumes datasets has name `qs` and embedding column is on `answer` column.
pub(crate) fn basic_vector_search_tests(prefix: &'static str) -> Vec<SearchTestCase> {
    basic_vector_search_tests_on_table(prefix, "qs")
}

pub(crate) fn basic_vector_search_tests_on_table(
    prefix: &'static str,
    table_name: &'static str,
) -> Vec<SearchTestCase> {
    vec![
        SearchTestCase::new(
            format!("{prefix}_basic"),
            SearchTestType::Http(json!({
                "text": "second",
                "limit": 4,
                "datasets": [table_name],
            })),
        ),
        SearchTestCase::new(
            format!("{prefix}_keywords"),
            SearchTestType::Http(json!({
                "text": "second",
                "limit": 4,
                "datasets": [table_name],
                "keywords": ["number"],
            })),
        ),
        SearchTestCase::new(
            format!("{prefix}_additional_columns"),
            SearchTestType::Http(json!({
                "text": "second",
                "limit": 4,
                "datasets": [table_name],
                "additional_columns": ["question"],
            })),
        ),
        SearchTestCase::new(
            format!("{prefix}_with_where"),
            SearchTestType::Http(json!({
                "text": "secondary",
                "datasets": [table_name],
                "where": "subject!='math'",
                "limit": 4,
            })),
        ),
        SearchTestCase::new(
            format!("{prefix}_vector_search_sql_basic"),
            SearchTestType::from_sql(format!(
                "SELECT id, answer, trunc(_score, 2) FROM vector_search({table_name}, 'second', answer) order by _score desc, id LIMIT 4"
            )),
        ),
        SearchTestCase::new(
            format!("{prefix}_vector_search_sql_projection"),
            SearchTestType::from_sql(format!(
                "SELECT id, answer, question, subject, trunc(_score, 2) as _score FROM vector_search({table_name}, 'second', answer) order by _score desc, id LIMIT 4",
            )),
        ),
        SearchTestCase::new(
            format!("{prefix}_vector_search_sql_filters"),
            SearchTestType::from_sql(format!(
                "SELECT id, answer, trunc(_score, 2) as _score FROM vector_search({table_name}, 'secondary', answer) where subject!='math' order by _score desc, id LIMIT 4",
            )),
        ),
        SearchTestCase::new(
            format!("{prefix}_vector_search_sql_no_score"),
            SearchTestType::from_sql(format!(
                "SELECT id, answer FROM vector_search({table_name}, 'second', answer) order by _score desc, id LIMIT 4",
            )),
        ),
        SearchTestCase::new(
            format!("{prefix}_vector_search_sql_random"),
            SearchTestType::from_sql(format!(
                "SELECT subject FROM vector_search({table_name}, 'second', answer) order by _score desc LIMIT 4",
            )),
        ),
        SearchTestCase::new(
            format!("{prefix}_vector_search_sql_vectors"),
            SearchTestType::from_sql(format!(
                "SELECT id, answer, array_length(answer_embedding), trunc(_score, 2) as _score  FROM vector_search({table_name}, 'second', answer) order by _score desc, id desc LIMIT 4;",
            )),
        ),
    ]
}
