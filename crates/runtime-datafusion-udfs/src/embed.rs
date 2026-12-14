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

//! [`ScalarUDFImpl`] definitions for embedding function.

use arrow::array::Array;
use arrow::array::{ListBuilder, PrimitiveBuilder};
use arrow::datatypes::Float32Type;
use arrow_schema::{DataType, Field};
use async_openai::types::embeddings::EmbeddingInput;
use datafusion::common::cast::{as_large_string_array, as_list_array, as_string_array};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{DocSection, Documentation, ScalarFunctionArgs};
use datafusion::scalar::ScalarValue;
use datafusion::{
    common::{Result as DataFusionResult, exec_err},
    logical_expr::{ColumnarValue, ScalarUDFImpl, Signature, TypeSignature, Volatility},
};
use std::collections::HashMap;
use std::sync::{Arc, LazyLock};
use tokio::sync::RwLock;

pub use crate::EMBED_UDF_NAME;
runtime_udfs_api::register_spice_function!(EMBED_SPICE_FUNCTION, EMBED_UDF_NAME);
pub static DOCUMENTATION: LazyLock<Documentation> = LazyLock::new(|| Documentation {
    doc_section: DocSection::default(),
    description: "Generates embeddings for text using a specified embedding model".to_string(),
    syntax_example: "embed(text, model_name)".to_string(),
    sql_example: Some("SELECT embed('hello world', 'potion_2m')".to_string()),
    arguments: Some(vec![
        ("text".to_string(), "The text string to embed.".to_string()),
        (
            "model_name".to_string(),
            "The name of the embedding model to use as defined in the Spicepod.".to_string(),
        ),
    ]),
    alternative_syntax: Some(vec!["embed(['foo', 'bar'], 'potion_2m')".to_string()]),
    related_udfs: None,
});

pub static SIGNATURE: LazyLock<Signature> = LazyLock::new(|| {
    Signature::one_of(
        // In order of least likely to auto-coerce, via logical_expr docs for OneOf:
        // > Coercion is attempted to match the signatures in order,
        // > and stops after the first success, if any.
        vec![
            // embed(make_array(a, b, c), model_name)
            TypeSignature::Exact(vec![
                DataType::List(Arc::new(Field::new("sentence", DataType::Utf8, true))),
                DataType::Utf8,
            ]),
            // embed(text, model_name)
            TypeSignature::Exact(vec![DataType::Utf8, DataType::Utf8]),
        ],
        Volatility::Stable,
    )
});

pub type EmbeddingModelStore = HashMap<String, Arc<dyn llms::embeddings::Embed>>;

macro_rules! string_array_iter {
    ($array:expr) => {{
        let iter: Box<dyn Iterator<Item = Option<&str>>> = match $array.data_type() {
            &DataType::Utf8 => Box::new(as_string_array($array)?.iter()),
            &DataType::LargeUtf8 => Box::new(as_large_string_array($array)?.iter()),
            other_data_type => return exec_err!("Expected strings, got {other_data_type:?}"),
        };

        iter
    }};
}

/// The most texts a list argument may hold, the same limit as the `OpenAI` embeddings API.
const MAX_EMBED_LIST_ITEMS: usize = 2048;

/// The most texts sent to the model in one call. It is the default query batch size, so a
/// batch of that size or less is one call and only larger batches are split. The vector of
/// every text in a call is held in memory until the call returns.
const MAX_EMBED_CALL_TEXTS: usize = 8192;

/// Refuse a list of more than [`MAX_EMBED_LIST_ITEMS`] texts.
fn check_list_len(len: usize) -> DataFusionResult<()> {
    if len > MAX_EMBED_LIST_ITEMS {
        return exec_err!(
            "{EMBED_UDF_NAME}: the list has {len} items, and one call may embed at most {MAX_EMBED_LIST_ITEMS}. Split the list across calls."
        );
    }
    Ok(())
}

#[derive(Debug)]
pub struct Embed {
    model_store: Arc<RwLock<EmbeddingModelStore>>,
    // store a pointer to use for Hash/Eq since UDTF impls require this trait bound but we cannot feasibly make `RwLock<EmbeddingModelStore>` implement them.
    ptr: u64,
}

impl PartialEq for Embed {
    fn eq(&self, other: &Self) -> bool {
        self.ptr == other.ptr
    }
}

impl Eq for Embed {}

impl std::hash::Hash for Embed {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.ptr.hash(state);
    }
}

impl Embed {
    #[must_use]
    pub fn new(model_store: Arc<RwLock<EmbeddingModelStore>>) -> Self {
        let ptr = Arc::as_ptr(&model_store).addr() as u64;
        Self { model_store, ptr }
    }

    fn embed_single(
        model: &dyn llms::embeddings::Embed,
        sentence: &str,
    ) -> DataFusionResult<ColumnarValue> {
        let embedding = model
            .embed_sync(EmbeddingInput::String(sentence.to_owned()))
            .map_err(|e| DataFusionError::External(Box::new(e)))?;

        let first_embedding = embedding.first().ok_or_else(|| {
            DataFusionError::Execution(
                "Embedding model returned empty result for input text (contract violation)"
                    .to_string(),
            )
        })?;

        let vector_size = first_embedding.len();

        let mut builder = ListBuilder::with_capacity(
            PrimitiveBuilder::<Float32Type>::with_capacity(vector_size),
            1,
        );

        builder.values().append_slice(first_embedding);
        builder.append(true);

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }

    /// Embed `sentences` into one row holding a list of vectors, each a list whose field is
    /// named `vector_field`, as `return_type` declares for the argument.
    fn embed_multiple<'a>(
        model: &dyn llms::embeddings::Embed,
        sentences: impl Iterator<Item = Option<&'a str>>,
        vector_field: &str,
    ) -> DataFusionResult<ColumnarValue> {
        let (lower, _) = sentences.size_hint();
        let mut is_valid = Vec::with_capacity(lower);
        let mut texts = Vec::with_capacity(lower);

        for maybe_string in sentences {
            match maybe_string {
                Some(s) => {
                    is_valid.push(true);
                    texts.push(s.to_owned());
                }
                None => is_valid.push(false),
            }
        }

        // Sized for every vector up front, so the buffer is not grown by doubling.
        let vector_size = usize::try_from(model.size()).unwrap_or(0);
        let mut builder = ListBuilder::with_capacity(
            ListBuilder::with_capacity(
                PrimitiveBuilder::<Float32Type>::with_capacity(vector_size * texts.len()),
                is_valid.len(),
            )
            .with_field(Arc::new(Field::new(vector_field, DataType::Float32, true))),
            1,
        );

        // The texts are embedded at most `MAX_EMBED_CALL_TEXTS` per model call, and each call's
        // vectors are copied into the result before the next call.
        let mut chunks = texts.chunks(MAX_EMBED_CALL_TEXTS);
        let mut embedded: Arc<Vec<Vec<f32>>> = Arc::new(Vec::new());
        let mut next = 0;
        for valid in is_valid {
            if !valid {
                builder.values().append(false);
                continue;
            }
            if next == embedded.len() {
                let Some(chunk) = chunks.next() else {
                    return Err(DataFusionError::Execution(
                        "Embedding model returned fewer vectors than non-null inputs (contract violation)".to_string(),
                    ));
                };
                embedded = model
                    .embed_sync(EmbeddingInput::StringArray(chunk.to_vec()))
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                if embedded.len() != chunk.len() {
                    return Err(DataFusionError::Execution(format!(
                        "Embedding model returned {} vectors for {} non-null inputs (contract violation)",
                        embedded.len(),
                        chunk.len(),
                    )));
                }
                next = 0;
            }
            builder.values().values().append_slice(&embedded[next]);
            builder.values().append(true);
            next += 1;
        }

        builder.append(true);

        Ok(ColumnarValue::Array(Arc::new(builder.finish())))
    }
}

impl ScalarUDFImpl for Embed {
    fn name(&self) -> &'static str {
        EMBED_UDF_NAME
    }

    fn signature(&self) -> &Signature {
        &SIGNATURE
    }

    fn return_type(&self, arg_types: &[DataType]) -> DataFusionResult<DataType> {
        match arg_types.first() {
            // Embed single sentence
            Some(DataType::Utf8 | DataType::LargeUtf8) => Ok(DataType::List(Arc::new(Field::new(
                "item",
                DataType::Float32,
                true,
            )))),
            // Embed multiple sentences
            Some(DataType::List(_)) => Ok(DataType::List(Arc::new(Field::new(
                "item",
                DataType::List(Arc::new(Field::new("embedding", DataType::Float32, true))),
                true,
            )))),
            _ => exec_err!("{EMBED_UDF_NAME}: unsupported arg types {arg_types:?}"),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DataFusionResult<ColumnarValue> {
        if args.args.len() != 2 {
            return exec_err!(
                "{EMBED_UDF_NAME} expects exactly two arguments: text and model_name"
            );
        }

        let text_arg = &args.args[0];
        let model_arg = &args.args[1];

        let ColumnarValue::Scalar(ScalarValue::Utf8(Some(model_name))) = model_arg else {
            return exec_err!("{EMBED_UDF_NAME} unsupported model parameter: {model_arg}");
        };

        let Ok(model_store) = self.model_store.try_read() else {
            return exec_err!("{EMBED_UDF_NAME} cannot read model_store");
        };

        let Some(model) = model_store.get(model_name).cloned() else {
            return exec_err!("{EMBED_UDF_NAME} cannot mount {model_arg}");
        };
        // Released before embedding, so a model load or reload does not wait on the provider.
        drop(model_store);

        match text_arg {
            // An array representing multiple rows
            ColumnarValue::Array(arr) => {
                let ColumnarValue::Array(embeddings) =
                    Self::embed_multiple(&*model, string_array_iter!(arr), "item")?
                else {
                    unreachable!(
                        "{EMBED_UDF_NAME}: embed_multiple must return ColumnarValue::Array by contract"
                    );
                };

                // Unpack the inner list (i.e. as used for single row, multiple input below)
                let list_array = as_list_array(&*embeddings)?;
                if list_array.is_empty() {
                    return exec_err!("{EMBED_UDF_NAME}: embedding result array is empty");
                }
                Ok(ColumnarValue::Array(Arc::new(list_array.value(0))))
            }
            // A single text value
            ColumnarValue::Scalar(
                ScalarValue::Utf8(Some(text)) | ScalarValue::LargeUtf8(Some(text)),
            ) => Self::embed_single(&*model, text),
            // Various combinations of single row/multiple input
            ColumnarValue::Scalar(ScalarValue::LargeList(arr)) => {
                if arr.is_empty() {
                    return exec_err!("{EMBED_UDF_NAME}: scalar list array is empty");
                }
                let inner_array = arr.value(0);
                check_list_len(inner_array.len())?;
                Self::embed_multiple(&*model, string_array_iter!(&inner_array), "embedding")
            }
            ColumnarValue::Scalar(ScalarValue::List(arr)) => {
                if arr.is_empty() {
                    return exec_err!("{EMBED_UDF_NAME}: scalar list array is empty");
                }
                let inner_array = arr.value(0);
                check_list_len(inner_array.len())?;
                Self::embed_multiple(&*model, string_array_iter!(&inner_array), "embedding")
            }
            ColumnarValue::Scalar(ScalarValue::FixedSizeList(arr)) => {
                if arr.is_empty() {
                    return exec_err!("{EMBED_UDF_NAME}: scalar list array is empty");
                }
                let inner_array = arr.value(0);
                check_list_len(inner_array.len())?;
                Self::embed_multiple(&*model, string_array_iter!(&inner_array), "embedding")
            }
            unsupported_text_arg @ ColumnarValue::Scalar(_) => {
                exec_err!("Unsupported text argument: {unsupported_text_arg}")
            }
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        Some(&DOCUMENTATION)
    }
}

#[cfg(test)]
mod tests {
    use crate::embed::{Embed, EmbeddingModelStore, MAX_EMBED_CALL_TEXTS, MAX_EMBED_LIST_ITEMS};
    use arrow::array::LargeListBuilder;
    use arrow::array::LargeStringArray;
    use arrow::array::StringBuilder;
    use arrow::array::{FixedSizeListBuilder, LargeStringBuilder};
    use arrow_schema::{DataType, Field};
    use datafusion::common::cast::{as_float32_array, as_list_array};
    use datafusion::config::ConfigOptions;
    use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl};
    use llms::model2vec::Model2Vec;
    use std::sync::Arc;
    use tokio::sync::RwLock;

    macro_rules! assert_multiple_embedding_result {
        ($result:expr, $expected_len:expr, $expected_dim:expr) => {{
            match $result {
                ColumnarValue::Array(arr) => {
                    let list_arr = as_list_array(&arr).unwrap();
                    assert!(
                        list_arr.iter().flatten().all(|a| as_float32_array(&a)
                            .expect("Should be Float32Array")
                            .len()
                            == $expected_dim),
                        "All embedding vectors should be dimension {}",
                        $expected_dim
                    );
                }
                ColumnarValue::Scalar(_) => panic!("Expected Array result for multiple sentences"),
            }
        }};
    }

    fn create_fake_model_store() -> Arc<RwLock<EmbeddingModelStore>> {
        use std::collections::HashMap;

        // Loading is async; these tests call the UDF synchronously, as a query does.
        let model = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime to load the model on")
            .block_on(Model2Vec::load(
                "potion_2m",
                "minishlab/potion-base-2M",
                llms::hf::HubParams::default(),
                llms::model2vec::Model2VecOptions::default(),
            ))
            .expect("Model2Vec creation should succeed");
        let mut store = HashMap::new();
        store.insert(
            "potion_2m".to_string(),
            Arc::new(model) as Arc<dyn llms::embeddings::Embed>,
        );
        Arc::new(RwLock::new(store))
    }

    fn create_scalar_function_args(
        udf: &Embed,
        text_arg: ColumnarValue,
        model_arg: ColumnarValue,
        number_rows: usize,
    ) -> ScalarFunctionArgs {
        use datafusion::logical_expr::ColumnarValue;
        use datafusion::logical_expr::ScalarFunctionArgs;

        let arg_fields = match &text_arg {
            ColumnarValue::Scalar(_) => vec![
                Arc::new(Field::new("text", DataType::Utf8, false)),
                Arc::new(Field::new("model", DataType::Utf8, false)),
            ],
            ColumnarValue::Array(_) => vec![
                Arc::new(Field::new(
                    "texts",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    false,
                )),
                Arc::new(Field::new("model", DataType::Utf8, false)),
            ],
        };

        let return_type = udf
            .return_type(
                &arg_fields
                    .iter()
                    .map(|f| f.data_type().clone())
                    .collect::<Vec<_>>(),
            )
            .expect("Must determine return type");

        ScalarFunctionArgs {
            args: vec![text_arg, model_arg],
            arg_fields,
            number_rows,
            return_field: Arc::new(Field::new("embed", return_type, false)),
            config_options: Arc::new(ConfigOptions::new()),
        }
    }

    #[test]
    fn test_embed_single_sentence() {
        use arrow::array::{Array, ListArray};
        use datafusion::logical_expr::ColumnarValue;
        use datafusion::scalar::ScalarValue;

        let fake_model_store = create_fake_model_store();
        let udf = Embed::new(fake_model_store);

        let args = create_scalar_function_args(
            &udf,
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("hello world".to_string()))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("potion_2m".to_string()))),
            1,
        );

        let result = udf
            .invoke_with_args(args)
            .expect("UDF invocation should succeed");
        match result {
            ColumnarValue::Array(arr) => {
                let list_arr = arr
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .expect("Should be ListArray");
                assert_eq!(list_arr.len(), 1, "Expected 1 embedding vector");

                let inner_list = list_arr.value(0);
                let float_arr = inner_list
                    .as_any()
                    .downcast_ref::<arrow::array::Float32Array>()
                    .expect("Should be Float32Array");
                assert_eq!(float_arr.len(), 64, "Expected embedding dimension of 64");
            }
            ColumnarValue::Scalar(_) => panic!("Expected Array result for single sentence"),
        }
    }

    #[test]
    fn test_embed_multiple_sentences_as_multiple_rows() {
        use arrow::array::StringArray;
        use datafusion::logical_expr::ColumnarValue;
        use datafusion::scalar::ScalarValue;

        let fake_model_store = create_fake_model_store();
        let udf = Embed::new(fake_model_store);

        let args = create_scalar_function_args(
            &udf,
            ColumnarValue::Array(Arc::new(StringArray::from(vec![
                Some("hello"),
                Some("world"),
            ]))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("potion_2m".to_string()))),
            2,
        );

        let result = udf
            .invoke_with_args(args)
            .expect("UDF invocation should succeed");

        assert_multiple_embedding_result!(result, 2, 64);
    }

    #[test]
    fn test_embed_multiple_sentences_as_multiple_rows_with_null() {
        use arrow::array::{Array, ListArray, StringArray};
        use datafusion::logical_expr::ColumnarValue;
        use datafusion::scalar::ScalarValue;

        let fake_model_store = create_fake_model_store();
        let udf = Embed::new(fake_model_store);

        let args = create_scalar_function_args(
            &udf,
            ColumnarValue::Array(Arc::new(StringArray::from(vec![
                Some("hello"),
                None,
                Some("world"),
            ]))),
            ColumnarValue::Scalar(ScalarValue::Utf8(Some("potion_2m".to_string()))),
            3,
        );

        let result = udf
            .invoke_with_args(args)
            .expect("UDF invocation should succeed");

        assert_multiple_embedding_result!(result.clone(), 3, 64);

        // Check the null element manually
        match result {
            ColumnarValue::Array(arr) => {
                let list_arr = arr
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .expect("Should be ListArray");
                assert!(list_arr.is_null(1), "Expected null at index 1");
            }
            ColumnarValue::Scalar(_) => {
                panic!("Expected Array result for multiple sentences with null")
            }
        }
    }

    #[test]
    fn test_embed_multiple_sentences_as_single_scalars_with_coercions() {
        use arrow::array::Array;
        use datafusion::logical_expr::ColumnarValue;
        use datafusion::scalar::ScalarValue;

        let fake_model_store = create_fake_model_store();
        let udf = Embed::new(fake_model_store);

        let mut fixed_size_utf8 = FixedSizeListBuilder::new(StringBuilder::new(), 2);
        fixed_size_utf8.values().append_value("hello");
        fixed_size_utf8.values().append_value("world");
        fixed_size_utf8.append(true);

        let mut fixed_size_large_utf8 = FixedSizeListBuilder::new(LargeStringBuilder::new(), 2);
        fixed_size_large_utf8.values().append_value("hello");
        fixed_size_large_utf8.values().append_value("world");
        fixed_size_large_utf8.append(true);

        let mut large_list_utf8 = LargeListBuilder::new(StringBuilder::new());
        large_list_utf8.values().append_value("hello");
        large_list_utf8.values().append_value("world");
        large_list_utf8.append(true);

        let mut large_list_large_utf8 = LargeListBuilder::new(LargeStringBuilder::new());
        large_list_large_utf8.values().append_value("hello");
        large_list_large_utf8.values().append_value("world");
        large_list_large_utf8.append(true);

        let similar_values = vec![
            // Array<LargeUtf8>
            ColumnarValue::Array(Arc::new(LargeStringArray::from(vec![
                Some("hello"),
                Some("world"),
            ]))),
            // FixedSizeList<Utf8>
            ColumnarValue::Scalar(ScalarValue::FixedSizeList(Arc::new(
                fixed_size_utf8.finish(),
            ))),
            // FixedSizeList<LargeUtf8>
            ColumnarValue::Scalar(ScalarValue::FixedSizeList(Arc::new(
                fixed_size_large_utf8.finish(),
            ))),
            // LargeList<Utf8>
            ColumnarValue::Scalar(ScalarValue::LargeList(Arc::new(large_list_utf8.finish()))),
            // LargeList<LargeUtf8>
            ColumnarValue::Scalar(ScalarValue::LargeList(Arc::new(
                large_list_large_utf8.finish(),
            ))),
        ];

        for values in similar_values {
            let args = create_scalar_function_args(
                &udf,
                values.clone(),
                ColumnarValue::Scalar(ScalarValue::Utf8(Some("potion_2m".to_string()))),
                2,
            );

            match udf.invoke_with_args(args) {
                Ok(row_wise @ ColumnarValue::Array(_))
                    if matches!(values, ColumnarValue::Array(_)) =>
                {
                    assert_multiple_embedding_result!(row_wise, 2, 64);
                }
                Ok(ColumnarValue::Array(arr)) if matches!(values, ColumnarValue::Scalar(_)) => {
                    // Scalar values are packed in a list per row
                    let list_arr = as_list_array(&arr).expect("Should be ListArray");
                    assert_eq!(
                        list_arr.len(),
                        1,
                        "Expected one list per single row multi-input"
                    );
                    assert_multiple_embedding_result!(
                        ColumnarValue::Array(Arc::new(list_arr.value(0))),
                        2,
                        64
                    );
                }
                _ => unreachable!("Expected array results for multiple inputs!"),
            }
        }
    }

    /// A model that counts its calls and the texts of the largest one, and returns a two-number
    /// vector per text.
    #[derive(Debug, Default)]
    struct CountingModel {
        calls: std::sync::atomic::AtomicUsize,
        largest: std::sync::atomic::AtomicUsize,
    }

    impl CountingModel {
        fn vectors(
            &self,
            input: &async_openai::types::embeddings::EmbeddingInput,
        ) -> Arc<Vec<Vec<f32>>> {
            use async_openai::types::embeddings::EmbeddingInput;
            use std::sync::atomic::Ordering;

            let texts = match input {
                EmbeddingInput::StringArray(texts) => texts.clone(),
                _ => vec![String::new()],
            };
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.largest.fetch_max(texts.len(), Ordering::SeqCst);
            // Each vector carries the number in its text (`t17` -> 17.0), so a test can tell
            // which text a row's vector came from.
            Arc::new(
                texts
                    .iter()
                    .map(|text| {
                        vec![
                            text.trim_start_matches('t').parse::<f32>().unwrap_or(-1.0),
                            0.0,
                        ]
                    })
                    .collect(),
            )
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl llms::embeddings::Embed for CountingModel {
        async fn embed(
            &self,
            input: async_openai::types::embeddings::EmbeddingInput,
        ) -> llms::embeddings::Result<Arc<Vec<Vec<f32>>>> {
            Ok(self.vectors(&input))
        }

        fn embed_sync(
            &self,
            input: async_openai::types::embeddings::EmbeddingInput,
        ) -> llms::embeddings::Result<Arc<Vec<Vec<f32>>>> {
            Ok(self.vectors(&input))
        }

        fn size(&self) -> i32 {
            2
        }
    }

    fn counting_udf() -> (Embed, Arc<CountingModel>) {
        let model = Arc::new(CountingModel::default());
        let mut store = std::collections::HashMap::new();
        store.insert(
            "counting".to_string(),
            Arc::clone(&model) as Arc<dyn llms::embeddings::Embed>,
        );
        (Embed::new(Arc::new(RwLock::new(store))), model)
    }

    fn counting() -> ColumnarValue {
        ColumnarValue::Scalar(datafusion::scalar::ScalarValue::Utf8(Some(
            "counting".to_string(),
        )))
    }

    /// The three kinds of list argument, each holding `items` texts.
    fn lists_of(items: usize) -> Vec<ColumnarValue> {
        use arrow::array::ListBuilder;
        use datafusion::scalar::ScalarValue;

        let mut list = ListBuilder::new(StringBuilder::new());
        let mut large = LargeListBuilder::new(StringBuilder::new());
        let mut fixed = FixedSizeListBuilder::new(
            StringBuilder::new(),
            i32::try_from(items).expect("a small list"),
        );
        for _ in 0..items {
            list.values().append_value("a");
            large.values().append_value("a");
            fixed.values().append_value("a");
        }
        list.append(true);
        large.append(true);
        fixed.append(true);
        vec![
            ColumnarValue::Scalar(ScalarValue::List(Arc::new(list.finish()))),
            ColumnarValue::Scalar(ScalarValue::LargeList(Arc::new(large.finish()))),
            ColumnarValue::Scalar(ScalarValue::FixedSizeList(Arc::new(fixed.finish()))),
        ]
    }

    fn list_type() -> DataType {
        DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
    }

    /// A list over the limit is refused before the model is called; a list at the limit is
    /// embedded in one call.
    #[test]
    fn a_list_over_the_item_limit_is_refused_before_embedding() {
        for list in lists_of(MAX_EMBED_LIST_ITEMS + 1) {
            let (udf, model) = counting_udf();
            let err = udf
                .invoke_with_args(create_scalar_function_args(&udf, list, counting(), 1))
                .expect_err("a list over the limit");
            assert!(err.to_string().contains("2049 items"), "{err}");
            assert_eq!(model.calls(), 0);
        }

        for list in lists_of(MAX_EMBED_LIST_ITEMS) {
            let (udf, model) = counting_udf();
            udf.invoke_with_args(create_scalar_function_args(&udf, list, counting(), 1))
                .expect("a list at the limit");
            assert_eq!(model.calls(), 1);
        }
    }

    /// A batch larger than the call limit is embedded in calls of at most the limit, and each
    /// row gets the vector of its own text, with nulls where the text is null.
    #[test]
    fn a_column_of_texts_is_embedded_in_calls_of_at_most_the_limit() {
        use arrow::array::{Array, StringArray};
        use datafusion::common::cast::{as_float32_array, as_list_array};

        let rows = 2 * MAX_EMBED_CALL_TEXTS + 5;
        let texts: Vec<Option<String>> = (0..rows)
            .map(|i| (i % 7 != 0).then(|| format!("t{i}")))
            .collect();
        let non_null = texts.iter().flatten().count();
        let (udf, model) = counting_udf();
        let column = ColumnarValue::Array(Arc::new(StringArray::from(texts.clone())));

        let ColumnarValue::Array(embedded) = udf
            .invoke_with_args(create_scalar_function_args(&udf, column, counting(), rows))
            .expect("a column is embedded")
        else {
            panic!("a column is embedded as one vector per row");
        };

        assert_eq!(model.calls(), non_null.div_ceil(MAX_EMBED_CALL_TEXTS));
        assert!(model.largest.load(std::sync::atomic::Ordering::SeqCst) <= MAX_EMBED_CALL_TEXTS);
        let vectors = as_list_array(&embedded).expect("a list per row");
        assert_eq!(vectors.len(), rows);
        for (row, text) in texts.iter().enumerate() {
            if text.is_none() {
                assert!(vectors.is_null(row), "row {row} has no text");
                continue;
            }
            let vector = vectors.value(row);
            let number = as_float32_array(&vector).expect("floats").value(0);
            #[expect(clippy::cast_precision_loss, reason = "row numbers are small")]
            let expected = row as f32;
            assert!(
                (number - expected).abs() < f32::EPSILON,
                "row {row} got the vector of text {number}"
            );
        }
    }

    /// A query fails when a function returns another type than it declared, so every kind of
    /// argument must come back as `return_type` says.
    #[test]
    fn each_argument_kind_is_embedded_as_the_type_the_function_declares() {
        use arrow::array::{Array, StringArray};

        let (udf, _) = counting_udf();
        let for_list = udf
            .return_type(&[list_type()])
            .expect("a list has a return type");
        for list in lists_of(2) {
            let ColumnarValue::Array(embedded) = udf
                .invoke_with_args(create_scalar_function_args(&udf, list, counting(), 1))
                .expect("a list is embedded")
            else {
                panic!("a list is embedded as one row of vectors");
            };
            assert_eq!(embedded.data_type(), &for_list);
        }

        let for_text = udf
            .return_type(&[DataType::Utf8])
            .expect("a text has a return type");
        let column = ColumnarValue::Array(Arc::new(StringArray::from(vec!["a", "b"])));
        let ColumnarValue::Array(embedded) = udf
            .invoke_with_args(create_scalar_function_args(&udf, column, counting(), 2))
            .expect("a column is embedded")
        else {
            panic!("a column is embedded as one vector per row");
        };
        assert_eq!(embedded.data_type(), &for_text);
    }
}
