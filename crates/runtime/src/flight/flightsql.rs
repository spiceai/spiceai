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

pub(crate) mod get_catalogs;
pub(crate) mod get_primary_keys;
pub(crate) mod get_schemas;
pub(crate) mod get_sql_info;
pub(crate) mod get_table_types;
pub(crate) mod get_tables;
pub(crate) mod get_xdbc_type_info;
pub(crate) mod prepared_statement_handle;
pub(crate) mod prepared_statement_query;
pub(crate) mod prepared_statement_update;
pub(crate) mod statement_query;
pub(crate) mod statement_substrait_plan;
pub(crate) mod statement_update;
mod substrait_consumer;

use std::sync::{Arc, OnceLock};

use arrow_flight::{FlightData, error::FlightError};
use arrow_schema::SchemaRef;
use arrow_tools::map_entries;
use tonic::Status;

/// Longest `LIKE` filter pattern, in bytes, that a metadata request may carry. A pattern with
/// wildcards compiles to a regex whose size grows with the pattern.
const MAX_FILTER_PATTERN_LEN: usize = 1024;

/// Rejects a `field` filter pattern longer than [`MAX_FILTER_PATTERN_LEN`] bytes.
pub(crate) fn check_filter_pattern(field: &str, pattern: Option<&str>) -> Result<(), Status> {
    match pattern {
        Some(pattern) if pattern.len() > MAX_FILTER_PATTERN_LEN => {
            Err(Status::invalid_argument(format!(
                "{field} is {} bytes long; the limit is {MAX_FILTER_PATTERN_LEN} bytes",
                pattern.len()
            )))
        }
        _ => Ok(()),
    }
}

/// Most entries that one list field of a metadata request may carry.
const MAX_LIST_ENTRIES: usize = 1024;

/// Returns `values` sorted and deduplicated, or rejects a `field` list longer than
/// [`MAX_LIST_ENTRIES`] entries.
pub(crate) fn bounded_list<T: Ord>(field: &str, mut values: Vec<T>) -> Result<Vec<T>, Status> {
    if values.len() > MAX_LIST_ENTRIES {
        return Err(Status::invalid_argument(format!(
            "{field} lists {} entries; the limit is {MAX_LIST_ENTRIES}",
            values.len()
        )));
    }
    values.sort_unstable();
    values.dedup();
    Ok(values)
}

/// Passes `message` through unless it is a compressed batch that declares too large a
/// decompressed size for its body (see `arrow_tools::ipc::check_declared_decompressed_size`).
pub(crate) fn within_decompression_bound(message: FlightData) -> Result<FlightData, FlightError> {
    arrow_tools::ipc::check_declared_decompressed_size(&message.data_header, &message.data_body)
        .map_err(|error| FlightError::Tonic(Box::new(Status::invalid_argument(error))))?;
    Ok(message)
}

/// Most bytes, in all, that the parameters bound to a prepared statement with one `DoPut` may
/// decode to: the default Flight message limit, so a parameter row that arrives uncompressed
/// within that limit binds as before.
const MAX_PARAMETER_DECODED_BYTES: u64 = 100 * 1024 * 1024;

/// Holds the parameter messages of one prepared-statement `DoPut` to
/// [`MAX_PARAMETER_DECODED_BYTES`], counted before each message is decoded.
///
/// Each count is checked against what the message can really decode to: an LZ4-compressed
/// buffer whose frame holds more than its prefix declares is refused before the decoder sees it.
///
/// The decompression-ratio guard bounds a compressed message against its own body, which leaves
/// a message near the Flight size limit free to declare a hundred times that. A prepared
/// statement binds a single row, so the whole stream — schema, dictionaries and batches — is
/// held to one absolute budget instead, and a message that would take it over is refused before
/// the decoder allocates what its buffers declare.
#[derive(Default)]
pub(crate) struct ParameterDecodeBudget {
    admitted: u64,
}

impl ParameterDecodeBudget {
    /// Passes `message` through when what it can decode to still fits the budget.
    pub(crate) fn admit(&mut self, message: FlightData) -> Result<FlightData, FlightError> {
        let decoded =
            arrow_tools::ipc::declared_decoded_size(&message.data_header, &message.data_body);
        self.admitted = self.admitted.saturating_add(decoded);
        if self.admitted > MAX_PARAMETER_DECODED_BYTES {
            return Err(FlightError::Tonic(Box::new(Status::invalid_argument(
                parameters_too_large_message(self.admitted),
            ))));
        }
        // The count above takes each compressed buffer's declared length at its word, and the
        // Arrow reader inflates an LZ4 frame in full whatever its prefix says. Checking the
        // frames against their prefixes, now that the prefixes fit the budget, keeps a message
        // that under-declares from decoding to more than it was counted at.
        arrow_tools::ipc::check_lz4_declared_lengths(&message.data_header, &message.data_body)
            .map_err(|error| FlightError::Tonic(Box::new(Status::invalid_argument(error))))?;
        Ok(message)
    }
}

fn parameters_too_large_message(declared: u64) -> String {
    format!(
        "Failed to bind the parameters sent to the Flight SQL server: they decode to more than \
         the {MAX_PARAMETER_DECODED_BYTES}-byte limit for a prepared statement's parameters \
         ({declared} bytes declared so far), so the statement was not bound. Send one parameter \
         row whose values total at most {MAX_PARAMETER_DECODED_BYTES} bytes. See: \
         https://spiceai.org/docs/api/arrow-flight-sql"
    )
}

/// Keeps a `DoPut` stream decodable when a client declares a `MAP`'s `entries` field nullable.
///
/// The Arrow map layout forbids that declaration, and the decode refuses it outright — over the
/// one part of the column that holds no data, reporting neither the column nor which of the two
/// map rules was broken. `FlightDataDecoder` reads its schema off the stream rather than taking
/// one from its caller, so the repair has to reach it as bytes: [`Self::repair`] replaces the
/// schema message on the way past with the form that decodes, where a map is labelled as the
/// list it is laid out as.
///
/// What the client declared is kept, because that — not the substitution the decoder goes on to
/// report — is what a `MapEntriesNormalizer` has to be built from for the batches to be put back
/// as the maps they describe. Writing them on under the substitution would bind a `LIST`
/// parameter where the client sent a `MAP`.
#[derive(Clone, Default)]
pub(crate) struct DecodableSchema(Arc<OnceLock<SchemaRef>>);

impl DecodableSchema {
    /// Returns `message` with its schema message replaced by the form a decoder can build
    /// against, recording what it declared. Any other message is passed through untouched.
    pub(crate) fn repair(&self, mut message: FlightData) -> FlightData {
        if let Some((declared, header)) =
            map_entries::decodable_schema_message(&message.data_header)
        {
            drop(self.0.set(declared));
            message.data_header = header.into();
        }
        message
    }

    /// What the client declared: the schema [`Self::repair`] substituted away, or `decoded` when
    /// no substitution was needed and the decoder's own report is the client's.
    pub(crate) fn declared(&self, decoded: SchemaRef) -> SchemaRef {
        self.0.get().map_or(decoded, Arc::clone)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_at_the_limit_is_accepted_and_deduplicated() {
        let ids = (0..MAX_LIST_ENTRIES)
            .map(|i| u32::try_from(i % 4).expect("small id"))
            .collect();
        let ids = bounded_list("GetSqlInfo info", ids).expect("a list at the limit was rejected");
        assert_eq!(ids, vec![0, 1, 2, 3]);

        let types = vec![
            "VIEW".to_string(),
            "BASE TABLE".to_string(),
            "VIEW".to_string(),
        ];
        let types =
            bounded_list("GetTables table_types", types).expect("a short list was rejected");
        assert_eq!(types, vec!["BASE TABLE".to_string(), "VIEW".to_string()]);
    }

    #[test]
    fn a_list_over_the_limit_is_rejected() {
        let status = bounded_list(
            "GetTables table_types",
            vec![String::new(); MAX_LIST_ENTRIES + 1],
        )
        .expect_err("a list over the limit was accepted");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "GetTables table_types lists 1025 entries; the limit is 1024"
        );
    }

    fn body_of(len: u64) -> FlightData {
        FlightData {
            data_body: vec![0_u8; usize::try_from(len).expect("fits in usize")].into(),
            ..FlightData::default()
        }
    }

    #[test]
    fn parameters_up_to_the_budget_are_admitted_across_messages() {
        let mut budget = ParameterDecodeBudget::default();
        budget
            .admit(body_of(MAX_PARAMETER_DECODED_BYTES - 1))
            .expect("a message under the budget was refused");
        budget
            .admit(body_of(1))
            .expect("a stream that reaches the budget exactly was refused");
    }

    #[test]
    fn parameters_over_the_budget_are_refused_with_the_limit_named() {
        let mut budget = ParameterDecodeBudget::default();
        budget
            .admit(body_of(MAX_PARAMETER_DECODED_BYTES))
            .expect("a message at the budget was refused");
        let Err(FlightError::Tonic(status)) = budget.admit(body_of(1)) else {
            panic!("a stream over the budget was admitted");
        };
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "Failed to bind the parameters sent to the Flight SQL server: they decode to more \
             than the 104857600-byte limit for a prepared statement's parameters (104857601 \
             bytes declared so far), so the statement was not bound. Send one parameter row \
             whose values total at most 104857600 bytes. See: \
             https://spiceai.org/docs/api/arrow-flight-sql"
        );
    }

    #[test]
    fn a_filter_pattern_at_the_limit_is_accepted() {
        let pattern = format!("{}%", "a".repeat(MAX_FILTER_PATTERN_LEN - 1));
        check_filter_pattern("table_name_filter_pattern", Some(&pattern))
            .expect("a pattern at the limit was rejected");
        check_filter_pattern("table_name_filter_pattern", Some("orders_%"))
            .expect("a short pattern was rejected");
        check_filter_pattern("table_name_filter_pattern", None).expect("no pattern was rejected");
    }

    #[test]
    fn a_filter_pattern_over_the_limit_is_rejected() {
        let pattern = format!("{}%", "a".repeat(MAX_FILTER_PATTERN_LEN));
        let status = check_filter_pattern("db_schema_filter_pattern", Some(&pattern))
            .expect_err("a pattern over the limit was accepted");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "db_schema_filter_pattern is 1025 bytes long; the limit is 1024 bytes"
        );
    }
}
