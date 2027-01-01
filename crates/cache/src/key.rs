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

use std::hash::BuildHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

pub use crate::namespace_key::namespace_key_header;

use async_openai::types::embeddings::CreateEmbeddingRequest;
use async_openai::types::embeddings::EmbeddingInput;
use datafusion::common::ParamValues;
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr as PlanExpr, LogicalPlan};
use datafusion::sql::sqlparser::ast::Expr;

// To avoid a circular dependency, we define a placeholder for a SearchKey
// SearchRequest implements Into<SearchKey> in the `search` runtime module.
// TODO: Move SearchRequest into the `search` crate to prevent circular dependency, to reuse here?
// https://github.com/spiceai/spiceai/issues/6018
#[derive(Hash)]
pub struct SearchKey {
    text: Arc<str>,
    datasets: Option<Vec<Arc<str>>>,
    limit: usize,
    where_cond: Option<Expr>,
    additional_columns: Option<Vec<Arc<str>>>,
    keywords: Vec<Arc<str>>,
}

impl SearchKey {
    #[must_use]
    pub fn new(
        text: Arc<str>,
        datasets: Option<Vec<Arc<str>>>,
        limit: usize,
        where_cond: Option<Expr>,
        additional_columns: Option<Vec<Arc<str>>>,
        keywords: Vec<Arc<str>>,
    ) -> Self {
        Self {
            text,
            datasets,
            limit,
            where_cond,
            additional_columns,
            keywords,
        }
    }
}

/// Prefix hashed ahead of a [`CacheKey::ClientSupplied`] payload.
const CLIENT_SUPPLIED_DOMAIN: &[u8] = b"spice.client_supplied.v2\0";

#[derive(Clone, Copy)]
pub enum CacheKey<'a> {
    LogicalPlan(&'a LogicalPlan),
    /// Digest of a serialized plan, with its decoded plan retained for normal
    /// cache eligibility, table invalidation, and background revalidation.
    SerializedPlan(&'a str, &'a LogicalPlan),
    Query(&'a str, Option<&'a ParamValues>),
    Search(&'a SearchKey),
    /// A caller-supplied key (`Spice-Cache-Key` / `client_supplied`) scoped to
    /// the request it was sent with.
    ///
    /// The client key is an opt-in *extra* partition, never the whole key: the
    /// second field is the request's own key (its SQL text and bound parameter
    /// values, or its search request), and both are hashed. Two requests that
    /// share a client key but differ in SQL, parameters, or search input
    /// therefore get distinct entries, so one caller cannot seed an entry that
    /// another caller's different query is then served. The authorization
    /// scope is mixed in separately, through the cache namespace and the
    /// scoped client key.
    ///
    /// A hit on this key is served before planning, so the volatility /
    /// cacheability checks in `QueryResultsCacheProvider::cache_is_enabled_for_plan`
    /// do not apply to the lookup.
    ClientSupplied(&'a str, &'a CacheKey<'a>),
    // Embedding keys could either be the full request (for distinguising between dimension count, encoding format, etc)
    // or just the individual input for less complex requests (e.g. via `.embed()` for some models instead of `.embed_request()`)
    EmbeddingRequest(&'a CreateEmbeddingRequest),
    EmbeddingInput(&'a str, &'a EmbeddingInput),
}

impl<'a> From<&'a CreateEmbeddingRequest> for CacheKey<'a> {
    fn from(embedding_request: &'a CreateEmbeddingRequest) -> Self {
        Self::EmbeddingRequest(embedding_request)
    }
}

impl<'a> From<(&'a str, &'a EmbeddingInput)> for CacheKey<'a> {
    fn from(input: (&'a str, &'a EmbeddingInput)) -> Self {
        let (model_name, input) = input;
        Self::EmbeddingInput(model_name, input)
    }
}

impl<'a> CacheKey<'a> {
    /// The key for a query plan: the digest of its serialized form when it
    /// arrived serialized, otherwise the plan itself.
    #[must_use]
    pub fn for_plan(plan: &'a LogicalPlan, serialized_digest: Option<&'a str>) -> Self {
        serialized_digest.map_or(Self::LogicalPlan(plan), |digest| {
            Self::SerializedPlan(digest, plan)
        })
    }

    /// Hash this key's payload into `hasher`. Used by both [`Self::as_raw_key`]
    /// and [`Self::as_raw_key_in_namespace`] so the payload byte stream stays
    /// identical regardless of whether a namespace prefix was mixed in.
    fn hash_payload<T: Hasher>(&self, hasher: &mut T) {
        match self {
            Self::LogicalPlan(logical_plan) => {
                logical_plan.hash(hasher);
                hash_literal_types(logical_plan, hasher);
            }
            Self::SerializedPlan(digest, _) => {
                b"spice:serialized-plan:v1".hash(hasher);
                digest.hash(hasher);
            }
            Self::Search(search_key) => search_key.hash(hasher),
            Self::EmbeddingRequest(embedding_request) => embedding_request.hash(hasher),
            Self::EmbeddingInput(model_name, embedding_input) => {
                model_name.hash(hasher);
                embedding_input.hash(hasher);
            }
            Self::Query(sql, param_values) => {
                sql.hash(hasher);
                if let Some(params) = param_values {
                    match params {
                        ParamValues::List(vec) => {
                            vec.len().hash(hasher);
                            for item in vec {
                                hash_parameter(item.value(), hasher);
                            }
                        }
                        ParamValues::Map(hash_map) => {
                            hash_map.len().hash(hasher);
                            // implementing Hash for HashMap
                            let mut pairs: Vec<_> = hash_map.iter().collect();
                            pairs.sort_by(|a, b| a.0.cmp(b.0)); // Sort by keys

                            for (key, value) in pairs {
                                key.hash(hasher);
                                hash_parameter(value.value(), hasher);
                            }
                        }
                    }
                }
            }
            Self::ClientSupplied(user_key, request_key) => {
                // Domain-separate the client key from a bare request key so the
                // pair can never hash like a `Query` or `Search` payload alone.
                hasher.write(CLIENT_SUPPLIED_DOMAIN);
                user_key.hash(hasher);
                request_key.hash_payload(hasher);
            }
        }
    }

    /// Compute the raw cache key with no namespace mixed in. Use this for
    /// surfaces whose result is a pure function of the inputs and is safe
    /// to share across all callers. An embedding depends on its model's
    /// `params` and endpoint as well, which the key leaves out, so each
    /// model reads and writes the embeddings cache through a
    /// [`ScopedCache`](crate::ScopedCache) of its own.
    #[must_use]
    pub fn as_raw_key<T: Hasher>(&self, mut hasher: T) -> RawCacheKey {
        self.hash_payload(&mut hasher);
        RawCacheKey(hasher.finish())
    }

    /// Compute the raw cache key with a namespace prefix folded into the
    /// hash. Two requests whose `(namespace_tag, namespace_id)` differ
    /// hash to distinct keys for otherwise-identical payloads, which is
    /// what makes cache hits safe under per-user authentication.
    ///
    /// `namespace_tag` is the discriminant of the namespace kind
    /// (`0` = public/shared, `1` = principal, `2` = system) and
    /// `namespace_id` is the principal's stable opaque id (empty for
    /// public/system).
    ///
    /// The byte stream hashed is [`namespace_key_header`], then
    /// `namespace_id`, then the payload, i.e.
    /// `[namespace_tag][namespace_id.len() as u64 LE][namespace_id...][payload...]`
    /// so that `(tag=1, id="abc")` and `(tag=1, id="a")` followed by a
    /// payload starting with `"bc"` cannot collide. That prefix-unambiguity
    /// is a Verus postcondition on the header followed by the id (see
    /// [`namespace_key_header`]), not a comment-only claim. The header is a
    /// fixed-size array, so computing a namespaced key does not allocate.
    #[must_use]
    pub fn as_raw_key_in_namespace<T: Hasher>(
        &self,
        mut hasher: T,
        namespace_tag: u8,
        namespace_id: &[u8],
    ) -> RawCacheKey {
        hasher.write(&namespace_key_header(namespace_tag, namespace_id));
        hasher.write(namespace_id);
        self.hash_payload(&mut hasher);
        RawCacheKey(hasher.finish())
    }
}

/// Hash a bound parameter's type and value. `ScalarValue`'s `Hash` covers only
/// the value, so `Float64(1.0)` and `Int64(4607182418800017408)` (the same 64
/// bits), or two NULLs of different types, would otherwise hash alike.
fn hash_parameter<T: Hasher>(value: &ScalarValue, hasher: &mut T) {
    value.data_type().hash(hasher);
    value.hash(hasher);
}

/// Hash the type of every literal in `plan`, subqueries included. A plan's `Hash`
/// covers only the value of a literal (see [`hash_parameter`]), so a bound
/// timestamp would otherwise share its key with the same instant in another
/// time zone.
fn hash_literal_types<T: Hasher>(plan: &LogicalPlan, hasher: &mut T) {
    // The callbacks never fail, so neither does the walk.
    let _ = plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let PlanExpr::Literal(value, _) = expr {
                    value.data_type().hash(hasher);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    });
}

#[derive(Hash, Eq, PartialEq, Clone, Copy)]
pub struct RawCacheKey(u64);

impl RawCacheKey {
    #[must_use]
    pub fn new(key: u64) -> Self {
        Self(key)
    }

    #[must_use]
    pub fn as_u64(&self) -> u64 {
        self.0
    }
}

/// A hash builder that builds a hasher which simply passes through u64 values as-is.
/// This is useful to reduce hashing overhead when we already have a u64 hash key, as returned from `CacheKey::as_raw_key()`.
#[derive(Clone)]
pub(crate) struct PassthroughHashBuilder<T: BuildHasher + Clone + Send + Sync + 'static> {
    hasher: T,
}

impl<T: BuildHasher + Clone + Send + Sync + 'static> PassthroughHashBuilder<T> {
    pub(crate) fn new(hasher: T) -> Self {
        Self { hasher }
    }
}

impl<T: BuildHasher + Clone + Send + Sync + 'static> BuildHasher for PassthroughHashBuilder<T>
where
    <T as BuildHasher>::Hasher: Send + Sync + 'static,
{
    type Hasher = PassthroughHasher<T>;

    fn build_hasher(&self) -> Self::Hasher {
        PassthroughHasher {
            hash: None,
            hasher: None,
            builder: self.hasher.clone(),
        }
    }
}

pub(crate) struct PassthroughHasher<T: BuildHasher> {
    hash: Option<u64>,
    /// Built only once bytes are written. The `u64` keys every lookup and insert
    /// hash never need it, and building one can allocate — the streaming
    /// `XxHash3_64` does.
    hasher: Option<T::Hasher>,
    builder: T,
}

impl<T: BuildHasher> Hasher for PassthroughHasher<T> {
    fn finish(&self) -> u64 {
        match (self.hash, &self.hasher) {
            (Some(hash), _) => hash,
            (None, Some(hasher)) => hasher.finish(),
            (None, None) => self.builder.build_hasher().finish(),
        }
    }

    // moka generates an internal UUID v4 for bucket IDs, which is a string
    // it re-uses the provided hash builder for hashing the value of the UUID, which is used to target a bucket segment
    // as a result, even though our keys are always u64, we also need to support hashing arbitrary byte slices (strings)
    //
    // to support this need, we fallback to the hash builder from the generic type for non-u64 inputs
    fn write(&mut self, bytes: &[u8]) {
        self.hasher
            .get_or_insert_with(|| self.builder.build_hasher())
            .write(bytes);
    }

    fn write_u64(&mut self, i: u64) {
        self.hash = Some(i);
    }
}

#[cfg(test)]
mod tests {
    use std::hash::RandomState;

    use super::*;

    fn client_key_in_public_ns(user_key: &str, request_key: &CacheKey<'_>) -> RawCacheKey {
        let hasher =
            std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default();
        CacheKey::ClientSupplied(user_key, request_key).as_raw_key_in_namespace(
            hasher.build_hasher(),
            0,
            b"",
        )
    }

    #[test]
    fn client_supplied_key_is_scoped_to_sql_and_parameters() {
        use datafusion::common::ScalarValue;

        let p7 = ParamValues::from(vec![ScalarValue::Int64(Some(7))]);
        let p8 = ParamValues::from(vec![ScalarValue::Int64(Some(8))]);
        let sql = "select count(*) from t where id = $1";

        let same_a = client_key_in_public_ns("k", &CacheKey::Query(sql, Some(&p7)));
        let same_b = client_key_in_public_ns("k", &CacheKey::Query(sql, Some(&p7)));
        assert!(
            same_a == same_b,
            "same key, SQL and params must share an entry"
        );

        let other_param = client_key_in_public_ns("k", &CacheKey::Query(sql, Some(&p8)));
        assert!(
            same_a != other_param,
            "a different parameter must not share the entry"
        );

        let other_table =
            client_key_in_public_ns("k", &CacheKey::Query("select count(*) from u", None));
        let first_table =
            client_key_in_public_ns("k", &CacheKey::Query("select count(*) from t", None));
        assert!(
            other_table != first_table,
            "a different table must not share the entry"
        );

        let other_client_key = client_key_in_public_ns("k2", &CacheKey::Query(sql, Some(&p7)));
        assert!(
            same_a != other_client_key,
            "the client key still partitions entries"
        );

        let hasher =
            std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default();
        let bare =
            CacheKey::Query(sql, Some(&p7)).as_raw_key_in_namespace(hasher.build_hasher(), 0, b"");
        assert!(
            same_a != bare,
            "a client-keyed entry is distinct from the bare SQL entry"
        );
    }

    /// Calls `check` with a function that keys `SELECT id, name FROM t WHERE id = <p>`
    /// bound to one parameter value, under every configured hashing algorithm, for
    /// both a positional (`$1`) and a named (`$id`) parameter.
    fn for_each_one_parameter_key(mut check: impl FnMut(&str, &dyn Fn(ScalarValue) -> u64)) {
        use spicepod::component::caching::HashingAlgorithm;

        for named in [false, true] {
            let sql = if named {
                "SELECT id, name FROM t WHERE id = $id"
            } else {
                "SELECT id, name FROM t WHERE id = $1"
            };
            for algorithm in [
                HashingAlgorithm::Ahash,
                HashingAlgorithm::Siphash,
                HashingAlgorithm::Blake3,
                HashingAlgorithm::XXH3,
                HashingAlgorithm::XXH32,
                HashingAlgorithm::XXH64,
                HashingAlgorithm::XXH128,
            ] {
                let builder = crate::get_hash_builder(algorithm).expect("a supported algorithm");
                let key = |value: ScalarValue| {
                    let params = if named {
                        ParamValues::from(vec![("id", value)])
                    } else {
                        ParamValues::from(vec![value])
                    };
                    CacheKey::Query(sql, Some(&params))
                        .as_raw_key_in_namespace(builder.build_hasher(), 0, b"")
                        .as_u64()
                };
                let kind = if named { "named" } else { "positional" };
                check(&format!("{algorithm:?}, {kind}"), &key);
            }
        }
    }

    #[test]
    fn same_bits_of_a_different_type_get_a_different_sql_key() {
        // 4607182418800017408 is 0x3FF0_0000_0000_0000, the bit pattern of 1.0f64.
        let float = ScalarValue::Float64(Some(1.0));
        let int = ScalarValue::Int64(Some(4_607_182_418_800_017_408));
        for_each_one_parameter_key(|case, key| {
            assert_ne!(
                key(float.clone()),
                key(int.clone()),
                "{case}: Float64(1.0) and Int64(4607182418800017408) must not share a key"
            );
            assert_eq!(
                key(float.clone()),
                key(float.clone()),
                "{case}: identical Float64 parameters must share a key"
            );
            assert_eq!(
                key(int.clone()),
                key(int.clone()),
                "{case}: identical Int64 parameters must share a key"
            );
        });
    }

    #[test]
    fn nulls_of_different_types_get_different_sql_keys() {
        let nulls = [
            ScalarValue::Float64(None),
            ScalarValue::Int64(None),
            ScalarValue::Utf8(None),
            ScalarValue::Boolean(None),
        ];
        for_each_one_parameter_key(|case, key| {
            for (i, a) in nulls.iter().enumerate() {
                assert_eq!(
                    key(a.clone()),
                    key(a.clone()),
                    "{case}: identical {a:?} parameters must share a key"
                );
                for b in &nulls[i + 1..] {
                    assert_ne!(
                        key(a.clone()),
                        key(b.clone()),
                        "{case}: {a:?} and {b:?} must not share a key"
                    );
                }
            }
        });
    }

    #[test]
    fn as_raw_key_in_namespace_writes_the_verified_prefix_first() {
        use std::cell::RefCell;
        use std::rc::Rc;

        struct RecordingHasher {
            writes: Rc<RefCell<Vec<Vec<u8>>>>,
        }

        impl Hasher for RecordingHasher {
            fn write(&mut self, bytes: &[u8]) {
                self.writes.borrow_mut().push(bytes.to_vec());
            }

            fn finish(&self) -> u64 {
                0
            }
        }

        let writes = Rc::new(RefCell::new(Vec::new()));
        let hasher = RecordingHasher {
            writes: Rc::clone(&writes),
        };
        let _ = CacheKey::Query("select 1", None).as_raw_key_in_namespace(hasher, 1, b"alice");
        let recorded = writes.borrow();
        assert!(
            recorded.len() >= 2,
            "the hasher must see the namespace header and id"
        );
        assert_eq!(
            recorded[0],
            namespace_key_header(1, b"alice"),
            "the first write must be the verified header, not a parallel encoding"
        );
        assert_eq!(
            recorded[1], b"alice",
            "the id must follow the header that carries its length"
        );
    }

    #[test]
    fn as_raw_key_in_namespace_distinguishes_principals() {
        use std::hash::BuildHasher;
        use std::hash::BuildHasherDefault;

        type Xxh3 = BuildHasherDefault<twox_hash::XxHash3_64>;
        let key_for = |tag: u8, id: &[u8]| {
            CacheKey::Query("select 1", None).as_raw_key_in_namespace(
                Xxh3::default().build_hasher(),
                tag,
                id,
            )
        };

        assert_ne!(
            key_for(1, b"alice").as_u64(),
            key_for(1, b"bob").as_u64(),
            "distinct principals must not share a results-cache key"
        );
        assert_ne!(
            key_for(0, b"").as_u64(),
            key_for(2, b"").as_u64(),
            "public and system (both empty id) must not share a results-cache key"
        );
        assert_eq!(
            key_for(1, b"alice").as_u64(),
            key_for(1, b"alice").as_u64(),
            "the same namespace and payload must be stable"
        );
    }

    // explicitly allow this rule, because we're validating that the builtin u64 hash -> .write_u64() path works as expected
    #[expect(clippy::manual_hash_one)]
    #[test]
    fn test_passthrough_hasher() {
        // validate that `write_u64` and `write` produce the same hash result from a u64 input
        let mut hasher1 = PassthroughHashBuilder::new(RandomState::default()).build_hasher();
        hasher1.write_u64(42);
        let hash1 = hasher1.finish();
        assert_eq!(hash1, 42);

        let mut hasher2 = PassthroughHashBuilder::new(RandomState::default()).build_hasher();
        42u64.hash(&mut hasher2);
        let hash2 = hasher2.finish();

        assert_eq!(hash1, hash2);
    }

    /// A key is the whole entry identity, so a million point lookups must get a
    /// million keys under every configured algorithm.
    #[test]
    fn distinct_queries_get_distinct_keys() {
        use spicepod::component::caching::HashingAlgorithm;

        for algorithm in [
            HashingAlgorithm::Ahash,
            HashingAlgorithm::Siphash,
            HashingAlgorithm::Blake3,
            HashingAlgorithm::XXH3,
            HashingAlgorithm::XXH32,
            HashingAlgorithm::XXH64,
            HashingAlgorithm::XXH128,
        ] {
            let builder = crate::get_hash_builder(algorithm).expect("a supported algorithm");
            let keys: std::collections::HashSet<u64> = (0..1_000_000)
                .map(|id| {
                    let sql = format!("SELECT * FROM accounts WHERE id = {id}");
                    CacheKey::Query(&sql, None)
                        .as_raw_key_in_namespace(builder.build_hasher(), 0, b"")
                        .as_u64()
                })
                .collect();
            assert_eq!(keys.len(), 1_000_000, "{algorithm:?}");
        }
    }

    /// A plan's key is the value of hashing that plan write by write, for every
    /// configured algorithm — including `ahash`, which folds integer writes.
    #[test]
    fn a_plan_key_is_the_same_however_its_bytes_reach_the_hasher() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::logical_expr::{col, table_scan};
        use spicepod::component::caching::HashingAlgorithm;

        let schema = Schema::new(
            (0..200)
                .map(|i| {
                    let data_type = if i % 2 == 0 {
                        DataType::Int64
                    } else {
                        DataType::Utf8
                    };
                    Field::new(format!("c{i}"), data_type, true)
                })
                .collect::<Vec<_>>(),
        );
        let plan = |columns: usize| {
            table_scan(Some("wide"), &schema, None)
                .expect("a scan of the wide schema")
                .project((0..columns).map(|i| col(format!("c{i}"))))
                .expect("a projection of its columns")
                .build()
                .expect("the plan")
        };
        let (wide, narrow) = (plan(200), plan(1));

        for algorithm in [
            HashingAlgorithm::Ahash,
            HashingAlgorithm::Siphash,
            HashingAlgorithm::Blake3,
            HashingAlgorithm::XXH3,
            HashingAlgorithm::XXH32,
            HashingAlgorithm::XXH64,
            HashingAlgorithm::XXH128,
        ] {
            let builder = crate::get_hash_builder(algorithm).expect("a supported algorithm");
            let mut write_by_write = builder.build_hasher();
            write_by_write.write(&crate::namespace_key::namespace_key_header(1, b"abc"));
            write_by_write.write(b"abc");
            wide.hash(&mut write_by_write);

            let key = CacheKey::LogicalPlan(&wide).as_raw_key_in_namespace(
                builder.build_hasher(),
                1,
                b"abc",
            );
            assert_eq!(key.as_u64(), write_by_write.finish(), "{algorithm:?}");
        }

        let ahash = crate::get_hash_builder(HashingAlgorithm::Ahash).expect("ahash");
        let key = |plan: &LogicalPlan| {
            CacheKey::LogicalPlan(plan)
                .as_raw_key_in_namespace(ahash.build_hasher(), 0, &[])
                .as_u64()
        };
        assert_eq!(key(&wide), key(&wide));
        assert_ne!(key(&wide), key(&narrow));
    }

    /// Two plans that differ only in the type of a literal have different keys,
    /// wherever the literal is: `ScalarValue`'s `Hash` leaves the type out. The
    /// same plan built twice has the same key.
    #[test]
    fn a_plan_key_covers_the_types_of_its_literals() {
        use ScalarValue::{
            Binary, Date32, Decimal128, Float64, Int32, Int64, LargeUtf8, TimestampMicrosecond,
            TimestampNanosecond, Utf8,
        };
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::logical_expr::{LogicalPlanBuilder, col, in_subquery, lit, table_scan};

        let schema = Schema::new(vec![Field::new("c", DataType::Int64, true)]);
        let filtered = |filter: PlanExpr| -> LogicalPlan {
            table_scan(Some("t"), &schema, None)
                .and_then(|scan| scan.filter(filter))
                .and_then(LogicalPlanBuilder::build)
                .expect("a filtered scan")
        };
        let keys = |value: &ScalarValue| {
            let plan = filtered(lit(value.clone()).is_null());
            let nested = filtered(in_subquery(col("c"), Arc::new(plan.clone())));
            [plan, nested].map(|plan| {
                CacheKey::LogicalPlan(&plan)
                    .as_raw_key(std::collections::hash_map::DefaultHasher::new())
                    .as_u64()
            })
        };

        let at = |zone: Option<&str>| {
            TimestampMicrosecond(Some(1_772_964_000_000_000), zone.map(Into::into))
        };
        let text = || Some("1".to_string());
        let pairs = [
            (at(Some("UTC")), at(Some("America/Los_Angeles"))),
            (at(Some("UTC")), at(None)),
            (Date32(Some(1)), TimestampNanosecond(Some(1), None)),
            (Decimal128(Some(1), 10, 1), Decimal128(Some(1), 10, 2)),
            (Decimal128(Some(10), 10, 1), Decimal128(Some(100), 10, 2)),
            (Float64(Some(1.0)), Int64(Some(4_607_182_418_800_017_408))),
            (Int32(Some(1)), Int64(Some(1))),
            (Int64(Some(1)), Utf8(text())),
            (Utf8(text()), LargeUtf8(text())),
            (Utf8(text()), Binary(Some(b"1".to_vec()))),
            (Float64(None), Int64(None)),
            (Utf8(None), ScalarValue::Null),
        ];
        let shared: Vec<_> = pairs
            .iter()
            .filter(|(left, right)| {
                assert_eq!(keys(left), keys(left), "{left:?}");
                let (left, right) = (keys(left), keys(right));
                left[0] == right[0] || left[1] == right[1]
            })
            .collect();
        assert!(shared.is_empty(), "these share a key: {shared:#?}");
    }
}
