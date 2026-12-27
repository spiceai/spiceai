# Spice.ai Extensibility

This document is an overview of all the interfaces and extension points in Spice.ai.

| Component           | Description                                                                                                                                                                                  | Definition Link                                            |
| ------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| [Data Connector]    | Represents the source of data to the Spice.ai runtime. Specifies how to retrieve data, stream data updates, and write data back.                                                             | [data-connector-api](../crates/data-connector-api/src/connector.rs) |
| [Data Accelerator]  | Used by the runtime to store accelerated data locally. Specify which data accelerator to use via `engine` & `mode` fields.                                                                   | [data-accelerator-api](../crates/data-accelerator-api/src/lib.rs) |
| [Catalog Connector] | Catalog Connectors connect to external catalog providers and make their tables available for federated SQL query in Spice. Implemented via the `CatalogConnector` trait.                    | [catalogconnector/mod.rs](../crates/runtime/src/catalogconnector/mod.rs) |
| [Secret Stores]     | A Secret Store is a location where secrets are stored and can be used to store sensitive data, like passwords, tokens, and secret keys.                                                      | [runtime-secrets](../crates/runtime-secrets/src/lib.rs)    |
| [Models]            | A language model (LLM) to load for inferencing.                                                                                                                                              | [llms](../crates/llms/)                                    |
| Embeddings          | Embeddings map high-dimensional data to a lower-dimensional vector space.                                                                                                                    | [embeddings.rs](../crates/llms/src/embeddings/mod.rs)      |

[Data Connector]: https://spiceai.org/docs/components/data-connectors
[Data Accelerator]: https://spiceai.org/docs/components/data-accelerators
[Catalog Connector]: https://spiceai.org/docs/components/catalogs
[Secret Stores]: https://spiceai.org/docs/components/secret-stores
[Models]: https://spiceai.org/docs/components/models

## Adding a data connector

Model it on `crates/data-connectors/connector-dynamodb`, and search the repository for `connector_dynamodb` and the `dynamodb` feature to see every place it is wired.

1. Add a `crates/data-connectors/connector-{name}` crate (the `connector` tier; it must not depend on `runtime`). The `crates/data-connectors/*` entry in the root `Cargo.toml` makes it a workspace member. It provides the `TableProvider` and factory, and self-registers with `data_connector_api::register_data_connector!`. List its driver crates under `[restricted_deps]` in `layers.toml`.
2. Gate it from `spiced`: an optional dependency and a feature `{name} = ["connector-{name}"]` in `bin/spiced/Cargo.toml` (also in its `default` list, unless the connector is opt-in), and `#[cfg(feature = "{name}")] use connector_{name} as _;` in `bin/spiced/src/lib.rs`. Add the feature to the Makefile feature lists (`SPICED_DATA_FEATURES` and `check-rust-features`).
3. Link it into the Spicepod schema generator, which reads the same registrations: a dependency in `tools/spicepodschema/Cargo.toml` and `use connector_{name} as _;` in `tools/spicepodschema/src/collector.rs`. Without it, the connector's parameters are missing from `.schema/spicepod.schema.json`.
4. Test in the order *Testing* in [`AGENTS.md`](../AGENTS.md) sets:
   - spicescript with the source as `oracle:`, extending the `matrix:` of `federation-matrix.yaml` or `feed-chaos.yaml` where it fits, with accelerations and refresh modes as `variants:`. The runner starts only the source kinds listed in `tools/spicescript/src/source/mod.rs`. Add the new kind there so the source can be the oracle and join a matrix. `kind: docker` only starts a container and runs shell commands in it, so a script that uses it needs a separate source as its `oracle:`, as `dynamodb.yaml` does;
   - if it pushes anything to the source, a pushdown differential test: the shared harness is `crates/runtime/tests/pushdown_roundtrip/`, the connector's cases go in `crates/runtime/tests/{connector}/pushdown_roundtrip.rs`, and the connector's feature joins the `cfg` on `mod pushdown_roundtrip` in `crates/runtime/tests/integration.rs`. That suite only checks filter pushdown, so also assert that each pushed sort or limit appears in the plan's scan;
   - a `--validate` Spicepod (`test/spicepods/tpch/sf1/federated/` for a SQL source);
   - integration tests in `crates/runtime/tests/{connector}/`. They need the crate as a dev-dependency of `crates/runtime` and of `crates/runtime-http` (whose integration tests include the same helpers), a `{name} = []` test feature in `crates/runtime/Cargo.toml`, its factory registered in `do_register_test_connectors` (`crates/runtime/tests/utils/mod.rs`), `#[cfg(feature = "{name}")] pub mod {name};` in `crates/runtime/tests/integration.rs`, and the feature in the `FEATURES` list of `.github/workflows/integration.yml`.
5. Document the connector in the user docs ([Data Connectors](https://spiceai.org/docs/components/data-connectors)). The root `README.md` names only a sample of connectors.

## Wrapped traits

A new defaulted method on one of these traits silently no-ops in every wrapper that does not forward it. The rule and its checklist are *Trait evolution & wrapper delegation* in [`AGENTS.md`](../AGENTS.md). The wrappers below are the known ones, not the full set: always run `rg -n "impl\s+(\w+\s+for\s+)?<TraitName>\b" crates/` and check every impl that holds another value of the trait.

- `DataConnector`: `EmbeddingConnector`, `FullTextConnector`, `ElasticsearchFullTextConnector`, `DeferredConnector`, `ReconnectingConnector`, `DrasiConnector`. In #10460, `DataConnector::register_object_stores` was never forwarded by `EmbeddingConnector`, `FullTextConnector`, or `DeferredConnector`, and cluster executors hit `BareRedirect` S3 errors.
- `TableProvider`: `SpiceTable` (`crates/spice-table/src/layer.rs`) is the only `TableProvider` Spice puts around a connector's provider, and it implements every method once. A capability on top of it (`AcceleratedTable`, `PolyTableProvider`, `MetadataEnrichedTableProvider`, `EmbeddingTable`, `VectorScanTableProvider`, and others) implements `TableLayer`, whose methods all default to the layer beneath. So forward a new `TableProvider` method in `SpiceTable`, not in each layer. Direct `TableProvider` impls that wrap another provider must still forward by hand, **including `statistics()`**. Known ones: `SwappableTableProvider`, `PartitionTableProvider`, `IndexedMemTable`, `EnsureSchema`, `UpsertDedupTableProvider`, `S3SingleFileCached`, `LocationPruningListingTable`, `FederatedTaskHistoryTable`, and the write providers that hold a read provider (`DuckDbFederatedTableWriter`, `FlightTableWriter`, `SnowflakeTableProvider`). `FederatedTable` implements `FederatedTableProvider`.
- `Index` (`crates/spice-table`): `CompoundSearchIndex`, `CompoundVectorIndex`, `ChunkedSearchIndex`, `ChunkedVectorIndex`. Several of its methods carry an explicit "Wrapper implementations MUST forward this" note.
- `Chat`: `ChatWrapper`, `ToolUsingChat`, `RouterModel`, `RequestDefaults`, `SchedulerChat`. `Embed`: `TaskEmbed`, `EmbeddingRouter`.
- `Read`, `ReadWrite`, `CatalogConnector`, `SecretStore`.

`#[deny(clippy::missing_trait_methods)]` on a wrapper impl (for example `SwappableTableProvider`, `UpsertDedupTableProvider`, `EmbeddingConnector`) turns a missed forward into a compile error. A `TableLayer` impl does not need it: its defaults forward by design.
