---
name: Milestone Endgame
about: Ship a milestone release for Spice.ai Open Source!
title: 'v1.x.x Endgame'
labels: 'kind/endgame'
assignees: ''
---

## DRIs

| Role           | DRI          |
| -------------- | ------------ |
| Primary        |              |
| QA + Secondary |              |
| Docs           |              |
| Comms          | @wyattwenzel |

The Primary DRI is the Engineering DRI. The Engineering DRI publishes the OSS release post to [spiceai.org/releases](https://spiceai.org/releases) using the `release-blog-post` skill, and this endgame stays open until that post is live. Comms owns the social and community announcements.

**Note**: Until this endgame is closed, whenever Primary DRI goes offline, he/she should clearly handoff control of the release to the Secondary DRI in the
release coordination channel. Secondary DRI should positively acknowledge the handoff.

## Milestone Release Timeline

| Date            | Description                                     |
| --------------- | ----------------------------------------------- |
| Planning        | TBD (e.g. Mon, Mar 11)                          |
| Branch Creation | TBD (e.g. Day before release, e.g. Sun, Mar 10) |
| Release         | TBD (e.g. Mon, Mar 11)                          |
| Blog            | TBD (e.g. Tue, Mar 12)                          |
| Announcements   | TBD (e.g. Wed, Mar 13)                          |

## Planning Checklist

- [ ] Review the [GitHub Milestone](https://github.com/spiceai/spiceai/milestones).
- [ ] Ensure all Issues and PRs are labeled correctly.
- [ ] Confirm no high-priority security or performance Issues remain open.
- [ ] Communicate the feature freeze date to contributors.
- [ ] **Patch Release (vX.Y.Z)**: Verify no backward-incompatible changes and cherry-pick relevant commits.
- [ ] **Minor Release (vX.Y)**: Plan to merge `trunk` into the release branch.
- [ ] **Minor Release (vX.Y)**: Review and update [threat model](https://github.com/spiceai/spiceai/tree/trunk/docs/threat_models).

## Release Branch Creation

- [ ] Create `release/X.Y` from `trunk` one day before release.
  - Refer to [docs/RELEASE.md](https://github.com/spiceai/spiceai/blob/trunk/docs/RELEASE.md).
- [ ] Lock the branch to critical fixes only and notify the team.

## Pre-Release Testing & Validation

1. **Build Validations**
   - [ ] Ensure all builds (including CUDA) pass on **Linux and Windows**.
   - [ ] Verify all CI workflows complete without warnings or errors.

1. **Unit/Integration Tests**
   - [ ] Confirm local and CI tests pass without major failures.
     - [ ] Verify [integration](https://github.com/spiceai/spiceai/actions/workflows/integration.yml) tests (which include the `run_all_tests` flag) is green on the release branch.

1. **E2E Tests**
   - [ ] Verify [E2E Test CI](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_ci.yml) is green on `trunk` and the release branch.
   - [ ] Verify [Test Operator Benchmarks](https://github.com/spiceai/spiceai/actions/workflows/testoperator_run_bench.yml) is green on `trunk` and the release branch.
     - Use the [Test Operator Dispatch](https://github.com/spiceai/spiceai/actions/workflows/testoperator_dispatch.yml) workflow to execute a new benchmark run. Specify `trunk` as the branch source, with the following parameters:
       - Workflow to execute: `bench`
       - All other values left empty.
   - [ ] Verify [Append Tests](https://github.com/spiceai/spiceai/actions/workflows/testoperator_run_append.yml) is green on `trunk` and the release branch.
     - Use the [Test Operator Dispatch](https://github.com/spiceai/spiceai/actions/workflows/testoperator_dispatch.yml) workflow to execute a new append test run. Specify `trunk` as the branch source, with the following parameters:
       - Workflow to execute: `append`
       - All other values left empty.
   - [ ] Verify [Throughput Tests](https://github.com/spiceai/spiceai/actions/workflows/testoperator_run_throughput.yml) is green on `trunk` and the release branch.
     - Use the [Test Operator Dispatch](https://github.com/spiceai/spiceai/actions/workflows/testoperator_dispatch.yml) workflow to execute a new throughput run. Specify `trunk` as the branch source, with the following parameters:
       - Workflow to execute: `throughput`
       - All other values left empty.
   - [ ] Verify [E2E Test CLI](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_spice_cli.yml) is green on `trunk` and the release branch.
     - Parameters: Branch: `trunk`
     - Build CLI: `true`

1. **Documentation Review**
   - [ ] Update and confirm accuracy of `README.md` and [Spice.ai Docs](https://github.com/spiceai/docs).

1. **Cookbook Recipes**
   - **Data Connectors**
     - [ ] [AWS RDS Aurora (MySQL Compatible)](https://github.com/spiceai/cookbook/blob/trunk/mysql/rds-aurora/README.md)
     - [ ] [AWS RDS PostgreSQL](https://github.com/spiceai/cookbook/blob/trunk/postgres/rds/README.md)
     - [ ] [Azure Blob Storage (ABFS)](https://github.com/spiceai/cookbook/blob/trunk/abfs/README.md)
     - [ ] [Azure Cosmos DB](https://github.com/spiceai/cookbook/blob/trunk/cosmosdb/README.md)
     - [ ] [Clickhouse](https://github.com/spiceai/cookbook/blob/trunk/clickhouse/README.md)
     - [ ] [Databricks](https://github.com/spiceai/cookbook/blob/trunk/databricks/README.md)
     - [ ] [Delta Lake](https://github.com/spiceai/cookbook/blob/trunk/delta-lake/README.md)
     - [ ] [Dremio](https://github.com/spiceai/cookbook/blob/trunk/dremio/README.md)
     - [ ] [DuckDB](https://github.com/spiceai/cookbook/blob/trunk/duckdb/connector/README.md)
     - [ ] [DynamoDB](https://github.com/spiceai/cookbook/blob/trunk/dynamodb/README.md)
     - [ ] [DynamoDB (Stream)](https://github.com/spiceai/cookbook/blob/trunk/dynamodb/streams/README.md)
     - [ ] [FTP](https://github.com/spiceai/cookbook/blob/trunk/ftp/README.md)
     - [ ] [File Connector](https://github.com/spiceai/cookbook/blob/trunk/file/README.md)
     - [ ] [Git](https://github.com/spiceai/cookbook/blob/trunk/git/README.md)
     - [ ] [GitHub](https://github.com/spiceai/cookbook/blob/trunk/github/README.md)
     - [ ] [Glue](https://github.com/spiceai/cookbook/tree/trunk/glue/README.md)
     - [ ] [Google Cloud Storage (GCS)](https://github.com/spiceai/cookbook/blob/trunk/gcs/README.md)
     - [ ] [GraphQL](https://github.com/spiceai/cookbook/blob/trunk/graphql/README.md)
     - [ ] [HTTP](https://github.com/spiceai/cookbook/blob/trunk/http/README.md)
     - [ ] [Hugging Face Datasets](https://github.com/spiceai/cookbook/blob/trunk/huggingface/README.md)
     - [ ] [MSSQL](https://github.com/spiceai/cookbook/blob/trunk/mssql/README.md)
     - [ ] [MySQL](https://github.com/spiceai/cookbook/blob/trunk/mysql/connector/README.md)
     - [ ] [MySQL CDC](https://github.com/spiceai/cookbook/blob/trunk/mysql/cdc/README.md)
     - [ ] [MySQL Aurora CDC](https://github.com/spiceai/cookbook/blob/trunk/mysql/rds-aurora-cdc/README.md)
     - [ ] [PostgreSQL](https://github.com/spiceai/cookbook/blob/trunk/postgres/connector/README.md)
     - [ ] [PostgreSQL CDC](https://github.com/spiceai/cookbook/blob/trunk/postgres/cdc/README.md)
     - [ ] [S3](https://github.com/spiceai/cookbook/blob/trunk/s3/README.md)
     - [ ] [SharePoint](https://github.com/spiceai/cookbook/blob/trunk/sharepoint/README.md)
     - [ ] [Snowflake](https://github.com/spiceai/cookbook/blob/trunk/snowflake/README.md)
     - [ ] [Spark](https://github.com/spiceai/cookbook/blob/trunk/spark/README.md)
     - [ ] [Supabase](https://github.com/spiceai/cookbook/blob/trunk/postgres/supabase/README.md)
     - [ ] [Spice.ai Cloud Platform](https://github.com/spiceai/cookbook/blob/trunk/spiceai/README.md)
     - [ ] [Debezium CDC (plain & SASL/SCRAM)](https://github.com/spiceai/cookbook/blob/trunk/cdc-debezium/README.md)
     - [ ] [IMAP](https://github.com/spiceai/cookbook/blob/trunk/imap/README.md)
     - [ ] [Elasticsearch](https://github.com/spiceai/cookbook/blob/trunk/elasticsearch/connector/README.md)
     - [ ] [Kafka](https://github.com/spiceai/cookbook/blob/trunk/kafka/README.md)
     - [ ] [MongoDB](https://github.com/spiceai/cookbook/blob/trunk/mongodb/connector/README.md)
     - [ ] [MongoDB Change Streams](https://github.com/spiceai/cookbook/blob/trunk/mongodb/change-streams/README.md)
     - [ ] [ODBC](https://github.com/spiceai/cookbook/blob/trunk/odbc/README.md)
     - [ ] [Oracle](https://github.com/spiceai/cookbook/blob/trunk/oracle/README.md)
     - [ ] [PlanetScale (MySQL)](https://github.com/spiceai/cookbook/blob/trunk/mysql/planetscale/README.md)
     - [ ] [Redshift](https://github.com/spiceai/cookbook/blob/trunk/redshift/README.md)
     - [ ] [ScyllaDB](https://github.com/spiceai/cookbook/blob/trunk/scylladb/README.md)
     - [ ] [SMB](https://github.com/spiceai/cookbook/blob/trunk/smb/README.md)
     - [ ] [Snowflake DML](https://github.com/spiceai/cookbook/blob/trunk/snowflake/dml/README.md)
     - [ ] Update connector status per [Connector RC Criteria](https://github.com/spiceai/spiceai/blob/trunk/docs/criteria/connectors/rc.md).

   - **Data Accelerators**
     - [ ] [Cayenne Accelerator](https://github.com/spiceai/cookbook/blob/trunk/cayenne/README.md)
     - [ ] [Caching Accelerator](https://github.com/spiceai/cookbook/blob/trunk/caching/accelerator/README.md)
     - [ ] Update accelerator status per [Accelerator RC Criteria](https://github.com/spiceai/spiceai/blob/trunk/docs/criteria/accelerators/rc.md)

   - **Catalog Connectors**
     - [ ] [ADBC Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/adbc/README.md)
     - [ ] [Databricks Unity Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/databricks/README.md)
     - [ ] [Spice.ai Cloud Platform Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/spiceai/README.md)
     - [ ] [Unity Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/unity_catalog/README.md)
     - [ ] [Glue Catalog](https://github.com/spiceai/cookbook/tree/trunk/catalogs/glue/README.md)
     - [ ] [Iceberg Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/iceberg/README.md)
       - [ ] [Hadoop Catalog](https://github.com/spiceai/cookbook/tree/trunk/catalogs/iceberg-hadoop/README.md)
     - [ ] [DuckLake Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/ducklake/README.md)
     - [ ] [MSSQL Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/mssql/README.md)
     - [ ] [MySQL Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/mysql/README.md)
     - [ ] [Oracle Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/oracle/README.md)
     - [ ] [PostgreSQL Catalog](https://github.com/spiceai/cookbook/blob/trunk/catalogs/postgres/README.md)
     - [ ] [PostgreSQL Catalog CDC](https://github.com/spiceai/cookbook/blob/trunk/catalogs/postgres-cdc/README.md)

   - **AI/ML Models**
     - [ ] [Searching GitHub files with Spice](https://github.com/spiceai/cookbook/tree/trunk/search_github_files)
     - [ ] [Text-to-SQL (Tools)](https://github.com/spiceai/cookbook/tree/trunk/text-to-sql)
     - [ ] [Spice with Azure OpenAI](https://github.com/spiceai/cookbook/tree/trunk/azure_openai)
     - [ ] [OpenAI SDK](https://github.com/spiceai/cookbook/tree/trunk/openai_sdk)
     - [ ] [Nvidia NIM](https://github.com/spiceai/cookbook/tree/trunk/nvidia-nim)
     - [ ] [LLM Memory](https://github.com/spiceai/cookbook/tree/trunk/llm-memory)
     - [ ] [Model-Context-Protocol (MCP)](https://github.com/spiceai/cookbook/tree/trunk/mcp)
     - [ ] [AI SQL Function](https://github.com/spiceai/cookbook/blob/trunk/ai/README.md)
     - [ ] [Hybrid Search & Real Time Indexing](https://github.com/spiceai/cookbook/blob/trunk/search/hybrid/README.md)
     - [ ] [DeepSeek](https://github.com/spiceai/cookbook/blob/trunk/deepseek/README.md)
     - [ ] [Llama](https://github.com/spiceai/cookbook/blob/trunk/llama/README.md)
     - [ ] [OpenAI Model](https://github.com/spiceai/cookbook/blob/trunk/models/openai/README.md)
     - [ ] [Spice.ai Model](https://github.com/spiceai/cookbook/blob/trunk/models/spiceai/README.md)
     - [ ] [xAI Model](https://github.com/spiceai/cookbook/blob/trunk/models/xai/README.md)
     - [ ] [Filesystem Model](https://github.com/spiceai/cookbook/blob/trunk/models/filesystem/README.md)
     - [ ] [Local Embedding Model](https://github.com/spiceai/cookbook/blob/trunk/embeddings/filesystem/README.md)
     - [ ] [Spice.ai Embedding Model](https://github.com/spiceai/cookbook/blob/trunk/embeddings/spiceai/README.md)
     - [ ] [OpenAI Responses API](https://github.com/spiceai/cookbook/blob/trunk/openai-responses-api/README.md)
     - [ ] [MCP Server](https://github.com/spiceai/cookbook/blob/trunk/mcp-server/README.md)
     - [ ] [LLM Judge](https://github.com/spiceai/cookbook/blob/trunk/llm-judge/README.md)
     - [ ] [Generative Visualisations](https://github.com/spiceai/cookbook/blob/trunk/generative-visualisations/README.md)
     - [ ] [Elasticsearch Search](https://github.com/spiceai/cookbook/blob/trunk/search/elasticsearch/README.md)

   - **SDK Samples**
     - [ ] [Spice with gospice SDK](https://github.com/spiceai/cookbook/blob/trunk/client-sdk/gospice-sdk-sample/README.md)
     - [ ] [Spice with Java SDK](https://github.com/spiceai/cookbook/blob/trunk/client-sdk/spice-java-sdk-sample/README.md)
     - [ ] [Spice with rust SDK](https://github.com/spiceai/cookbook/blob/trunk/client-sdk/spice-rs-sdk-sample/README.md)
     - [ ] [Spice with spice.js SDK](https://github.com/spiceai/cookbook/blob/trunk/client-sdk/spice.js-sdk-sample/README.md)
     - [ ] [Spice with spicepy SDK](https://github.com/spiceai/cookbook/blob/trunk/client-sdk/spicepy-sdk-sample/README.md)
     - [ ] [Spice with Dotnet SDK](https://github.com/spiceai/cookbook/blob/trunk/client-sdk/spice-dotnet-sdk-sample/README.md)

   - **Other Cookbook Recipes**
     - [ ] [Sales BI (Apache Superset)](https://github.com/spiceai/cookbook/blob/trunk/sales-bi/README.md)
     - [ ] [Accelerated table data quality (constraints)](https://github.com/spiceai/cookbook/blob/trunk/acceleration/constraints/README.md)
     - [ ] [Advanced Data Refresh](https://github.com/spiceai/cookbook/blob/trunk/acceleration/data-refresh/README.md)
     - [ ] [Data Retention Policy](https://github.com/spiceai/cookbook/blob/trunk/retention/README.md)
     - [ ] [Deploying to Kubernetes](https://github.com/spiceai/cookbook/blob/trunk/kubernetes/README.md)
     - [ ] [Federated SQL Query](https://github.com/spiceai/cookbook/blob/trunk/federation/README.md)
     - [ ] [Indexes on Accelerated Data](https://github.com/spiceai/cookbook/blob/trunk/acceleration/indexes/README.md)
     - [ ] [Refresh Data Window](https://github.com/spiceai/cookbook/blob/trunk/refresh-data-window/README.md)
     - [ ] [Cron Dataset Schedules](https://github.com/spiceai/cookbook/blob/trunk/acceleration/cron/README.md)
     - [ ] [Acceleration Snapshots](https://github.com/spiceai/cookbook/blob/trunk/acceleration/snapshots/README.md)
     - [ ] [SQL Results Caching](https://github.com/spiceai/cookbook/blob/trunk/caching/sql_results/README.md)
     - [ ] [Encryption in transit via TLS](https://github.com/spiceai/cookbook/blob/trunk/tls/README.md)
     - [ ] [TPC-H Benchmarking](https://github.com/spiceai/cookbook/blob/trunk/tpc-h/README.md)
     - [ ] [API Key Authentication](https://github.com/spiceai/cookbook/blob/trunk/api_key/README.md)
     - [ ] [Grafana datasource integration](https://github.com/spiceai/cookbook/blob/trunk/grafana-datasource/README.md)
     - [ ] [Python ADBC Client](https://github.com/spiceai/cookbook/blob/trunk/clients/adbc/README.md)
     - [ ] [Java JDBC Client](https://github.com/spiceai/cookbook/blob/trunk/clients/java/README.md)
     - [ ] [Scala JDBC Client](https://github.com/spiceai/cookbook/blob/trunk/clients/scala/README.md)
     - [ ] [Distributed Query](https://github.com/spiceai/cookbook/blob/trunk/distributed/README.md)
     - [ ] [mTLS](https://github.com/spiceai/cookbook/blob/trunk/mtls/README.md)
     - [ ] [Async Queries](https://github.com/spiceai/cookbook/blob/trunk/async-queries/README.md)
     - [ ] [Full-Text Search](https://github.com/spiceai/cookbook/blob/trunk/full-text-search/README.md)
     - [ ] [Vectors on S3](https://github.com/spiceai/cookbook/blob/trunk/vectors/s3/README.md)
     - [ ] [CQRS](https://github.com/spiceai/cookbook/blob/trunk/cqrs/README.md)
     - [ ] [JSON Strings](https://github.com/spiceai/cookbook/blob/trunk/json_strings/README.md)
     - [ ] [Hashed Partitioning](https://github.com/spiceai/cookbook/blob/trunk/hashed_partitioning/README.md)
     - [ ] [Dual Dataset Registration](https://github.com/spiceai/cookbook/blob/trunk/acceleration/dual-dataset-registration/README.md)
     - [ ] [Docker Deployment](https://github.com/spiceai/cookbook/blob/trunk/docker/README.md)
     - [ ] [Localpod](https://github.com/spiceai/cookbook/blob/trunk/localpod/README.md)
     - [ ] [Cloud Connect Dev](https://github.com/spiceai/cookbook/blob/trunk/cloud-connect-dev/README.md)

## Focus Areas

Based on the [milestone](https://github.com/spiceai/spiceai/milestones) for this release, create testing focus areas and assign 1-2 DRIs responsible for each testing focus area.

Testing focus DRIs are responsible for:

* Reviewing or creating cookbooks for the focus area component
* Reviewing or creating documentation for the focus area component
* Running the cookbook for the focus area component
* Performing additional ad-hoc testing for the focus area component

* Focus area 1:
  * [ ] DRI
  * [ ] DRI

## Final Updates

- [ ] Merge any pending [Docs PRs](https://github.com/spiceai/docs/pulls).
- [ ] **Minor release only:** (Docs DRI) Manually dispatch [Create Versioned Docs Release](https://github.com/spiceai/docs/actions/workflows/create_release.yml) in [spiceai/docs](https://github.com/spiceai/docs) with version `X.Y` and base branch `trunk`. Review and merge the generated PR, confirming it adds `website/versioned_docs/version-X.Y.x/`, `website/versioned_sidebars/version-X.Y.x-sidebars.json`, and `X.Y.x` at the start of `website/versions.json`.

- [ ] Merge any pending Merge pending [Cookbook PRs](https://github.com/spiceai/cookbook/pulls)

- [ ] Prepare and finalize release notes:
  - [ ] Acknowledge external and new contributors.
  - [ ] List notable dependency updates (e.g. `datafusion`, `datafusion-table-providers`) under `## Dependencies`.
  - [ ] Summarize any cookbook changes under `## Cookbook`.
  - [ ] Run [Generate Changelog](https://github.com/spiceai/spiceai/actions/workflows/generate_changelog.yml) to update the release notes.
    - Use parameters:
      - Previous Release Tag: the previous release tag (e.g. `v1.4.0`). This is the tag of the previous release we want to compare against.
      - Release Branch: the release branch (e.g. `release/1.5`). This is the branch that contains the new changes that are based on the release branch. If this is a prep branch, use that branch here.
      - The script will generate the changes it believes are in the release. It also generates a list of changes that are only in trunk but not in the release branch, but this is not always accurate. Please review the changes and copy any changes that are missing into the release notes changelog.

- [ ] Add references to any SDK releases in the release notes:
  - [ ] [spice.js](https://github.com/spiceai/spice.js/releases)
  - [ ] [spicepy](https://github.com/spiceai/spicepy/releases)
  - [ ] [spice-rs](https://github.com/spiceai/spice-rs/releases)
  - [ ] [spice-java](https://github.com/spiceai/spice-java/releases)
  - [ ] [spice-dotnet](https://github.com/spiceai/spice-dotnet/releases)
  - [ ] [gospice](https://github.com/spiceai/gospice/releases)
  - [ ] [spiceai/skills](https://github.com/spiceai/skills/releases) — version must match runtime (e.g. `2.3.0` / tag `v2.3.0`)

- [ ] [Generate Spicepod JSON schema](https://github.com/spiceai/spiceai/actions/workflows/generate_json_schema.yml) and cherry-pick schema update PR onto the release branch.

- [ ] Run [Generate Acknowledgements](https://github.com/spiceai/spiceai/actions/workflows/generate_acknowledgements.yml) **on the release branch** to update acknowledgements in [docs](https://github.com/spiceai/docs/blob/trunk/website/docs/acknowledgements/index.md).

- [ ] Verify `version.txt` and version in `Cargo.toml` using [docs/RELEASE.md](https://github.com/spiceai/spiceai/blob/trunk/docs/RELEASE.md#version-update).

- [ ] **QA DRI sign-off** and **Docs DRI sign-off** confirming readiness and completeness.

## Release Publication Steps

For release lines 2.4 and earlier, follow the release steps in that branch's copy of this template instead.

In these steps, `{version}` is the version in `version.txt` on the release branch, without a leading `v` (for example `1.0.0-rc.1`).

- [ ] Cherry-pick the release notes (`docs/release_notes/v{version}.md`) onto the release branch. Without them, `publish_release` prints a command that publishes a stable version as a pre-release.
- [ ] Check the release branch head has a green `trunk-tests` status, the full post-merge suite. If it has none yet, run `gh workflow run trunk_tests.yml --ref release/{major.minor} -f branch=release/{major.minor}` and wait for it.
- [ ] Run [build_release](https://github.com/spiceai/spiceai/actions/workflows/build_release.yml) on the release branch with `release_version` set to `{version}`. Don't create or push the release tag: the command that `publish_release` prints creates it. Its `Release health` job refuses a commit without a green `trunk-tests` status; set `unhealthy_reason` only for a known flake or infrastructure fault.
  - [ ] Wait for the [build_release run](https://github.com/spiceai/spiceai/actions/workflows/build_release.yml) to finish successfully.
- [ ] Create a [draft GitHub Release](https://github.com/spiceai/spiceai/releases/new) with the new tag `v{version}`, targeting the release branch. Leave the description empty to use the checked-in release notes, or paste the notes. Don't set the pre-release or latest options: the command that `publish_release` prints sets them.
- [ ] Run [publish_release](https://github.com/spiceai/spiceai/actions/workflows/publish_release.yml) on the release branch with `release_version` set to `{version}`. If commits that don't change the release were merged to the release branch after the build, set `commit` to the full SHA that `build_release` built.
  - [ ] Wait for the `upload` job. It needs no approval. It attaches the binaries to the draft release and leaves it a draft. Its log and job summary show the `gh release edit` command for this release, with the pre-release and latest options and the built commit.
  - [ ] Run that command. It publishes the release and creates the tag at the built commit. It marks an RC as a pre-release, and a stable version as the latest release when it's the highest stable version released.
  - [ ] Have a release approver other than the person who started the run approve the `publish` job. Approve it only after the command was run: approving means that the release is published. The job changes nothing. It checks that the release is published, has the correct pre-release and latest options, has its tag at the built commit, and holds exactly the assets of the build. If it fails, its message lists every problem and how to fix it. Fix them, then re-run the failed jobs.
  - [ ] Monitor the [publish_release run](https://github.com/spiceai/spiceai/actions/workflows/publish_release.yml) for the Docker image builds. When they finish, approve the Docker image publish job. It pushes the `{version}` image tag, and moves `latest` automatically when the release is the latest release. Open source releases publish no CUDA image.
  - [ ] Check the [Docker Hub](https://hub.docker.com/r/spiceai/spiceai/tags) and [GHCR](https://github.com/spiceai/spiceai/pkgs/container/spiceai) image tags.
  - If a job fails, re-run the failed jobs of the same run.
- [ ] **Latest release only:** Pin `v{version}` on install.spiceai.org. Follow "Updating the scripts" in the install.spiceai.org Worker's README, and merge the pull request once its checks pass. Merging starts the Worker's deploy, which waits for a second person to approve it ("Deploying" in the same README); the pin is live once that deploy finishes. Until then, the `Check install.spiceai.org` job of the publish_release run warns with the pin to make.
- [ ] Ensure all newly released SDKs (mentioned in release notes) are published
- [ ] Publish [spiceai/skills](https://github.com/spiceai/skills) GitHub Release for this runtime version (bump `.claude-plugin/plugin.json` + `marketplace.json` version to match runtime; tag `vX.Y.Z`; confirm [Release Plugin](https://github.com/spiceai/skills/actions/workflows/release.yml) uploaded the zip asset)
- [ ] Update the [Helm chart](https://github.com/spiceai/spiceai/blob/trunk/deploy/chart) (chart version e.g. `1.8.3` & image.tag e.g. `1.8.3-models`) in the release branch (not in trunk).
  - [ ] If this is a **minor** release, replace the `ghcr.io/spiceai/spiceai-nightly` repository in `values.yaml` with `spiceai/spiceai` and change the tag to the release version (e.g. `1.0.0`).
  - [ ] [Release Chart workflow](https://github.com/spiceai/helm-charts/actions/workflows/release.yml) is triggered using the release branch.
- [ ] Perform a final test pass on the released binaries and Docker images.
- [ ] Run the following workflows to confirm installation health after the release is marked as official:
  - [ ] [E2E Test Release Installation](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_release_install.yml), with no inputs. Its `install.spiceai.org serves the latest release` job checks the release, commit and sha256 the site serves against GitHub, and fails until the pin above is live.
  - [ ] [E2E Test Release Installation (Helm)](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_release_install_helm.yml)
  - [ ] [E2E Test CLI](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_spice_cli.yml)
    - Use parameters:
      - Branch: `trunk`
      - Build the CLI: `false`
      - Release Version: the version tag released.
- [ ] **Engineering DRI (Primary):** Publish the OSS release post to [spiceai.org/releases](https://spiceai.org/releases) using the `release-blog-post` skill. Do this after the GitHub Release is published. Do not close this endgame until the post is live.
  - [ ] Add `website/releases/v{version}.md` in [spiceai/docs](https://github.com/spiceai/docs) under `website/releases/`, and merge that pull request.
  - [ ] When applicable, update the docs banner version in [docusaurus.config.ts](https://github.com/spiceai/docs/blob/trunk/website/docusaurus.config.ts). The banner names this release only when GitHub marks it Latest. Release candidates and patches on an older line leave the banner unchanged.
  - [ ] Ensure version numbers and references match the release.
  - [ ] Confirm the post is live at `https://spiceai.org/releases/v{version}`.
- [ ] Notify that the OSS release is complete and ready for communications in the release coordination channel.

## Post-Release Housekeeping

- [ ] After a **stable** release (not a release candidate), bump `release/X.Y` to the next patch `-unstable` version (e.g. after `v2.4.3`, bump to `2.4.4-unstable`). Subsequent `vX.Y.0-rc.N` releases stay on `release/X.Y` without this bump. Update all of:
  - `version.txt`
  - `[workspace.package] version` in `Cargo.toml`
  - `Cargo.lock` (workspace crate versions and any workspace-crate dependency refs)
  - Helm `deploy/chart/Chart.yaml` `version` and `deploy/chart/values.yaml` `image.tag`
  - `.schema/openapi.json` `info.version`
- [ ] Bump `version.txt` and `Cargo.toml` in `trunk` to the next planned **minor** release (if required).
- [ ] If this is a **minor** release, update the scheduled benchmark job `dispatch-scheduled` in [`testoperator_dispatch.yml`](https://github.com/spiceai/spiceai/blob/trunk/.github/workflows/testoperator_dispatch.yml) to use the new release branch.
- [ ] Update [brew taps](https://github.com/spiceai/homebrew-spiceai/actions/workflows/update-formula.yml) after the final build completes.
- [ ] Remove or mark the released version in the [ROADMAP](https://github.com/spiceai/spiceai/blob/trunk/docs/ROADMAP.md).
- [ ] Update `SECURITY.md`: the latest open-source release, and the versions Spice.ai Enterprise currently supports (pre-release, latest, previous minor release line, LTS).
- [ ] Confirm docs/install refs for Skills point at the matching release (or trunk if intentional).

## Announcement Checklist

Comms owns these social and community announcements.

- [ ] X (Twitter): [@spice_ai](https://x.com/spice_ai)
- [ ] Reddit: [reddit.com/r/spiceai](https://reddit.com/r/spiceai)
- [ ] Discord: [#announcements](https://discord.gg/zv8ahzZVpf)
- [ ] Telegram: [spiceai](https://t.me/spiceai)
