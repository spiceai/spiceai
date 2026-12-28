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
#![allow(clippy::implicit_hasher)]

use crate::embeddings::params as embedding_params;
use crate::token_providers::databricks::{
    DatabricksM2MTokenProvider, DatabricksU2MTokenProvider, get_workload_identity_token_provider,
    model_error,
};
use bytes::Bytes;
use cache::result::embeddings::CachedEmbeddingResult;
use cache::{CacheProvider, ScopedCache};
#[cfg(feature = "models")]
use itertools::Itertools;
use llms::HealthCheck;
#[cfg(feature = "bedrock")]
use llms::bedrock::{
    self,
    embed::{
        cohere::{CohereEmbeddingTruncate, CohereEmbeddingType},
        nova::NovaTruncationMode,
    },
};
use runtime_parameters_typed::TypedParams;
use runtime_secrets::{Secrets, get_params_with_secrets, secret_sources_from_templates};

use object_store::ObjectStoreExt;

#[cfg(feature = "models")]
use llms::embeddings::candle::tei::TeiEmbed;
use llms::embeddings::{Embed, Error as EmbedError};
#[cfg(feature = "models")]
use llms::model2vec::{Model2Vec, Model2VecOptions};
use llms::openai::DEFAULT_EMBEDDING_MODEL;
use llms::openai::embed::OpenaiEmbed;
use secrecy::{ExposeSecret, SecretString};
use snafu::ResultExt;
#[cfg(feature = "models")]
use spicepod::component::embeddings::pinned_revision;
use spicepod::component::{embeddings::EmbeddingPrefix, model::ModelFileType};
#[cfg(feature = "models")]
use std::path::Path;
use std::path::PathBuf;
use std::result::Result;
use std::str::FromStr;
use std::{collections::HashMap, sync::Arc};
use token_provider::registry::TokenProviderRegistry;
#[cfg(feature = "models")]
use tokio::fs;
use tokio::sync::RwLock;
use url::Url;

pub type EmbeddingModelStore = HashMap<String, Arc<dyn Embed>>;

/// Wraps a typed-params deserialization failure the same way `Parameters`
/// errors were surfaced for embeddings.
fn params_err(e: runtime_parameters_typed::ParamsError) -> EmbedError {
    EmbedError::FailedToInstantiateEmbeddingModel {
        source: Box::new(e),
    }
}

pub async fn try_to_embedding(
    component: &spicepod::component::embeddings::Embeddings,
    secrets: Arc<RwLock<Secrets>>,
    token_provider_registry: Arc<TokenProviderRegistry>,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let string_params = crate::model::provider_params(&component.params);

    let model_id = component.get_model_id();
    let prefix = component
        .get_prefix()
        .ok_or(EmbedError::UnknownModelSource {
            from: component.from.clone(),
        })?;
    let params = get_params_with_secrets(Arc::clone(&secrets), &string_params).await;
    let secret_sources = secret_sources_from_templates(&string_params);
    let component_name = format!("embedding {}", component.name);
    // The models key their entries by the provider's model ID and the input, which two embeddings
    // with different `params` can share, so each gets a share of the cache of its own.
    let embeddings_cache = embeddings_cache.map(|cache| {
        Arc::new(ScopedCache::new(cache))
            as Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>
    });

    match prefix {
        EmbeddingPrefix::Azure => {
            // Read before `params` moves into the typed params: federation params win over a key
            // autoloaded from a secret store, but not over one the Spicepod writes.
            let key_in_spicepod = llms::workload_identity::key_in_spicepod(
                &params,
                &["azure_api_key", "azure_entra_token"],
            );
            let typed =
                embedding_params::azure::AzureEmbeddingParams::try_from_params_with_secret_sources(
                    &component_name,
                    params,
                    &secrets,
                    &secret_sources,
                )
                .await
                .map_err(params_err)?;
            azure(
                model_id,
                component.name.as_str(),
                &typed,
                key_in_spicepod,
                embeddings_cache.clone(),
            )
            .await
        }
        EmbeddingPrefix::OpenAi => {
            // Read before `params` moves into the typed params: federation params win over an
            // API key autoloaded from a secret store, but not over one the Spicepod writes.
            let api_key_in_spicepod = llms::workload_identity::openai_api_key_in_spicepod(&params);
            let typed = embedding_params::openai::OpenAiEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            openai(
                model_id,
                component,
                &typed,
                api_key_in_spicepod,
                secrets,
                embeddings_cache.clone(),
            )
            .await
        }
        #[cfg(feature = "models")]
        EmbeddingPrefix::File => {
            let typed =
                embedding_params::file::FileEmbeddingParams::try_from_params_with_secret_sources(
                    &component_name,
                    params,
                    &secrets,
                    &secret_sources,
                )
                .await
                .map_err(params_err)?;
            file(
                model_id.as_deref(),
                component,
                &typed,
                embeddings_cache.clone(),
            )
            .await
        }
        #[cfg(not(feature = "models"))]
        EmbeddingPrefix::File => Err(EmbedError::UnknownModelSource {
            from: "file".to_string(),
        }),
        #[cfg(feature = "models")]
        EmbeddingPrefix::HuggingFace => {
            // Parsing loads an `hf_token` the Spicepod does not set from the secret stores.
            let token_in_spicepod = params.contains_key("hf_token");
            let typed = embedding_params::huggingface::HuggingFaceEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            huggingface(
                &component.name,
                model_id,
                &typed,
                token_in_spicepod,
                embeddings_cache.clone(),
            )
            .await
        }
        #[cfg(not(feature = "models"))]
        EmbeddingPrefix::HuggingFace => Err(EmbedError::UnknownModelSource {
            from: "huggingface".to_string(),
        }),
        EmbeddingPrefix::Google => {
            let typed = embedding_params::google::GoogleEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            google(model_id, &typed, embeddings_cache.clone()).await
        }
        EmbeddingPrefix::Databricks => {
            // Read before `params` moves into the typed params: federation params win over a key
            // autoloaded from a secret store, but not over one the Spicepod writes.
            let key_in_spicepod = llms::workload_identity::key_in_spicepod(
                &params,
                &["databricks_token", "databricks_client_secret"],
            );
            // The `databricks_*` params the Spicepod sets, as opposed to ones autoloaded from the
            // environment (`DATABRICKS_CLIENT_ID`, ...): a value the Spicepod sets always wins.
            let in_spicepod: HashMap<String, SecretString> = params
                .iter()
                .filter(|(key, _)| key.starts_with("databricks_"))
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            let typed = embedding_params::databricks::DatabricksEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            databricks(
                &component.name,
                model_id,
                &in_spicepod,
                &typed,
                key_in_spicepod,
                Arc::clone(&token_provider_registry),
                embeddings_cache.clone(),
            )
            .await
        }
        #[cfg(feature = "bedrock")]
        EmbeddingPrefix::Bedrock => {
            let typed = embedding_params::bedrock::BedrockEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            bedrock(&component.name, model_id, &typed, embeddings_cache.clone()).await
        }
        #[cfg(not(feature = "bedrock"))]
        EmbeddingPrefix::Bedrock => Err(EmbedError::UnknownModelSource {
            from: "bedrock".to_string(),
        }),
        #[cfg(feature = "models")]
        EmbeddingPrefix::Model2Vec => {
            // Parsing loads an `hf_token` the Spicepod does not set from the secret stores.
            let token_in_spicepod = params.contains_key("hf_token");
            let typed = embedding_params::model2vec::Model2VecEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            model2vec(
                &component.name,
                model_id,
                &typed,
                token_in_spicepod,
                embeddings_cache.clone(),
            )
            .await
        }
        #[cfg(not(feature = "models"))]
        EmbeddingPrefix::Model2Vec => Err(EmbedError::UnknownModelSource {
            from: "model2vec".to_string(),
        }),
        EmbeddingPrefix::SpiceAi => {
            let typed = embedding_params::spiceai::SpiceAiEmbeddingParams::try_from_params_with_secret_sources(
                &component_name,
                params,
                &secrets,
                &secret_sources,
            )
            .await
            .map_err(params_err)?;
            spiceai(model_id, &typed, embeddings_cache.clone())
        }
    }
}

/// An embedding model served by the Spice.ai Cloud Platform, or by another Spice runtime, such as
/// the cluster an application sidecar reads from. Both serve the `OpenAI`-compatible
/// `/v1/embeddings`, so the model is driven through the same client as `from: spiceai` chat
/// models.
fn spiceai(
    model_id: Option<String>,
    params: &embedding_params::spiceai::SpiceAiEmbeddingParams,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let Some(model_id) = model_id else {
        return Err(EmbedError::ModelNotProvided {
            model_source: "spiceai".to_string(),
        });
    };
    let endpoint = params.endpoint.as_str();
    let api_key = params.api_key.as_ref().map(ExposeSecret::expose_secret);
    // A self-hosted Spice runtime may not require authentication, but the Spice.ai Cloud Platform
    // always does, so an unset key there is a misconfiguration.
    if api_key.is_none() && llms::spiceai::is_cloud_platform(Some(endpoint)) {
        return Err(EmbedError::FailedToInstantiateEmbeddingModel {
            source: "Missing `spiceai_api_key`. Embedding models served by the Spice.ai Cloud Platform require an API key. Set `spiceai_api_key`, or set `spiceai_endpoint` to the Spice runtime serving the model. See: https://spiceai.org/docs/components/embeddings".into(),
        });
    }
    Ok(Arc::new(
        OpenaiEmbed::new(
            llms::spiceai::new_spiceai_client(model_id, Some(endpoint), api_key)
                .map_err(client_error)?,
            None,
        )
        .set_cache(embeddings_cache),
    ))
}

/// The load error for an embedding model whose HTTP client could not be built, which happens
/// only when its TLS backend cannot be initialized.
fn client_error(source: async_openai::error::OpenAIError) -> EmbedError {
    EmbedError::FailedToInstantiateEmbeddingModel {
        source: Box::new(source),
    }
}

#[cfg(feature = "models")]
async fn model2vec(
    name: &str,
    model_id: Option<String>,
    params: &embedding_params::model2vec::Model2VecEmbeddingParams,
    token_in_spicepod: bool,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let Some(model_id) = model_id else {
        return Err(EmbedError::ModelNotProvided {
            model_source: "model2vec".to_string(),
        });
    };

    // `model2vec:` takes no revision: `EmbeddingPrefix::Model2Vec` is a bare
    // `strip_prefix`, so a trailing `:rev` stays glued to the model id, which then names
    // a repository the Hub does not have — a bare not-found error for what is really an
    // unsupported-configuration mistake (#12445).
    //
    // Say so instead. `pinned_revision` defers to the same regex the `huggingface:`
    // arm uses rather than splitting on the last ':', so the two agree about what a
    // revision is: only an `org/model:rev` shape has one, and a local path — the other
    // thing `Model2Vec::load` accepts, including a Windows `C:/…` — passes through.
    //
    // The existence check mirrors `Model2Vec::load`'s own precedence, which tries the
    // id as a local path before treating it as a repo name. Without it, a directory
    // that happened to match the `org/model:rev` shape would be rejected here even
    // though the loader would have opened it — so this only ever rejects ids that
    // really would have gone to the Hub.
    let exists_locally = tokio::fs::try_exists(&model_id).await.unwrap_or(false);
    if let Some(revision) = pinned_revision(&model_id)
        .filter(|_| !exists_locally)
        .map(ToString::to_string)
    {
        return Err(EmbedError::RevisionPinningUnsupported {
            model_source: "model2vec".to_string(),
            model_id,
            revision,
        });
    }

    let hub = llms::hf::HubParams {
        token: params.hf_token.as_ref(),
        token_in_spicepod,
        endpoint: params.hf_endpoint.as_deref(),
    };
    let options = Model2VecOptions {
        normalize: params.normalize,
        subfolder: params.subfolder.clone(),
        parallelism: params.parallelism,
        embed_max_token_length: params.embed_max_token_length,
        embed_custom_batch_size: params.embed_custom_batch_size,
    };
    Model2Vec::load(name, &model_id, hub, options)
        .await
        .map(|m| Arc::new(m.set_cache(embeddings_cache)) as Arc<dyn Embed>)
        .map_err(|e| match e {
            // It names the model, the cause and the fix already.
            EmbedError::FailedToDownloadModel { .. } => e,
            e => EmbedError::FailedToInstantiateEmbeddingModel {
                source: Box::new(e),
            },
        })
}

async fn google(
    model_id: Option<String>,
    params: &embedding_params::google::GoogleEmbeddingParams,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let Some(model_id) = model_id else {
        return Err(EmbedError::ModelNotProvided {
            model_source: "google".to_string(),
        });
    };

    let client = llms::google::auth::build_client(
        llms::google::auth::VertexAuthParams {
            project: params.project.as_deref(),
            location: params.location.as_deref(),
            service_account_path: params.service_account_path.as_deref(),
            service_account_key: params.service_account_key.as_ref(),
            application_default_credentials: params
                .application_default_credentials
                .unwrap_or(false),
        },
        "embeddings.params",
    )
    .await
    .map_err(|e| EmbedError::FailedToInstantiateEmbeddingModel {
        source: Box::new(std::io::Error::other(e.to_string())),
    })?;

    let google = llms::google::Google::from_client(client, model_id)
        .into_embeddings(params.dimensions, embeddings_cache);

    Ok(Arc::new(google) as Arc<dyn Embed>)
}

#[cfg(feature = "bedrock")]
async fn bedrock(
    embedding_name: &str,
    model_id: Option<String>,
    params: &embedding_params::bedrock::BedrockEmbeddingParams,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let Some(model_id) = model_id else {
        return Err(EmbedError::ModelNotProvided {
            model_source: "bedrock".to_string(),
        });
    };

    let runtime_params = params.runtime_params();
    let client = super::util::create_bedrock_client(
        &format!("embedding '{embedding_name}' (bedrock)"),
        &runtime_params,
        "bedrock-embed",
    )
    .await
    .map_err(|error| EmbedError::FailedToInstantiateEmbeddingModel {
        source: match error {
            super::util::BedrockClientError::NoCredentials(message) => message.into(),
            super::util::BedrockClientError::Other(source) => source,
        },
    })?;

    if model_id.starts_with("amazon.titan-embed") {
        let normalize = params.normalize.unwrap_or(true);

        let Some(dimensions) = params.dimensions else {
            return Err(EmbedError::MissingParamError {
                param_key: "dimensions",
            });
        };

        if !matches!(dimensions, 256 | 512 | 1024) {
            return Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: format!(
                    "Invalid dimensions '{dimensions}' for Titan model. Must be 256, 512, or 1024"
                )
                .into(),
            });
        }

        Ok(Arc::new(
            bedrock::embed::new_titan_v2(client, normalize, dimensions).set_cache(embeddings_cache),
        ) as Arc<dyn Embed>)
    } else if model_id.starts_with("cohere.embed") {
        let truncate = params
            .truncate_mode
            .map_or_else(CohereEmbeddingTruncate::default, Into::into);
        let input_type = params.input_type.clone().unwrap_or_default();
        Ok(Arc::new(
            bedrock::embed::new_cohere(
                client,
                model_id,
                truncate,
                input_type,
                CohereEmbeddingType::Float,
            )
            .set_cache(embeddings_cache),
        ) as Arc<dyn Embed>)
    } else if model_id.starts_with("amazon.nova-2-multimodal-embeddings") {
        let Some(dimensions) = params.dimensions else {
            return Err(EmbedError::MissingParamError {
                param_key: "dimensions",
            });
        };

        if !matches!(dimensions, 256 | 384 | 1024 | 3072) {
            return Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: format!(
                    "Invalid dimensions '{dimensions}' for Nova model. Must be 256, 384, 1024, or 3072"
                )
                .into(),
            });
        }

        let embedding_purpose = params.embedding_purpose.clone().unwrap_or_default();

        let truncate = params
            .truncate_mode
            .map_or_else(NovaTruncationMode::default, Into::into);
        Ok(Arc::new(
            bedrock::embed::new_text_only_nova_multimodal(
                client,
                dimensions,
                embedding_purpose,
                truncate,
            )
            .set_cache(embeddings_cache),
        ) as Arc<dyn Embed>)
    } else {
        Err(EmbedError::ModelDoesNotExist {
            model_name: model_id,
        })
    }
}

#[cfg(feature = "models")]
async fn huggingface(
    name: &String,
    model_id: Option<String>,
    params: &embedding_params::huggingface::HuggingFaceEmbeddingParams,
    token_in_spicepod: bool,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let hub = llms::hf::HubParams {
        token: params.hf_token.as_ref(),
        token_in_spicepod,
        endpoint: params.hf_endpoint.as_deref(),
    };
    let pooling = params.pooling.map(embedding_params::Pooling::as_str);
    let truncation = params.truncate.unwrap_or_default().direction();
    if let Some(id) = model_id {
        // `get_model_id` joins a pinned revision onto the repo id as `org/model:revision`, so
        // the two halves have to be recovered before the repo id reaches the Hub. Passing the
        // joined string through requests a repo named `org/model:revision`, which does not
        // exist, and leaves the revision defaulted to `main`. `chat` splits the same
        // convention back out; this path did not.
        let (repo_id, revision) = spicepod::component::model::split_hf_model_id(&id);
        Ok(Arc::new(
            TeiEmbed::from_hf(
                name,
                repo_id,
                revision,
                hub,
                pooling,
                params.max_seq_length,
                truncation,
            )
            .await?
            .set_cache(embeddings_cache)
            .set_cache_model_id(name),
        ))
    } else {
        Err(EmbedError::ModelNotProvided {
            model_source: "huggingface".to_string(),
        })
    }
}

async fn databricks(
    embedding_name: &str,
    model_id: Option<String>,
    raw_params: &HashMap<String, SecretString>,
    params: &embedding_params::databricks::DatabricksEmbeddingParams,
    key_in_spicepod: Option<&str>,
    token_provider_registry: Arc<TokenProviderRegistry>,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let endpoint = params.endpoint.as_str();
    let Some(model_id) = model_id else {
        return Err(EmbedError::ModelNotProvided {
            model_source: "databricks".to_string(),
        });
    };

    let token_opt = params.token.as_ref().map(ExposeSecret::expose_secret);
    let client_id = crate::token_providers::databricks::component_client_id(
        raw_params,
        params.client_id.as_ref(),
        params.client_secret.as_ref(),
    );
    let client_secret = params
        .client_secret
        .as_ref()
        .map(ExposeSecret::expose_secret);

    #[cfg(feature = "databricks")]
    let user_agent = Some(data_components::databricks::user_agent());
    #[cfg(not(feature = "databricks"))]
    let user_agent: Option<&'static str> = None;

    let embedding_error = |error| EmbedError::FailedToInstantiateEmbeddingModel {
        source: Box::new(model_error(error)),
    };
    if let Some(identity) = params
        .federation(
            raw_params,
            crate::token_providers::databricks::in_github_actions(),
        )
        .workload_identity(
            key_in_spicepod,
            params.token.is_some() || params.client_secret.is_some(),
        )
        .map_err(embedding_error)?
    {
        let token_provider = get_workload_identity_token_provider(
            &format!("embedding '{embedding_name}' (databricks)"),
            endpoint,
            identity,
        )
        .await
        .map_err(embedding_error)?;
        return Ok(Arc::new(
            llms::databricks::from_token_provider(
                endpoint,
                model_id.as_str(),
                token_provider,
                user_agent,
                HealthCheck::Required,
            )
            .map_err(client_error)?
            .set_cache(embeddings_cache),
        ) as Arc<dyn Embed>);
    }

    match (token_opt, client_id, client_secret) {
        (Some(_), Some(_) | None, Some(_)) => {
            Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: "Either `databricks_token` or `databricks_client_id` and `databricks_client_secret` should be provided, not both.".into(),
            })
        }
        (Some(_), Some(_), None) => {
            Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: "Either `databricks_token` or `databricks_client_id` and `databricks_client_secret` should be provided.".into(),
            })
        }
        (None, None, None) => Err(EmbedError::FailedToInstantiateEmbeddingModel {
            source: format!(
                "Found no credential for embedding '{embedding_name}' (databricks). {}. See: https://spiceai.org/docs/components/embeddings/databricks",
                crate::token_providers::databricks::NO_CREDENTIAL_MESSAGE
            )
            .into(),
        }),
        (None, None, Some(_client_secret)) => {
            Err(EmbedError::FailedToInstantiateEmbeddingModel {
                source: "If `databricks_client_secret` is provided, `databricks_client_id` must also be provided.".into(),
            })
        }
        (Some(token), None, None) => Ok(Arc::new(
            llms::databricks::from_access_token(endpoint, model_id.as_str(), token, user_agent)
                .map_err(client_error)?
                .set_cache(embeddings_cache),
        ) as Arc<dyn Embed>),

        (None, Some(client_id), Some(client_secret)) => {
            let token_provider = token_provider_registry
                .get_or_create_provider(format!("databricks_m2m_{endpoint}_{client_id}"), || async {
                    DatabricksM2MTokenProvider::try_new(
                        endpoint.to_string(),
                        client_id.to_string(),
                        client_secret.into(),
                    )
                    .await
                })
                .await
            .map_err(|e| EmbedError::FailedToInstantiateEmbeddingModel {
                source: Box::from(format!(
                    "Could not retrieve M2M tokens from Databricks. Error: {e}"
                )),
            })?;
            Ok(Arc::new(
                llms::databricks::from_token_provider(
                    endpoint,
                    model_id.as_str(),
                    token_provider,
                    user_agent,
                    HealthCheck::Required,
                )
                .map_err(client_error)?
                .set_cache(embeddings_cache),
            ) as Arc<dyn Embed>)
        }
        (None, Some(client_id), None) => {
            let token_provider = token_provider_registry
                .get_or_create_provider::<DatabricksU2MTokenProvider, std::convert::Infallible, _, _>(format!("databricks_u2m_{endpoint}_{client_id}"), || async {
                    Ok(DatabricksU2MTokenProvider::new(
                        endpoint.to_string(),
                        client_id.to_string(),
                    ))
                })
                .await
            .map_err(|e| EmbedError::FailedToInstantiateEmbeddingModel {
                source: Box::from(format!(
                    "Could not retrieve U2M tokens from Databricks. Error: {e}"
                )),
            })?;
            Ok(Arc::new(
                llms::databricks::from_token_provider(
                    endpoint,
                    model_id.as_str(),
                    token_provider,
                    user_agent,
                    HealthCheck::Skip,
                )
                .map_err(client_error)?
                .set_cache(embeddings_cache),
            ) as Arc<dyn Embed>)
        }
    }
}

#[cfg(feature = "models")]
async fn file(
    model_id: Option<&str>,
    component: &spicepod::component::embeddings::Embeddings,
    params: &embedding_params::file::FileEmbeddingParams,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let weights = model_id
        .map(ToString::to_string)
        .or_else(|| component.find_any_file_path(ModelFileType::Weights))
        .unwrap_or_default();
    if !matches!(
        Path::new(&weights)
            .file_name()
            .and_then(|name| name.to_str()),
        Some("model.safetensors" | "pytorch_model.bin")
    ) {
        return Err(EmbedError::UnsupportedLocalWeights { weights });
    }
    let listed = |file_type, file| {
        component.find_any_file_path(file_type).ok_or_else(|| {
            EmbedError::LocalModelFileNotProvided {
                weights: weights.clone(),
                file,
            }
        })
    };
    let config_path = listed(ModelFileType::Config, "config.json")?;
    let tokenizer_path = listed(ModelFileType::Tokenizer, "tokenizer.json")?;
    let pooling = params
        .pooling
        .map(|p| embedding_params::Pooling::as_str(p).to_string());
    let truncation = params.truncate.unwrap_or_default().direction();
    Ok(Arc::new(
        TeiEmbed::from_local(
            Path::new(&weights),
            Path::new(&config_path),
            Path::new(&tokenizer_path),
            pooling,
            params.max_seq_length,
            truncation,
        )
        .await?
        .set_cache(embeddings_cache)
        .set_cache_model_id(&component.name),
    ))
}

async fn azure(
    model_id: Option<String>,
    component_name: &str,
    params: &embedding_params::azure::AzureEmbeddingParams,
    key_in_spicepod: Option<&'static str>,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let Some(model_name) = model_id else {
        return Err(EmbedError::FailedToInstantiateEmbeddingModel {
            source: format!("For embedding model '{component_name}', model id must be specified in `from:azure:<model_id>`.").into(),
        });
    };
    let api_key = params.api_key.as_ref().map(ExposeSecret::expose_secret);
    let entra_token = params.entra_token.as_ref().map(ExposeSecret::expose_secret);
    if api_key.is_some() && entra_token.is_some() {
        return Err(EmbedError::FailedToInstantiateEmbeddingModel {
            source: format!(
                "Azure embedding model '{model_name}' can only use one of 'azure_api_key' or 'azure_entra_token'."
            )
            .into(),
        });
    }

    if let Some(client) = llms::workload_identity::azure_federated_client(
        &format!("embedding '{component_name}' (azure)"),
        &model_name,
        &params.federation(),
        key_in_spicepod,
        api_key.is_some() || entra_token.is_some(),
        &llms::workload_identity::AzureEnvironment::from_process(),
        llms::openai::ChatBackend::ChatCompletions,
    )
    .await
    .map_err(llms::workload_identity::FederationError::into_embed_error)?
    {
        return Ok(Arc::new(
            OpenaiEmbed::new(client, None).set_cache(embeddings_cache),
        ));
    }

    let Some(endpoint) = params.endpoint.as_deref().filter(|e| !e.trim().is_empty()) else {
        return Err(EmbedError::FailedToInstantiateEmbeddingModel {
            source: format!(
                "Azure embedding model '{model_name}' needs `endpoint`, the endpoint of its Azure OpenAI resource, such as https://my-resource.openai.azure.com. See: https://spiceai.org/docs/components/embeddings/azure"
            )
            .into(),
        });
    };

    Ok(Arc::new(
        OpenaiEmbed::new(
            llms::openai::new_azure_client(
                model_name,
                Some(endpoint),
                params.api_version.as_deref(),
                params.deployment_name.as_deref(),
                entra_token,
                api_key,
            )
            .map_err(client_error)?,
            None,
        )
        .set_cache(embeddings_cache),
    ))
}

async fn openai(
    model_id: Option<String>,
    component: &spicepod::component::embeddings::Embeddings,
    params: &embedding_params::openai::OpenAiEmbeddingParams,
    api_key_in_spicepod: Option<&'static str>,
    secrets: Arc<RwLock<Secrets>>,
    embeddings_cache: Option<Arc<dyn CacheProvider<CachedEmbeddingResult> + Send + Sync>>,
) -> Result<Arc<dyn Embed>, EmbedError> {
    let usage_tier = params.usage_tier;
    let model = model_id.unwrap_or(DEFAULT_EMBEDDING_MODEL.to_string());

    let label = format!("embedding '{}' (openai)", component.name);
    if let Some(client) = llms::workload_identity::openai_federated_client(
        &label,
        &model,
        &params.federation(),
        api_key_in_spicepod,
        llms::openai::ChatBackend::ChatCompletions,
    )
    .await
    .map_err(llms::workload_identity::FederationError::into_embed_error)?
    {
        let embed = OpenaiEmbed::new(client, Some(usage_tier.into())).set_cache(embeddings_cache);
        return with_tokenizer_file(embed, component, secrets).await;
    }
    if let Some(message) = llms::workload_identity::openai_missing_credential(
        &label,
        params.api_key.as_ref().map(ExposeSecret::expose_secret),
        params.endpoint.as_str(),
    ) {
        return Err(EmbedError::FailedToInstantiateEmbeddingModel {
            source: message.into(),
        });
    }

    let embed = OpenaiEmbed::new(
        llms::openai::new_openai_client(
            model,
            Some(params.endpoint.as_str()),
            params.api_key.as_ref().map(ExposeSecret::expose_secret),
            params.org_id.as_deref(),
            params.project_id.as_deref(),
            Some(usage_tier),
        )
        .map_err(client_error)?,
        Some(usage_tier.into()),
    )
    .set_cache(embeddings_cache);
    with_tokenizer_file(embed, component, secrets).await
}

/// `embed`, with the tokenizer the embedding names, if any.
async fn with_tokenizer_file<C>(
    mut embed: OpenaiEmbed<C>,
    component: &spicepod::component::embeddings::Embeddings,
    secrets: Arc<RwLock<Secrets>>,
) -> Result<Arc<dyn Embed>, EmbedError>
where
    C: async_openai::config::Config + Clone + Send + Sync + std::fmt::Debug + 'static,
{
    // For OpenAI compatible embedding models, we allow users to
    // specific the tokenizer being used, so that the model can chunk data properly.
    if let Some(tokenizer_file) = component.find_any_file(ModelFileType::Tokenizer) {
        tracing::debug!(
            "Embedding model {} will use tokenizer from local file: {}.",
            component.name,
            &tokenizer_file.path
        );
        let file_params = if let Some(params) = tokenizer_file.params {
            get_params_with_secrets(Arc::clone(&secrets), &params).await
        } else {
            HashMap::default()
        };

        let bytz = get_bytes_for_file(&component.name, tokenizer_file.path.as_str(), &file_params)
            .await
            .map_err(|source| EmbedError::FailedToCreateTokenizer { source })?;

        embed = embed.try_with_tokenizer_bytes(&bytz)?;
    }
    Ok(Arc::new(embed))
}

/// Retrieves [`Bytes`] for a file/url path.
///
/// Supports:
///   - [`object_store`] compatible URLs.
///   - Huggingface URLs, e.g. `<https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2/blob/main/tokenizer.json>`.
///   - Huggingface `FssSpec`: `hf://[<repo_type_prefix>]<repo_id>[@<revision>]/<path/in/repo>`.
async fn get_bytes_for_file(
    component: &str,
    url: &str,
    params: &HashMap<String, SecretString>,
) -> Result<Bytes, Box<dyn std::error::Error + Send + Sync>> {
    #[cfg(not(feature = "models"))]
    let _ = (component, params);

    #[cfg(feature = "models")]
    {
        use llms::hf::RepoType;
        let hf_token = params.get("hf_token");
        let segments = url.split('/').collect_vec();
        let (kind, org_id, model_id_revision, file) = match segments.as_slice() {
            [
                "https:",
                "",
                "huggingface.co",
                org_id,
                model_id,
                "blob",
                branch,
                file @ ..,
            ] => {
                return get_file_from_hf(
                    component,
                    RepoType::Model,
                    &format!("{org_id}/{model_id}"),
                    Some(branch),
                    &file.join("/"),
                    hf_token,
                )
                .await;
            }
            ["hf:", "", "datasets", org_id, model_id_revision, file @ ..] => {
                (RepoType::Dataset, *org_id, *model_id_revision, file)
            }
            ["hf:", "", "spaces", org_id, model_id_revision, file @ ..] => {
                (RepoType::Space, *org_id, *model_id_revision, file)
            }
            ["hf:", "", "models", org_id, model_id_revision, file @ ..]
            | ["hf:", "", org_id, model_id_revision, file @ ..] => {
                (RepoType::Model, *org_id, *model_id_revision, file)
            }
            _ => (RepoType::Model, "", "", &[][..]),
        };
        if !org_id.is_empty() {
            let (model_id, revision) = parse_model_id_w_revision(model_id_revision);
            return get_file_from_hf(
                component,
                kind,
                &format!("{org_id}/{model_id}"),
                revision,
                &file.join("/"),
                hf_token,
            )
            .await;
        }
    }

    // Fallback: non-HuggingFace URLs or when models feature is disabled
    // Need to add `file://` for file paths
    let final_url = match PathBuf::from_str(url).map(|p| p.canonicalize()) {
        Ok(Ok(ref p)) if p.exists() => {
            format!("file://{}", p.to_string_lossy())
        }
        _ => url.to_string(),
    };
    let url = Url::parse(final_url.as_str()).boxed()?;
    let (store, path) = object_store::parse_url(&url).boxed()?;
    store.get(&path).await.boxed()?.bytes().await.boxed()
}

/// From `hf://` spec, parse the `model_id` that may have a revision attached `all-MiniLM-L6-v2@main`.
///
/// `all-MiniLM-L6-v2` -> (`all-MiniLM-L6-v2`, None)
/// `all-MiniLM-L6-v2@main` -> (`all-MiniLM-L6-v2`, Some(`main`))
#[cfg(feature = "models")]
fn parse_model_id_w_revision(model_w_revision: &str) -> (&str, Option<&str>) {
    match model_w_revision.split_once('@') {
        Some((model_id, revision)) => (model_id, Some(revision)),
        None => (model_w_revision, None),
    }
}

#[cfg(feature = "models")]
async fn get_file_from_hf(
    component: &str,
    kind: llms::hf::RepoType,
    repo: &str,
    revision: Option<&str>,
    file: &str,
    hf_token: Option<&SecretString>,
) -> Result<Bytes, Box<dyn std::error::Error + Send + Sync>> {
    let requester = llms::hf::Requester {
        kind: "embedding model",
        name: component.to_string(),
        docs_url: "https://spiceai.org/docs/components/embeddings",
        // Spice loads an embedding model once.
        retried: false,
    };
    let hub = llms::hf::HubParams {
        token: hf_token,
        // The file's own `hf_token`, never loaded from a secret store.
        token_in_spicepod: true,
        endpoint: None,
    };
    let snapshot = llms::hf::open_paths(requester, kind, repo, revision, hub, &[file]).await?;
    let path = snapshot
        .download(&[file])
        .await?
        .pop()
        .ok_or("the download returned no file")?;
    Ok(fs::read(path).await?.into())
}
