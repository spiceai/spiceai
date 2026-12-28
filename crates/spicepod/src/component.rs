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

use std::fmt;
use std::path::PathBuf;
use std::{fmt::Debug, marker::PhantomData};

#[cfg(feature = "schemars")]
use schemars::JsonSchema;
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, de::DeserializeOwned};
use serde_value::Value;
use snafu::prelude::*;

use crate::reader;
pub mod access;
pub mod caching;
pub mod catalog;
pub mod dataset;
pub mod embeddings;
pub mod function;
pub mod management;
pub mod model;
pub mod rerankers;
pub mod route;
pub mod runtime;
pub mod secret;
pub mod snapshot;
pub mod tool;
pub mod view;
pub mod worker;

pub trait Nameable {
    fn name(&self) -> &str;
}

pub trait WithDependsOn<T> {
    fn depends_on(&self, depends_on: &[String]) -> T;
}

/// The position and length of the first delimiter (`://`, `:` or `/`) in a
/// component's `from`. The runtime splits a dataset's or catalog's connector
/// from its path here, and the dependency trust check
/// ([`crate::host_program`]) reads the connector with it, so the two agree.
#[must_use]
pub fn find_first_delimiter(from: &str) -> Option<(usize, usize)> {
    // Find the earliest occurrence of each delimiter
    let colon_slash_slash = from.find("://");
    let colon = from.find(':');
    let slash = from.find('/');

    // Get the position and length of the first delimiter
    match (colon_slash_slash, colon, slash) {
        (Some(css), Some(c), Some(s)) => {
            let min_pos = css.min(c).min(s);
            Some(if min_pos == css {
                (css, 3)
            } else {
                (min_pos, 1)
            })
        }
        (Some(css), Some(c), None) => Some(if css < c { (css, 3) } else { (c, 1) }),
        (Some(css), None, Some(s)) => Some(if css < s { (css, 3) } else { (s, 1) }),
        (None, Some(c), Some(s)) => Some(if c < s { (c, 1) } else { (s, 1) }),
        (Some(css), None, None) => Some((css, 3)),
        (None, Some(c), None) => Some((c, 1)),
        (None, None, Some(s)) => Some((s, 1)),
        (None, None, None) => None,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
pub struct ComponentReference {
    pub r#ref: String,

    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[serde(rename = "dependsOn", alias = "datasets", default)]
    pub depends_on: Vec<String>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(feature = "schemars", derive(JsonSchema))]
#[serde(untagged)]
pub enum ComponentOrReference<T> {
    Component(T),
    Reference(ComponentReference),
}

impl<'de, T> Deserialize<'de> for ComponentOrReference<T>
where
    T: Deserialize<'de> + Debug,
{
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct ComponentOrReferenceVisitor<T>(PhantomData<T>);

        impl<'de, T> Visitor<'de> for ComponentOrReferenceVisitor<T>
        where
            T: Deserialize<'de> + Debug,
        {
            type Value = ComponentOrReference<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a Spicepod component or component reference")
            }

            fn visit_map<A>(self, map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: de::MapAccess<'de>,
            {
                // Deserialize the map into a serde_value::Value
                let content = Value::deserialize(de::value::MapAccessDeserializer::new(map))?;

                // Try to deserialize content into T (Component), tracking the
                // field path so a type error can name the field that failed.
                let component_result = serde_path_to_error::deserialize::<_, T>(content.clone());
                match component_result {
                    Ok(c) => Ok(ComponentOrReference::Component(c)),
                    Err(component_err) => {
                        // Try to deserialize content into ComponentReference
                        let reference_result = ComponentReference::deserialize(content);
                        match reference_result {
                            Ok(r) => Ok(ComponentOrReference::Reference(r)),
                            Err(_) => Err(de::Error::custom(crate::field_path::prefix_path(
                                &component_err.path().to_string(),
                                &component_err.into_inner().to_string(),
                            ))),
                        }
                    }
                }
            }
        }

        deserializer.deserialize_map(ComponentOrReferenceVisitor(PhantomData))
    }
}

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display("Unable to convert the path into a string"))]
    UnableToConvertPath,

    #[snafu(display("Unable to parse spicepod component {}: {source}", path.display()))]
    UnableToParseSpicepodComponent { source: yaml::Error, path: PathBuf },

    #[snafu(display("The component referenced by {} does not exist", path.display()))]
    InvalidComponentReference { path: PathBuf },

    #[snafu(display("Unable to open spicepod component {}: {source}", path.display()))]
    UnableToOpenSpicepodComponent {
        source: Box<reader::Error>,
        path: PathBuf,
    },
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

pub async fn resolve_component_references<ComponentType>(
    fs: &(impl reader::ReadableYaml + Send + Sync),
    base_path: impl Into<PathBuf>,
    items: &[ComponentOrReference<ComponentType>],
    component_name: &str,
) -> Result<Vec<ComponentType>>
where
    ComponentType: Clone + DeserializeOwned + Debug + WithDependsOn<ComponentType>,
{
    let base_path: PathBuf = base_path.into();
    let futures = items
        .iter()
        .map(|item| {
            let value = base_path.clone();
            async move {
                match item {
                    ComponentOrReference::Component(component) => Ok(component.clone()),
                    ComponentOrReference::Reference(reference) => {
                        let component_base_path = value.join(&reference.r#ref);

                        let component_rdr = fs
                            .open_yaml(component_base_path.clone(), component_name)
                            .await
                            .map_err(Box::new)
                            .context(UnableToOpenSpicepodComponentSnafu {
                                path: component_base_path.clone(),
                            })?
                            .ok_or_else(|| Error::InvalidComponentReference {
                                path: component_base_path.clone(),
                            })?;

                        let component_definition: ComponentType =
                            yaml::from_reader::<_, yaml::Value>(component_rdr)
                                .and_then(crate::field_path::from_value)
                                .context(UnableToParseSpicepodComponentSnafu {
                                    path: component_base_path,
                                })?;

                        let component = component_definition.depends_on(&reference.depends_on);

                        Ok(component)
                    }
                }
            }
        })
        .collect::<Vec<_>>();

    futures::future::try_join_all(futures).await
}

pub(super) fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

#[expect(clippy::ref_option)] // &Option<T> is required for serde
pub(super) fn is_default_or_none<T: Default + PartialEq>(value: &Option<T>) -> bool {
    match value {
        Some(v) => is_default(v),
        None => true,
    }
}

pub(super) const fn default_true() -> bool {
    true
}
