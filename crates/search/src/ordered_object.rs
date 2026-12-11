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

//! A JSON object that keeps its members in the order they were read.

use std::fmt;
use std::marker::PhantomData;

use serde::de::{MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// The most members a deserializer's size hint reserves room for up front; past it, the members
/// grow the vector as they are read.
const MAX_RESERVED_MEMBERS: usize = 64;

/// A JSON object that serializes its members in the order they were read or inserted, such as a
/// search result's primary key in primary-key column order. `V` is the type of its values.
///
/// It holds a few members per row, built once per result row and read rarely, so the members
/// are a `Vec`: building it hashes nothing and allocates once. A member read again under the
/// same name replaces the earlier value in place, as a map would. Finding a member scans the
/// members, so it is meant for small objects such as these, not as a general-purpose map.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderedJsonObject<V = Value>(Vec<(String, V)>);

impl<V> Default for OrderedJsonObject<V> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

impl<V> OrderedJsonObject<V> {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The value of the member named `key`.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&V> {
        self.0
            .iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }

    /// The value of the member named `key`, to change in place.
    pub fn get_mut(&mut self, key: &str) -> Option<&mut V> {
        self.0
            .iter_mut()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value)
    }

    /// The members, in order.
    pub fn iter(&self) -> impl Iterator<Item = (&String, &V)> {
        self.0.iter().map(|(name, value)| (name, value))
    }

    /// The member names, in order.
    pub fn keys(&self) -> impl Iterator<Item = &String> {
        self.0.iter().map(|(name, _)| name)
    }

    /// The values, in member order.
    pub fn into_values(self) -> impl Iterator<Item = V> {
        self.0.into_iter().map(|(_, value)| value)
    }

    /// Appends a member, or replaces the value of the member already named `key` where it is.
    pub fn insert(&mut self, key: String, value: V) {
        match self.0.iter_mut().find(|(name, _)| *name == key) {
            Some((_, existing)) => *existing = value,
            None => self.0.push((key, value)),
        }
    }
}

impl<V> IntoIterator for OrderedJsonObject<V> {
    type Item = (String, V);
    type IntoIter = std::vec::IntoIter<(String, V)>;

    /// The members, in order.
    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<V> FromIterator<(String, V)> for OrderedJsonObject<V> {
    fn from_iter<I: IntoIterator<Item = (String, V)>>(members: I) -> Self {
        let mut object = Self::default();
        for (key, value) in members {
            object.insert(key, value);
        }
        object
    }
}

impl<V: Serialize> Serialize for OrderedJsonObject<V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

impl<'de, V: Deserialize<'de>> Deserialize<'de> for OrderedJsonObject<V> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<V>(PhantomData<V>);

        impl<'de, V: Deserialize<'de>> Visitor<'de> for ObjectVisitor<V> {
            type Value = OrderedJsonObject<V>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
                let reserve = access.size_hint().unwrap_or(0).min(MAX_RESERVED_MEMBERS);
                let mut object = OrderedJsonObject(Vec::with_capacity(reserve));
                while let Some((key, value)) = access.next_entry::<String, V>()? {
                    object.insert(key, value);
                }
                Ok(object)
            }
        }

        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Members come back out in the order they were read, whatever their names, and a repeated
    /// name keeps the last value at its first position.
    #[test]
    fn round_trips_members_in_read_order() {
        let text =
            r#"{"k7":0,"k3":1,"k5":2,"k1":3,"k3":9,"k8":null,"k2":"x","k6":[1],"k4":{"a":1}}"#;
        let object: OrderedJsonObject =
            serde_json::from_str(text).expect("a JSON object deserializes");

        assert_eq!(
            object.keys().map(String::as_str).collect::<Vec<_>>(),
            ["k7", "k3", "k5", "k1", "k8", "k2", "k6", "k4"]
        );
        assert_eq!(object.get("k3"), Some(&json!(9)));
        assert_eq!(object.get("k9"), None);
        assert_eq!(
            serde_json::to_string(&object).expect("the object serializes"),
            r#"{"k7":0,"k3":9,"k5":2,"k1":3,"k8":null,"k2":"x","k6":[1],"k4":{"a":1}}"#
        );
    }

    #[test]
    fn rejects_a_value_that_is_not_an_object() {
        for text in ["[]", "1", "\"id\"", "null"] {
            assert!(
                serde_json::from_str::<OrderedJsonObject>(text).is_err(),
                "{text} is not an object"
            );
        }
    }
}
