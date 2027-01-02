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

use std::collections::HashMap;

use arrow::datatypes::Schema;

use super::{JSON_KEY_COLUMN_PREFIX, JsonAnswer, JsonKeyColumn, stored::MAX_KEYS_PER_COLUMN};

/// Round-trip the name so only the current key and answer semantics qualify.
pub(crate) fn parse(schema: &Schema, name: &str) -> Option<JsonKeyColumn> {
    let (_, rest) = name
        .strip_prefix(JSON_KEY_COLUMN_PREFIX)?
        .strip_prefix(':')?
        .split_once(':')?;
    let (kind, rest) = rest.split_once(':')?;
    let (answer, length, rest) = if let Some((function, _)) = kind.split_once('.') {
        let answer = JsonAnswer::ALL
            .into_iter()
            .find(|a| a.function_name() == function)?;
        let (length, rest) = rest.split_once(':')?;
        (Some(answer), length, rest)
    } else {
        (None, kind, rest)
    };
    let (column, suffix) = rest.split_at_checked(length.parse().ok()?)?;
    let key = suffix.strip_prefix(':')?;
    let source = schema.index_of(column).ok()?;
    let parsed = match answer {
        Some(answer) => JsonKeyColumn::answer(source, column, key, answer)?,
        None => JsonKeyColumn::new(source, column, key)?,
    };
    (parsed.name() == name && parsed.matches(schema) && schema.field_with_name(name).is_err())
        .then_some(parsed)
}

/// An empty selection leaves the whole pick on the sampling path.
pub(crate) fn choose<'a>(
    schema: &Schema,
    files: impl IntoIterator<Item = (u64, impl IntoIterator<Item = &'a str>)>,
) -> Vec<JsonKeyColumn> {
    let mut total = 0_u128;
    let mut coverage = HashMap::<&str, u128>::new();
    for (rows, names) in files {
        total += u128::from(rows);
        for name in names {
            if name.starts_with(JSON_KEY_COLUMN_PREFIX) {
                *coverage.entry(name).or_default() += u128::from(rows);
            }
        }
    }
    if total == 0 {
        return Vec::new();
    }
    let mut candidates: Vec<_> = coverage
        .into_iter()
        .filter(|(_, rows)| *rows >= total.div_ceil(2))
        .filter_map(|(name, rows)| Some((parse(schema, name)?, rows)))
        .collect();
    candidates.sort_unstable_by(|(a, ar), (b, br)| {
        (a.answer.is_some(), a.source)
            .cmp(&(b.answer.is_some(), b.source))
            .then(br.cmp(ar))
            .then(a.key.cmp(&b.key))
            .then(a.name.cmp(&b.name))
    });

    let mut carried = Vec::new();
    let mut budget = total / 2;
    for group in candidates
        .chunk_by(|(a, _), (b, _)| a.source == b.source && a.answer.is_some() == b.answer.is_some())
    {
        let mut count = 0;
        for (column, rows) in group {
            // An answer travels only with its key text, including at the per-column limit.
            if let Some(text) = column.key_text()
                && !carried.contains(&text)
            {
                continue;
            }
            // Each missing column can require a separate document walk.
            let Some(left) = budget.checked_sub(total - rows) else {
                return Vec::new();
            };
            budget = left;
            carried.push(column.clone());
            count += 1;
            if count == MAX_KEYS_PER_COLUMN {
                break;
            }
        }
    }
    carried
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::json_shred::{hidden_answer_column_name, hidden_column_name};
    use arrow::datatypes::{DataType, Field};

    #[test]
    fn only_current_unambiguous_names_count_towards_row_coverage() {
        let doc = "D:øc";
        let collision = hidden_column_name(doc, "taken");
        let schema = Schema::new(vec![
            Field::new(doc, DataType::Utf8, true),
            Field::new(&collision, DataType::Utf8, true),
        ]);
        let text = hidden_column_name(doc, "a:b");
        let answer = hidden_answer_column_name(doc, "a:b", JsonAnswer::Bool);
        let invalid = [
            collision,
            hidden_column_name(doc, "42"),
            hidden_column_name("missing", "a"),
            text.replacen(":v1:", ":v0:", 1),
            answer.replace(".v1:", ".v0:"),
            text.replacen(":5:", ":3:", 1),
        ];
        let names = invalid.iter().map(String::as_str);
        assert_eq!(choose(&schema, [(1, names)]), Vec::<JsonKeyColumn>::new());
        let keys = [text.as_str(), answer.as_str()];
        let choose_for = |n| choose(&schema, [(n, keys.to_vec()), (1, Vec::new())]);
        assert_eq!(
            choose_for(2),
            Vec::<JsonKeyColumn>::new(),
            "two missing columns exceed the budget"
        );
        assert_eq!(
            choose_for(3)
                .iter()
                .map(JsonKeyColumn::name)
                .collect::<Vec<_>>(),
            keys
        );
        let minority = hidden_column_name(doc, "minority");
        let selected = choose(
            &schema,
            [
                (2, vec![text.as_str()]),
                (1, vec![text.as_str(), &minority]),
            ],
        );
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].key(), "a:b");
    }
}
