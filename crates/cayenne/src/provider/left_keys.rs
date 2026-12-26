/*
Copyright 2026 The Spice.ai OSS Authors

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

//! What left a table while transactions are open on it.
//!
//! The primary-key index cannot tell a transaction of a delete: a deleted key
//! keeps its old entry or has none. So a delete is noted here, under the table's
//! `write_lock` and before it is visible, and `COMMIT` looks up the keys that the
//! transaction read or writes.

use std::collections::HashMap;
use std::sync::{Arc, Weak};

/// The most bytes of keys that are kept. Past it they are dropped, and the
/// transactions open at that time conflict.
const MAX_BYTES: usize = 4 * 1024 * 1024;

/// Every number is a value of `clock`, which counts what is noted.
#[derive(Debug, Default)]
pub(crate) struct LeftKeys {
    clock: u64,
    /// The last delete whose keys are not known.
    unknown: u64,
    /// When keys were last dropped for memory.
    dropped: u64,
    /// The last delete whose keys were noted.
    noted: u64,
    /// The digest of each deleted primary key, and the last delete that took it.
    keys: HashMap<u128, u64>,
    /// When each open transaction began.
    open: Vec<(u64, Weak<()>)>,
}

/// When a transaction began. It is open until the last clone is dropped.
#[derive(Debug, Clone)]
pub(crate) struct Began {
    clock: u64,
    _open: Arc<()>,
}

impl LeftKeys {
    pub(crate) fn begin(&mut self) -> Began {
        self.has_open_transaction();
        let open = Arc::new(());
        self.open.push((self.clock, Arc::downgrade(&open)));
        Began {
            clock: self.clock,
            _open: open,
        }
    }

    /// Whether a transaction is open. Forgets what no open one needs.
    pub(crate) fn has_open_transaction(&mut self) -> bool {
        self.open.retain(|(_, open)| open.strong_count() > 0);
        match self.open.iter().map(|(clock, _)| *clock).min() {
            Some(oldest) => self.keys.retain(|_, clock| *clock > oldest),
            None => self.keys = HashMap::new(),
        }
        !self.open.is_empty()
    }

    /// Note a delete that may take any key. Returns what [`Self::take_back`]
    /// needs if it took none.
    pub(crate) fn note_unknown(&mut self) -> u64 {
        self.clock += 1;
        std::mem::replace(&mut self.unknown, self.clock)
    }

    pub(crate) fn unknown(&self) -> u64 {
        self.unknown
    }

    pub(crate) fn take_back(&mut self, unknown: u64) {
        self.unknown = unknown;
    }

    /// Note a delete of these primary keys.
    pub(crate) fn note(&mut self, digests: impl ExactSizeIterator<Item = u128>) {
        self.clock += 1;
        self.noted = self.clock;
        let keys = self.keys.len() + digests.len();
        if keys * size_of::<(u128, u64)>() > MAX_BYTES {
            tracing::debug!(
                keys,
                "Too many keys deleted under open transactions, which conflict"
            );
            self.keys = HashMap::new();
            self.dropped = self.clock;
        } else {
            self.keys.extend(digests.map(|digest| (digest, self.clock)));
        }
    }

    /// Whether any key may have left since a transaction began.
    pub(crate) fn any_key_since(&self, began: &Began) -> bool {
        self.unknown.max(self.dropped) > began.clock
    }

    /// Whether this key was noted since a transaction began.
    pub(crate) fn key_since(&self, began: &Began, digest: u128) -> bool {
        self.keys
            .get(&digest)
            .is_some_and(|clock| *clock > began.clock)
    }

    /// Whether some key was noted since a transaction began.
    pub(crate) fn some_key_since(&self, began: &Began) -> bool {
        self.noted > began.clock
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_kept_for_open_transactions_only_and_up_to_a_limit() {
        let mut left = LeftKeys::default();
        assert!(!left.has_open_transaction());
        let first = left.begin();
        left.note([1, 2].into_iter());
        let second = left.begin();
        left.note([2].into_iter());
        assert!(left.has_open_transaction());
        assert!(left.key_since(&first, 1) && !left.key_since(&second, 1));
        assert!(left.key_since(&first, 2) && left.key_since(&second, 2));
        drop(first);
        assert!(left.has_open_transaction());
        assert_eq!(left.keys.len(), 1, "only the second one needs its key");

        let unknown = left.note_unknown();
        let too_many = MAX_BYTES / size_of::<(u128, u64)>() + 1;
        left.note((0..too_many).map(|key| key as u128));
        left.take_back(unknown);
        assert!(left.any_key_since(&second) && left.keys.capacity() == 0);
        let third = left.begin();
        assert!(!left.any_key_since(&third));
        drop((second, third));
        assert!(!left.has_open_transaction() && left.open.is_empty());
    }
}
