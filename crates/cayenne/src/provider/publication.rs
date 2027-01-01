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

//! Publishing the state a write fills outside the table, such as a full-text
//! index, with the write's rows.
//!
//! A write path that publishes its rows in one flip calls [`prepare`] once the
//! write's input has ended and before it takes the locks its readers wait on,
//! then [`publish`] inside the flip, after the write committed and before the
//! listing fence lets a scan see the rows. If the write does not commit, the
//! path drops the [`PreparedSet`], which abandons it. Paths without a call keep
//! publishing that state after the write, through the index's own lifecycle.
//!
//! Only the overwrite, the staged plain append, the grouped append commit and
//! the memory-mode overwrite call these. A memory-mode scan takes no fence, so
//! the memory-mode overwrite stores its rows and publishes straight after:
//! until then a search can miss a row a scan returns. A segmented append commits once per
//! segment and suspends the slot for its whole write (see
//! [`data_publication_api::PublicationSlot::suspend`]). A write inside an
//! UPDATE committed as one held change prepares nothing either (see
//! [`prepare`]): it may run again after a refused attempt.

use data_publication_api::{PrepareError, PreparedSet, PublicationSlot};
use datafusion_common::DataFusionError;

/// Prepares the state attached to `slot` for the commit about to happen.
///
/// # Errors
///
/// A participant that cannot prepare fails the write before it commits, with
/// the error the runtime reports when an index cannot finalize a write.
pub(crate) async fn prepare(slot: &PublicationSlot) -> super::Result<PreparedSet> {
    // A write inside a held change runs again when its owner's commit is
    // refused, while the slot hands its participants out once: a set prepared
    // for the refused attempt would be abandoned, and the attempt that commits
    // would find nothing attached. Such a write prepares nothing, whichever of
    // its tasks asks, and what is attached is left to the write that attached it.
    if crate::catalog::held_changes().is_some() {
        return Ok(PreparedSet::default());
    }
    slot.prepare()
        .await
        .map_err(|error| super::Error::DataFusion {
            source: prepare_failure(&error),
        })
}

fn prepare_failure(error: &PrepareError) -> DataFusionError {
    DataFusionError::Execution(format!(
        "Failed to finalize index '{}' after writing: {}. The write was rejected because the index would otherwise be left stale.",
        error.participant, error.source
    ))
}

/// Publishes what [`prepare`] answered, from inside the flip that makes the
/// write's rows visible.
///
/// The write has committed, so a participant that fails cannot fail it here:
/// the participant reports the failure through its own write lifecycle (a
/// full-text index fails the write when the sink finalizes it).
pub(crate) async fn publish(table: &str, prepared: PreparedSet) {
    if prepared.is_empty() {
        return;
    }
    for failure in prepared.publish().await {
        tracing::debug!(
            table,
            participant = failure.participant,
            error = %failure.source,
            "Publishing state kept outside the table with a write's rows failed"
        );
    }
}

/// A participant that records what a table does with it.
#[cfg(test)]
pub(crate) mod recording {
    use std::sync::Arc;

    use async_trait::async_trait;
    use data_publication_api::{Attached, BoxError, PreparedPublication, PublicationParticipant};

    use crate::provider::table::CayenneTableProvider;

    /// What the table did with the participant, in order.
    pub(crate) type Events = Arc<parking_lot::Mutex<Vec<&'static str>>>;

    pub(crate) const PREPARED: &str = "prepared";
    /// Published while a writer held the listing fence, so before a scan
    /// started then could list the table.
    pub(crate) const PUBLISHED_UNDER_THE_FENCE: &str = "published under the fence";
    pub(crate) const PUBLISHED_OUTSIDE_THE_FENCE: &str = "published outside the fence";
    /// Prepared, then dropped unpublished.
    pub(crate) const ABANDONED: &str = "abandoned";

    struct Participant {
        events: Events,
        table: CayenneTableProvider,
    }

    impl std::fmt::Debug for Participant {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("Participant").finish_non_exhaustive()
        }
    }

    #[async_trait]
    impl PublicationParticipant for Participant {
        fn name(&self) -> &'static str {
            "recording"
        }

        async fn prepare(&self) -> Result<Option<Box<dyn PreparedPublication>>, BoxError> {
            self.events.lock().push(PREPARED);
            Ok(Some(Box::new(Prepared {
                events: Arc::clone(&self.events),
                table: self.table.clone_for_write(),
                published: false,
            })))
        }
    }

    struct Prepared {
        events: Events,
        table: CayenneTableProvider,
        published: bool,
    }

    #[async_trait]
    impl PreparedPublication for Prepared {
        fn name(&self) -> &'static str {
            "recording"
        }

        async fn publish(mut self: Box<Self>) -> Result<(), BoxError> {
            self.published = true;
            self.events
                .lock()
                .push(if self.table.listing_fence_held_by_writer() {
                    PUBLISHED_UNDER_THE_FENCE
                } else {
                    PUBLISHED_OUTSIDE_THE_FENCE
                });
            Ok(())
        }
    }

    impl Drop for Prepared {
        fn drop(&mut self) {
            if !self.published {
                self.events.lock().push(ABANDONED);
            }
        }
    }

    /// Attaches a recording participant to `table`'s publication slot, as the
    /// driver of a write does before the write. Detached when the guard drops.
    pub(crate) fn attach(table: &CayenneTableProvider) -> (Attached, Events) {
        let events = Events::default();
        let attached = table
            .publication_slot()
            .attach(vec![Arc::new(Participant {
                events: Arc::clone(&events),
                table: table.clone_for_write(),
            }) as Arc<dyn PublicationParticipant>])
            .expect("an idle slot takes the participant");
        (attached, events)
    }

    /// Nothing prepared, published or abandoned the participant so far, and it
    /// is still in `table`'s slot for the next commit to prepare. Prepares it,
    /// so call it last.
    pub(crate) async fn assert_left_attached(table: &CayenneTableProvider, events: &Events) {
        assert_eq!(
            *events.lock(),
            [] as [&str; 0],
            "nothing touched what was attached"
        );
        let prepared = table
            .publication_slot()
            .prepare()
            .await
            .expect("the participant prepares");
        assert!(
            !prepared.is_empty(),
            "what was attached is still in the slot"
        );
        assert_eq!(*events.lock(), [PREPARED]);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use data_publication_api::{
        BoxError, PreparedPublication, PublicationParticipant, PublicationSlot,
    };

    #[derive(Debug)]
    struct CannotPrepare;

    #[async_trait]
    impl PublicationParticipant for CannotPrepare {
        fn name(&self) -> &'static str {
            "full_text"
        }

        async fn prepare(&self) -> Result<Option<Box<dyn PreparedPublication>>, BoxError> {
            Err("the index writer is closed".into())
        }
    }

    /// A participant that cannot prepare fails the write with the error an index
    /// that cannot finalize a write already reports.
    #[tokio::test]
    async fn a_participant_that_cannot_prepare_fails_the_write_before_it_commits() {
        let slot = Arc::new(PublicationSlot::default());
        let _attached = slot
            .attach(vec![
                Arc::new(CannotPrepare) as Arc<dyn PublicationParticipant>
            ])
            .expect("an idle slot accepts a write's participants");

        let error = super::prepare(&slot)
            .await
            .expect_err("the participant fails the prepare");
        assert_eq!(
            error.to_string(),
            "Execution error: Failed to finalize index 'full_text' after writing: the index writer is closed. The write was rejected because the index would otherwise be left stale."
        );
    }
}
