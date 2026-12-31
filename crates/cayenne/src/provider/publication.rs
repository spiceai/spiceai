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
//! [`data_publication_api::PublicationSlot::suspend`]). So does an UPDATE
//! committed as one held change, whose writes may run again after a refused
//! attempt: a set prepared for the refused attempt would be abandoned while a
//! later attempt commits the rows.

use data_publication_api::{PrepareError, PreparedSet, PublicationSlot};
use datafusion_common::DataFusionError;

/// Prepares the state attached to `slot` for the commit about to happen.
///
/// # Errors
///
/// A participant that cannot prepare fails the write before it commits, with
/// the error the runtime reports when an index cannot finalize a write.
pub(crate) async fn prepare(slot: &PublicationSlot) -> super::Result<PreparedSet> {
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
