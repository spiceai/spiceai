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

//! A minimum data rate for HTTP request bodies.
//!
//! Hyper bounds how long a client may take to send the request headers, but not the
//! body: once the headers are in, a client can send the body one byte at a time, or
//! stop, and keep the connection, its task, and the bytes buffered so far for as
//! long as it likes. [`MinDataRateBody`] ends such a body with an error, so the
//! handler answers and the connection closes.
//!
//! The client holds a credit of time it may spend making the server wait for the
//! body. The credit starts at [`GRACE_PERIOD`], each byte received adds
//! `1 / MIN_BYTES_PER_SECOND` seconds, and every wait for the client spends it. The
//! credit never exceeds [`MAX_STALL`], so bytes sent early cannot buy a long stall
//! later: whatever a client has sent, it is cut off after at most [`MAX_STALL`] of
//! silence, and over any longer stretch it must keep up [`MIN_BYTES_PER_SECOND`].
//!
//! A wait is the time from a poll that finds no data to the poll that next finds
//! some. A handler that stops polling the body (and so never sees it pending) is
//! never charged, but time between data arriving and the handler's next poll is
//! charged to the wait it ends.

use std::{
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use bytes::{Buf, Bytes};
use http_body::{Body, Frame, SizeHint};
use snafu::prelude::*;
use tokio::time::{Instant, Sleep};

/// The average rate, in bytes per second of waiting, below which a request body is
/// ended. Far below any real network; it only stops clients that send next to nothing.
pub const MIN_BYTES_PER_SECOND: u64 = 240;

/// How long a client may wait before sending any of the body, or pause within it,
/// before the rate applies.
pub const GRACE_PERIOD: Duration = Duration::from_secs(5);

/// The longest a client may leave a body waiting, however many bytes it has sent.
/// The same bound the HTTP/1 listener gives a client to send its request headers.
pub const MAX_STALL: Duration = Duration::from_secs(30);

#[derive(Debug, Snafu)]
pub enum Error {
    #[snafu(display(
        "The request body arrived slower than {MIN_BYTES_PER_SECOND} bytes per second after a {}-second grace period, or paused for longer than {} seconds, so the runtime stopped reading it after {received} bytes. Send the whole request body without pausing.",
        GRACE_PERIOD.as_secs(),
        MAX_STALL.as_secs()
    ))]
    TooSlow { received: u64 },
}

/// A request body that ends with [`Error::TooSlow`] when its client sends it slower
/// than [`MIN_BYTES_PER_SECOND`] after the [`GRACE_PERIOD`], or pauses for longer
/// than [`MAX_STALL`].
#[pin_project::pin_project]
pub struct MinDataRateBody<B> {
    #[pin]
    inner: B,
    /// Data bytes received so far.
    received: u64,
    /// Time the client may still make the body wait, not counting the current wait.
    credit: Duration,
    /// When the current wait for the client began; `timer` is armed while set.
    waiting_since: Option<Instant>,
    /// Fires when the current wait exhausts the credit. Allocated on the first wait
    /// and reset for each later one.
    timer: Option<Pin<Box<Sleep>>>,
    /// Set once the body has ended with [`Error::TooSlow`].
    stopped: bool,
}

impl<B> MinDataRateBody<B> {
    #[must_use]
    pub fn new(inner: B) -> Self {
        Self {
            inner,
            received: 0,
            credit: GRACE_PERIOD,
            waiting_since: None,
            timer: None,
            stopped: false,
        }
    }
}

/// The waiting time `bytes` received bytes earn.
fn earned(bytes: u64) -> Duration {
    Duration::from_nanos(bytes.saturating_mul(1_000_000_000) / MIN_BYTES_PER_SECOND)
}

/// The credit left after a wait of `waited` and then `bytes` received bytes.
fn next_credit(credit: Duration, waited: Duration, bytes: u64) -> Duration {
    credit
        .saturating_sub(waited)
        .saturating_add(earned(bytes))
        .min(MAX_STALL)
}

impl<B> Body for MinDataRateBody<B>
where
    B: Body<Data = Bytes>,
    B::Error: Into<axum::BoxError>,
{
    type Data = Bytes;
    // The client's own errors pass through unchanged, so a layer that recognizes
    // one (such as the body-size limit) still does.
    type Error = axum::BoxError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.project();
        if *this.stopped {
            return Poll::Ready(None);
        }

        match this.inner.poll_frame(cx) {
            Poll::Ready(frame) => {
                let waited = this
                    .waiting_since
                    .take()
                    .map_or(Duration::ZERO, |since| since.elapsed());
                let bytes = match &frame {
                    Some(Ok(frame)) => frame.data_ref().map_or(0, |data| {
                        u64::try_from(data.remaining()).unwrap_or(u64::MAX)
                    }),
                    _ => 0,
                };
                *this.received = this.received.saturating_add(bytes);
                *this.credit = next_credit(*this.credit, waited, bytes);
                Poll::Ready(frame.map(|result| result.map_err(Into::into)))
            }
            Poll::Pending => {
                let timer = this
                    .timer
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(Instant::now())));
                if this.waiting_since.is_none() {
                    let now = Instant::now();
                    *this.waiting_since = Some(now);
                    // `credit` is at most `MAX_STALL`, so this cannot overflow.
                    timer.as_mut().reset(now + *this.credit);
                }
                ready!(timer.as_mut().poll(cx));
                *this.stopped = true;
                *this.timer = None;
                *this.waiting_since = None;
                let error: axum::BoxError = Box::new(Error::TooSlow {
                    received: *this.received,
                });
                Poll::Ready(Some(Err(error)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.stopped || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, StreamBody};
    use tokio::sync::mpsc;
    use tokio_stream::wrappers::ReceiverStream;

    type Sender = mpsc::Sender<Result<Frame<Bytes>, std::io::Error>>;
    type ChannelBody =
        MinDataRateBody<StreamBody<ReceiverStream<Result<Frame<Bytes>, std::io::Error>>>>;

    fn channel_body() -> (Sender, ChannelBody) {
        let (tx, rx) = mpsc::channel(8);
        (
            tx,
            MinDataRateBody::new(StreamBody::new(ReceiverStream::new(rx))),
        )
    }

    async fn send(tx: &Sender, bytes: usize) {
        tx.send(Ok(Frame::data(Bytes::from(vec![b'x'; bytes]))))
            .await
            .expect("the body to be listening");
    }

    fn is_too_slow(result: &Result<Frame<Bytes>, axum::BoxError>, bytes: u64) -> bool {
        matches!(
            result.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::TooSlow { received })) if *received == bytes
        )
    }

    // A client that sends nothing more is cut off exactly when its allowance runs out.
    #[tokio::test(start_paused = true)]
    async fn ends_the_body_when_the_client_exhausts_its_allowance() {
        let (tx, mut body) = channel_body();
        send(&tx, 2400).await;
        let first = body
            .frame()
            .await
            .expect("a frame")
            .expect("the first frame to be read");
        assert_eq!(first.data_ref().map(Bytes::len), Some(2400));

        // 2400 bytes earn 10 seconds on top of the 5-second grace period.
        let started = Instant::now();
        let ended = body.frame().await.expect("an error frame");
        assert!(
            is_too_slow(&ended, 2400),
            "expected TooSlow after 2400 bytes, got {ended:?}"
        );
        assert_eq!(started.elapsed(), Duration::from_secs(15));
        assert!(
            body.frame().await.is_none(),
            "the body ends after the error"
        );
        assert!(body.is_end_stream());
    }

    #[tokio::test(start_paused = true)]
    async fn reads_a_body_that_pauses_within_its_allowance() {
        let (tx, body) = channel_body();
        let sender = tokio::spawn(async move {
            send(&tx, 6).await;
            tokio::time::sleep(Duration::from_millis(4999)).await;
            send(&tx, 7).await;
        });
        let collected = body
            .collect()
            .await
            .expect("the body to be read")
            .to_bytes();
        assert_eq!(collected.len(), 13);
        sender.await.expect("the sender to finish");
    }

    // Waiting counts across pauses: two pauses that each fit the grace period but
    // together exceed it end the body.
    #[tokio::test(start_paused = true)]
    async fn counts_every_wait_toward_the_allowance() {
        let (tx, mut body) = channel_body();
        let sender = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(3)).await;
            send(&tx, 1).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            send(&tx, 1).await;
        });
        let first = body
            .frame()
            .await
            .expect("a frame")
            .expect("the first byte");
        assert_eq!(first.data_ref().map(Bytes::len), Some(1));
        let ended = body.frame().await.expect("an error frame");
        assert!(
            is_too_slow(&ended, 1),
            "expected TooSlow after 1 byte, got {ended:?}"
        );
        sender.abort();
    }

    // Bytes sent early cannot buy a long stall: a client that front-loads a large
    // part of the body and then goes silent is cut off after `MAX_STALL`.
    #[tokio::test(start_paused = true)]
    async fn caps_the_stall_a_front_loaded_body_can_buy() {
        let (tx, mut body) = channel_body();
        send(&tx, 2_000_000).await;
        let first = body
            .frame()
            .await
            .expect("a frame")
            .expect("the first frame to be read");
        assert_eq!(first.data_ref().map(Bytes::len), Some(2_000_000));

        let started = Instant::now();
        let ended = body.frame().await.expect("an error frame");
        assert!(
            is_too_slow(&ended, 2_000_000),
            "expected TooSlow after 2000000 bytes, got {ended:?}"
        );
        assert_eq!(started.elapsed(), MAX_STALL);
    }

    // A body that keeps arriving at the minimum rate is read in full, however long
    // it takes in total, and the reused timer is re-armed for every wait.
    #[tokio::test(start_paused = true)]
    async fn reads_a_long_body_that_keeps_up_the_minimum_rate() {
        let (tx, body) = channel_body();
        let sender = tokio::spawn(async move {
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_secs(4)).await;
                send(&tx, 1000).await;
            }
        });
        let collected = body
            .collect()
            .await
            .expect("the body to be read")
            .to_bytes();
        assert_eq!(collected.len(), 20_000);
        sender.await.expect("the sender to finish");
    }

    #[test]
    fn credit_grows_with_the_bytes_received_up_to_the_maximum_stall() {
        assert_eq!(next_credit(GRACE_PERIOD, Duration::ZERO, 0), GRACE_PERIOD);
        assert_eq!(
            next_credit(GRACE_PERIOD, Duration::ZERO, 240),
            GRACE_PERIOD + Duration::from_secs(1)
        );
        assert_eq!(
            next_credit(GRACE_PERIOD, Duration::from_secs(2), 1),
            Duration::from_secs(3) + Duration::from_nanos(4_166_666)
        );
        assert_eq!(
            next_credit(GRACE_PERIOD, Duration::from_secs(6), 0),
            Duration::ZERO
        );
        assert_eq!(
            next_credit(GRACE_PERIOD, Duration::ZERO, u64::MAX),
            MAX_STALL
        );
        assert_eq!(
            next_credit(MAX_STALL, Duration::from_secs(1), 1_000_000),
            MAX_STALL
        );
    }
}
