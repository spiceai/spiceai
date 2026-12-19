// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! Read freshness against real time. A writer completes commits; a reader
//! keeps a cached head with the time its GET was sent and answers queries from
//! it when it is fresh for the staleness bound S, otherwise it waits for a
//! newer GET. A bounded replica may answer from its previous cache even
//! after S while a lookup index load is in progress, without renewing the
//! cache's confirmation time. On failure or G ticks without download or
//! decode progress, it adopts the confirmed head and reads uncovered files
//! in full. A strict query can serve the head it confirmed after it started,
//! even if a newer head is already loading.
//! Several queries may share one GET. A GET observes the head when
//! it is sent, the worst case for freshness, and responses can arrive late and
//! out of order. With S = 0, events within one tick are ordered, so a query must
//! see a commit that completed earlier in its tick; with S > 0 times compare by
//! tick, a commit counting as more than S before a query from S + 1 ticks on.
//! With S = 0 the freshness property is linearizability for one
//! dataset's committed state; the token control serves any cached head at or
//! past the client's own commit number, which is read-your-writes only.
use stateright::{Model, Property};

/// Commits the writer completes.
const COMMITS: u8 = 2;
/// Head GETs the reader sends.
const GETS: u8 = 3;
/// Last tick of the discrete clock.
const CLOCK: u8 = 3;
/// An index load stalls after G ticks with no progress.
const G: u8 = 2;
/// Queries the reader answers.
const QUERIES: usize = 2;
/// A real time: the tick and the event's position within it. Positions are
/// kept only with S = 0, as dense ranks within each tick.
type Time = (u8, u8);
/// Whether an event at `t` happened no earlier than S before `start`. Ticks
/// are summed in `u16`, so any S the constructor accepts fits.
fn within(t: Time, s: u8, start: Time) -> bool {
    (u16::from(t.0) + u16::from(s), t.1) >= (u16::from(start.0), start.1)
}
/// Every time a state records.
fn times(s: &mut State) -> impl Iterator<Item = &mut Time> {
    let cache = [&mut s.cache.sent, &mut s.cache.received];
    let gets = s.gets.iter_mut().map(|(_, t)| t);
    let queries = s.queries.iter_mut().flatten().flat_map(|q| {
        let from = q.from.as_mut().map(|c| [&mut c.sent, &mut c.received]);
        std::iter::once(&mut q.start).chain(from.into_iter().flatten())
    });
    let loading = s.loading.as_mut().map(|c| [&mut c.sent, &mut c.received]);
    cache
        .into_iter()
        .chain(loading.into_iter().flatten())
        .chain(&mut s.completed)
        .chain(gets)
        .chain(queries)
}
/// Renumbers positions to dense ranks within each tick, which keeps their order,
/// or drops them when S > 0, and places the next event after the current tick's.
fn canonical(s: &mut State, bound: u8) {
    let mut seen: Vec<Time> = times(s).map(|t| *t).collect();
    seen.sort_unstable();
    seen.dedup();
    for t in times(s) {
        t.1 = if bound > 0 {
            0
        } else {
            let rank = seen.iter().filter(|o| o.0 == t.0 && o.1 < t.1).count();
            u8::try_from(rank).unwrap_or(u8::MAX)
        };
    }
    s.event = if bound > 0 {
        0
    } else {
        let current = seen.iter().filter(|o| o.0 == s.clock).count();
        u8::try_from(current).unwrap_or(u8::MAX)
    };
}
#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
    /// The staleness bound S in ticks.
    s: u8,
}
/// A cached or in-flight head: the commit it holds, when its GET was sent, and
/// when its response arrived.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
struct Copy {
    commit: u8,
    sent: Time,
    received: Time,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Query {
    start: Time,
    /// The commit number the client got back for its own last write.
    token: u8,
    served: Option<u8>,
    /// The cached copy that answered it.
    from: Option<Copy>,
    /// A GET response arrived after the query started and before it was served.
    waited: bool,
    waiting_for_index: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    clock: u8,
    /// Position the next event takes in this tick.
    event: u8,
    head: u8,
    /// Completion time of each commit, in commit order.
    completed: Vec<Time>,
    cache: Copy,
    /// The current head was adopted after an index load failed.
    scan_in_full: bool,
    loading: Option<Copy>,
    last_index_progress: u8,
    /// A load stalled and the reader adopted its head.
    index_stalled: bool,
    /// A load completed after G ticks because it kept making progress.
    progress_extended_load: bool,
    /// A strict query used a confirmed head while a newer one loaded.
    served_during_newer_load: bool,
    /// GETs in flight: the head they observed and when they were sent.
    gets: Vec<(u8, Time)>,
    sent: u8,
    queries: Vec<Option<Query>>,
    /// A query was answered from the cache with no GET since it started.
    cached_answer: bool,
    /// One GET response answered two queries.
    shared: bool,
    /// A late response older than the cache was ignored.
    late_ignored: bool,
    /// A commit completed while a GET was in flight.
    overtaken: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Tick,
    Commit,
    Send,
    Deliver(usize),
    IndexReady,
    IndexProgress,
    IndexFailed,
    IndexStalled,
    Start(usize),
    Serve(usize),
}
impl Protocol {
    pub(crate) fn new(mode: &str, bound: usize) -> Self {
        Self {
            mode: mode.into(),
            s: u8::try_from(bound).unwrap_or(u8::MAX),
        }
    }
    fn has(&self, t: &str) -> bool {
        self.mode.contains(t)
    }
    /// Whether the cache may answer query `q`.
    fn fresh(&self, cache: Copy, q: Query) -> bool {
        if self.has("token-wait") {
            cache.commit >= q.token
        } else if self.has("response-time") {
            // Freshness wrongly counted from the response's arrival.
            within(cache.received, self.s, q.start)
        } else if self.has("tick-only") {
            // Freshness wrongly compared by tick alone, so a GET sent earlier in
            // the query's tick counts as sent after it started.
            u16::from(cache.sent.0) + u16::from(self.s) >= u16::from(q.start.0)
        } else {
            // Freshness counts from when the GET was sent.
            within(cache.sent, self.s, q.start)
        }
    }
}
#[cfg(test)]
mod tests {
    use super::{Copy, Protocol, Query, within};

    /// S = 0 orders events within a tick; S > 0 compares ticks only.
    #[test]
    fn within_compares_ticks_then_positions() {
        assert!(within((1, 2), 0, (1, 1)));
        assert!(!within((1, 0), 0, (1, 1)));
        assert!(!within((0, 5), 0, (1, 0)));
        assert!(within((0, 0), 1, (1, 0)));
        assert!(!within((0, 0), 1, (2, 0)));
    }

    /// The constructor saturates S at `u8::MAX`; adding it to a tick in `u8`
    /// overflowed from S = 253 at the last tick of the clock.
    #[test]
    fn a_bound_past_the_clock_covers_every_earlier_event() {
        assert!(within((3, 0), 253, (3, 1)));
        assert!(within((3, 0), u8::MAX, (3, 1)));
        let q = Query {
            start: (3, 0),
            token: 0,
            served: None,
            from: None,
            waited: false,
            waiting_for_index: false,
        };
        let cache = Copy {
            commit: 0,
            sent: (3, 0),
            received: (3, 0),
        };
        assert!(Protocol::new("reads-tick-only", 300).fresh(cache, q));
    }
}
impl Model for Protocol {
    type State = State;
    type Action = Action;
    fn init_states(&self) -> Vec<State> {
        let mut init = State {
            clock: 0,
            event: 0,
            head: 0,
            completed: vec![],
            cache: Copy::default(),
            scan_in_full: false,
            loading: None,
            last_index_progress: 0,
            index_stalled: false,
            progress_extended_load: false,
            served_during_newer_load: false,
            gets: vec![],
            sent: 0,
            queries: vec![None; QUERIES],
            cached_answer: false,
            shared: false,
            late_ignored: false,
            overtaken: false,
        };
        canonical(&mut init, self.s);
        vec![init]
    }
    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        a.extend([Action::Tick, Action::Commit, Action::Send]);
        for j in 0..s.gets.len() {
            a.push(Action::Deliver(j));
        }
        if s.loading.is_some() {
            if s.clock - s.last_index_progress >= G {
                a.push(Action::IndexStalled);
            } else {
                a.extend([
                    Action::IndexReady,
                    Action::IndexProgress,
                    Action::IndexFailed,
                ]);
            }
        }
        for q in 0..QUERIES {
            a.extend([Action::Start(q), Action::Serve(q)]);
        }
        crate::prune_for_simulation(self, s, a);
    }
    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        let mut next = s.clone();
        let now = (s.clock, s.event);
        match action {
            Action::Tick => {
                if s.clock >= CLOCK {
                    return None;
                }
                next.clock += 1;
            }
            Action::Commit => {
                if s.head >= COMMITS {
                    return None;
                }
                next.head += 1;
                next.completed.push(now);
                next.overtaken |= !s.gets.is_empty();
            }
            Action::Send => {
                if s.sent >= GETS {
                    return None;
                }
                next.sent += 1;
                next.gets.push((s.head, now));
            }
            Action::Deliver(j) => {
                let (commit, sent) = s.gets[j];
                next.gets.remove(j);
                if commit >= s.cache.commit {
                    // A reader never adopts a lower head.
                    let received = Copy {
                        commit,
                        sent,
                        received: now,
                    };
                    if self.has("index-load") && commit > s.cache.commit {
                        // One load at a time. The next GET can confirm the
                        // newer head again after this load completes.
                        if s.loading.is_none() {
                            next.loading = Some(received);
                            next.last_index_progress = s.clock;
                        }
                    } else {
                        next.cache = received;
                    }
                    for q in next.queries.iter_mut().flatten() {
                        if q.served.is_none() {
                            q.waited = true;
                        }
                    }
                } else {
                    next.late_ignored = true;
                }
            }
            Action::IndexProgress => {
                next.last_index_progress = s.clock;
            }
            Action::IndexReady | Action::IndexFailed | Action::IndexStalled => {
                next.cache = next.loading.take()?;
                next.progress_extended_load |=
                    action == Action::IndexReady && s.clock - next.cache.received.0 >= G;
                next.last_index_progress = 0;
                next.scan_in_full = action != Action::IndexReady;
                next.index_stalled = action == Action::IndexStalled;
            }
            Action::Start(q) => {
                if s.queries[q].is_some() {
                    return None;
                }
                next.queries[q] = Some(Query {
                    start: now,
                    // The client's own write is the first commit, once it completed,
                    // so the token precedes the query in real time.
                    token: u8::from(!s.completed.is_empty()),
                    served: None,
                    from: None,
                    waited: false,
                    waiting_for_index: false,
                });
            }
            Action::Serve(q) => {
                let query = s.queries[q]?;
                let waiting_for_index = s.loading.is_some()
                    && s.clock - s.last_index_progress < G
                    && self.s > 0
                    && !self.fresh(s.cache, query);
                if query.served.is_some() || (!waiting_for_index && !self.fresh(s.cache, query)) {
                    return None;
                }
                next.cached_answer |= !query.waited;
                next.served_during_newer_load |= self.s == 0
                    && s.cache.commit > 0
                    && s.loading.is_some_and(|load| load.commit > s.cache.commit);
                next.shared |= query.waited
                    && s.queries
                        .iter()
                        .flatten()
                        .any(|o| o.waited && o.from == Some(s.cache));
                next.queries[q] = Some(Query {
                    served: Some(s.cache.commit),
                    from: Some(s.cache),
                    waiting_for_index,
                    ..query
                });
            }
        }
        if next == *s {
            return None;
        }
        // The event took the position after every recorded time in the tick.
        next.event = next.event.saturating_add(1);
        canonical(&mut next, self.s);
        Some(next)
    }
    fn format_action(&self, action: &Action) -> String {
        match action {
            Action::Tick => "the clock ticks".into(),
            Action::Commit => "the writer completes a commit".into(),
            Action::Send => "the reader sends a head GET".into(),
            Action::Deliver(i) => format!("GET response {i} arrives"),
            Action::IndexReady => "lookup index load completes".into(),
            Action::IndexProgress => "lookup index receives bytes or decodes a run".into(),
            Action::IndexStalled => "lookup index stalls for G ticks; adopt with full reads".into(),
            Action::IndexFailed => {
                "lookup index load fails; adopt the head with full file reads".into()
            }
            Action::Start(q) => format!("query {q} starts"),
            Action::Serve(q) => format!("query {q} is answered from the cache"),
        }
    }
    fn format_step(&self, last_state: &State, action: Action) -> Option<String> {
        let s = self.next_state(last_state, action)?;
        Some(crate::explorer::summary(&[
            format!(
                "staleness bound S = {} tick(s); times are tick.order",
                self.s
            ),
            format!("clock {}", s.clock),
            crate::explorer::flags(&[
                ("answered from cache", s.cached_answer),
                ("one GET answered two queries", s.shared),
                ("late response ignored", s.late_ignored),
                ("commit completed while a GET was in flight", s.overtaken),
            ]),
        ]))
    }
    fn as_svg(&self, path: stateright::Path<State, Action>) -> Option<String> {
        use crate::explorer::{Event, Timeline, Tone, state_and_trace, steps};
        let t = |time: Time| format!("{}.{}", time.0, time.1);
        let last = path.last_state().clone();
        let completed: Vec<String> = last
            .completed
            .iter()
            .enumerate()
            .map(|(i, c)| format!("commit {} at {}", i + 1, t(*c)))
            .collect();
        let mut boxes = vec![
            (
                format!("HEAD (commit {}, clock {})", last.head, last.clock),
                if completed.is_empty() {
                    vec!["no commits".into()]
                } else {
                    completed
                },
                Tone::Live,
            ),
            (
                "READER CACHE".into(),
                vec![
                    format!("commit {}", last.cache.commit),
                    format!(
                        "GET sent {} received {}",
                        t(last.cache.sent),
                        t(last.cache.received)
                    ),
                ],
                Tone::Actor,
            ),
        ];
        if let Some(loading) = last.loading {
            boxes.push((
                "LOOKUP INDEX LOAD".into(),
                vec![format!("commit {}", loading.commit)],
                Tone::Staged,
            ));
        }
        if !last.gets.is_empty() {
            boxes.push((
                "GETS IN FLIGHT".into(),
                last.gets
                    .iter()
                    .map(|(c, sent)| format!("observed commit {c}, sent {}", t(*sent)))
                    .collect(),
                Tone::Staged,
            ));
        }
        for (q, query) in last.queries.iter().enumerate() {
            if let Some(query) = query {
                let mut lines = vec![format!(
                    "started {} (own write: commit {})",
                    t(query.start),
                    query.token
                )];
                lines.push(match query.served {
                    Some(c) => format!("answered with commit {c}"),
                    None => "waiting".into(),
                });
                if let Some(from) = query.from {
                    lines.push(format!("from a GET sent {}", t(from.sent)));
                }
                boxes.push((format!("QUERY {q}"), lines, Tone::Actor));
            }
        }
        let (writer, head, reader) = (0, 1, 2);
        let mut lanes = vec![
            "writer".to_string(),
            "head".to_string(),
            "reader cache".to_string(),
        ];
        lanes.extend((0..QUERIES).map(|q| format!("query {q}")));
        let mut events = vec![];
        for (before, action, after) in steps(path) {
            let event = match action {
                Action::Tick => {
                    Event::on(writer, format!("clock -> {}", after.clock)).tone(Tone::Gone)
                }
                Action::Commit => {
                    Event::on(writer, format!("commit {} completes", after.head)).to(head)
                }
                Action::Send => {
                    Event::on(reader, format!("GET sent; observes commit {}", before.head))
                        .to(head)
                        .tone(Tone::Staged)
                }
                Action::Deliver(i) => {
                    let (c, _) = before.gets[i];
                    // The rule `next_state` applies: a response older than the
                    // cache is ignored. Comparing whole caches misreads an accepted
                    // response for the cached commit, since `canonical` renumbers
                    // the times it would change.
                    if c < before.cache.commit {
                        Event::on(
                            head,
                            format!("response (commit {c}) ignored: older than cache"),
                        )
                        .to(reader)
                        .tone(Tone::Gone)
                    } else if self.has("index-load") && c > before.cache.commit {
                        Event::on(head, format!("response: commit {c} needs lookup indexes"))
                            .to(reader)
                    } else {
                        Event::on(head, format!("response: cache now commit {c}")).to(reader)
                    }
                }
                Action::IndexReady => Event::on(
                    reader,
                    format!("index ready: cache now commit {}", after.cache.commit),
                ),
                Action::IndexProgress => {
                    Event::on(reader, "lookup index receives bytes or decodes a run")
                }
                Action::IndexFailed | Action::IndexStalled => Event::on(
                    reader,
                    format!(
                        "index unavailable: read files in full at commit {}",
                        after.cache.commit
                    ),
                ),
                Action::Start(q) => Event::on(3 + q, "start").tone(Tone::Actor),
                Action::Serve(q) => {
                    let served = after.queries[q].and_then(|x| x.served).unwrap_or(0);
                    Event::on(reader, format!("answers query {q} with commit {served}"))
                        .to(3 + q)
                        .tone(Tone::Actor)
                }
            };
            events.push(event.breaking(&crate::explorer::broken(self, &before, &after)));
        }
        Some(state_and_trace(&boxes, &Timeline { lanes, events }))
    }
    fn properties(&self) -> Vec<Property<Self>> {
        let mut p = vec![
            Property::always(
                "query includes every commit completed more than S before it started",
                |m: &Protocol, s: &State| {
                    s.queries.iter().flatten().all(|q| {
                        q.served.is_none_or(|v| {
                            let required = s
                                .completed
                                .iter()
                                .filter(|&&t| !within(t, m.s, q.start))
                                .count();
                            (m.s > 0 && q.waiting_for_index) || usize::from(v) >= required
                        })
                    })
                },
            ),
            Property::sometimes("query waits for a GET", |_, s: &State| {
                s.queries
                    .iter()
                    .flatten()
                    .any(|q| q.waited && q.served.is_some_and(|v| v > 0))
            }),
            Property::sometimes("two queries share one GET", |_, s: &State| s.shared),
            Property::sometimes("late GET response ignored", |_, s: &State| s.late_ignored),
            Property::sometimes(
                "commit completes while a GET is in flight",
                |_, s: &State| s.overtaken,
            ),
            Property::sometimes(
                "query served while a newer commit exists",
                |_, s: &State| {
                    s.queries
                        .iter()
                        .flatten()
                        .any(|q| q.served.is_some_and(|v| v < s.head))
                },
            ),
        ];
        if self.s == 0 || self.has("token-wait") {
            // Read-your-writes across nodes needs S = 0 or the token rule; it is
            // not promised under a staleness bound.
            p.push(Property::always(
                "query includes the client's own write",
                |_, s: &State| {
                    s.queries
                        .iter()
                        .flatten()
                        .all(|q| q.served.is_none_or(|v| v >= q.token))
                },
            ));
        }
        if self.has("index-load") {
            p.push(Property::sometimes(
                "index load completes after G ticks while making progress",
                |_, s: &State| s.progress_extended_load,
            ));
            if self.s == 0 {
                p.push(Property::sometimes(
                    "strict query serves its confirmed head while a newer one loads",
                    |_, s: &State| s.served_during_newer_load,
                ));
            }
            p.push(Property::sometimes(
                "query serves a new head after G ticks without index progress",
                |_, s: &State| {
                    s.index_stalled
                        && s.queries
                            .iter()
                            .flatten()
                            .any(|q| q.served == Some(s.cache.commit))
                },
            ));
            p.push(Property::sometimes(
                "query serves a new head after its index load fails",
                |_, s: &State| {
                    s.scan_in_full
                        && s.queries
                            .iter()
                            .flatten()
                            .any(|q| q.served == Some(s.cache.commit))
                },
            ));
        }
        if self.s > 0 && self.has("index-load") {
            p.push(Property::sometimes(
                "query serves past S while a newer head waits for its lookup index",
                |m: &Protocol, s: &State| {
                    s.queries.iter().flatten().any(|q| {
                        q.waiting_for_index
                            && q.served.is_some_and(|version| {
                                usize::from(version)
                                    < s.completed
                                        .iter()
                                        .filter(|&&t| !within(t, m.s, q.start))
                                        .count()
                            })
                    })
                },
            ));
        }
        if self.s > 0 {
            p.push(Property::sometimes(
                "query answered from the cache within S",
                |_, s: &State| s.cached_answer,
            ));
        }
        p
    }
}

#[cfg(test)]
mod explorer_tests {
    use super::{Action, Protocol};
    use stateright::{Model, Path};

    /// An accepted response for the commit the cache already holds leaves the
    /// cache's canonical state unchanged; the timeline must still call it
    /// accepted, as `next_state` does.
    #[test]
    fn same_commit_response_is_drawn_as_accepted() {
        let model = Protocol::new("reads", 1);
        let init = model.init_states().remove(0);
        let actions = [Action::Send, Action::Start(0), Action::Deliver(0)];
        let path = Path::from_actions(&model, init, &actions).expect("enabled trace");
        let svg = model.as_svg(path).expect("reads draws");
        assert!(svg.contains("response: cache now commit 0"), "{svg}");
        assert!(!svg.contains("ignored"), "{svg}");
    }
}
