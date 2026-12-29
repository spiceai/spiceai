// Copyright 2024-2026 The Spice.ai OSS Authors
// SPDX-License-Identifier: Apache-2.0

//! A replica's version switch for a dataset whose full-text index is stored as
//! index runs. Each writer commit adds a data file, and the record that makes
//! the file live registers the run built over it, or leaves the file
//! uncovered: rows from the inline tier, or a file committed by a release that
//! writes no runs. A registered run's object can fail to load: lost, corrupt,
//! or idle past the load's window. The run rules themselves (upload before
//! registration, reclamation by coverage) are the `index-runs` model's; this
//! one checks what a replica publishes.
//!
//! The replica confirms the head, then makes every file of the confirmed
//! version searchable: it loads the file's run, or indexes the file from the
//! data when the file is uncovered or its run failed to load. Only then does it
//! publish the version, to SQL's scan view and to search together. Until then
//! both answer the previous version. A query reads the scan view and the
//! searcher at once.
//!
//! The replica also caches search answers. The switch tells the cache, so an
//! answer read before a version is not served once the scan view shows it.
//!
//! Controls: `cache-not-told` switches without telling the cache, so a query's
//! scan reads the new version while its search is answered from before it;
//! `view-before-load` publishes the scan view as soon as the replica
//! confirms a version and moves search only once the version's runs are in, so
//! SQL and search answer different versions; `skip-unloadable` treats a run
//! that failed to load as done, as the switch treats a lookup run (SQL then
//! reads that run's files in full), so search misses rows SQL returns.
use stateright::{Model, Property};

/// Commits the writer may make; file `f` is added by version `f + 1`.
const COMMITS: usize = 3;
/// Queries the replica answers.
const QUERIES: usize = 2;

/// How a commit's file is indexed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Cover {
    /// A run is registered with the file, and its object loads.
    Run,
    /// A run is registered with the file, and its object fails to load.
    UnloadableRun,
    /// No run covers the file.
    Uncovered,
}

/// Where the replica is in making one file searchable.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
enum Status {
    #[default]
    Pending,
    /// The file's run is loaded.
    Loaded,
    /// The file's run failed to load.
    Failed,
    /// The replica indexed the file from the data.
    Indexed,
    /// Treated as done without being searchable (a control only).
    Skipped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Query {
    /// The version the scan reads.
    scan: u8,
    /// The version search answers.
    search: u8,
    /// A file the scan reads that search cannot find.
    missing: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent finite-state protocol facts and witness flags"
)]
pub(crate) struct State {
    /// How each committed file is indexed; the head is their count.
    files: Vec<Cover>,
    /// The newest head the replica confirmed.
    confirmed: u8,
    status: [Status; COMMITS],
    /// The version the scan view reads.
    view: u8,
    /// The version the searcher answers, and the files it can find.
    search: u8,
    searchable: u8,
    queries: [Option<Query>; QUERIES],
    /// A version was published with a file indexed after its run failed.
    published_after_failure: bool,
    /// A version was published with an uncovered file indexed from the data.
    published_uncovered: bool,
    /// A query answered the previous version while a newer one was loading.
    served_while_loading: bool,
    /// A query read a version whose files were all in loaded runs.
    served_from_runs: bool,
    /// The version the replica's cached search answer was read at, if it holds one.
    cached: Option<u8>,
    /// A query's search was answered from the cache.
    served_from_cache: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Commit(Cover),
    Confirm,
    LoadRun(usize),
    LoadFails(usize),
    IndexFromData(usize),
    Skip(usize),
    PublishView,
    PublishSearch,
    /// The replica caches the answer a search reads now.
    Cache,
    Read(usize),
}

#[derive(Clone, Debug)]
pub(crate) struct Protocol {
    mode: String,
}

impl Protocol {
    pub(crate) fn new(mode: &str) -> Self {
        Self { mode: mode.into() }
    }

    fn has(&self, t: &str) -> bool {
        self.mode.contains(t)
    }

    fn head(s: &State) -> u8 {
        u8::try_from(s.files.len()).unwrap_or(u8::MAX)
    }

    /// The files version `version` reads, as a bit set.
    fn files_of(version: u8) -> u8 {
        u8::try_from((1_u16 << version) - 1).unwrap_or(u8::MAX)
    }

    /// Whether file `f` is one the replica still has to make searchable.
    fn in_switch(s: &State, f: usize) -> bool {
        f < usize::from(s.confirmed)
    }

    /// Whether every file of the confirmed version is done.
    fn switch_done(s: &State) -> bool {
        (0..usize::from(s.confirmed)).all(|f| {
            matches!(
                s.status[f],
                Status::Loaded | Status::Indexed | Status::Skipped
            )
        })
    }

    fn searchable_files(s: &State) -> u8 {
        (0..usize::from(s.confirmed))
            .filter(|&f| matches!(s.status[f], Status::Loaded | Status::Indexed))
            .fold(0, |set, f| set | (1 << f))
    }

    fn enabled(&self, s: &State, action: &Action) -> bool {
        match *action {
            Action::Commit(_) => s.files.len() < COMMITS,
            Action::Confirm => s.confirmed < Self::head(s),
            Action::LoadRun(f) => {
                Self::in_switch(s, f) && s.status[f] == Status::Pending && s.files[f] == Cover::Run
            }
            Action::LoadFails(f) => {
                Self::in_switch(s, f)
                    && s.status[f] == Status::Pending
                    && s.files[f] == Cover::UnloadableRun
            }
            Action::IndexFromData(f) => {
                Self::in_switch(s, f)
                    && match s.status[f] {
                        Status::Pending => s.files[f] == Cover::Uncovered,
                        Status::Failed => !self.has("skip-unloadable"),
                        Status::Loaded | Status::Indexed | Status::Skipped => false,
                    }
            }
            Action::Skip(f) => {
                self.has("skip-unloadable")
                    && Self::in_switch(s, f)
                    && s.status[f] == Status::Failed
            }
            Action::PublishView => {
                s.view < s.confirmed && (self.has("view-before-load") || Self::switch_done(s))
            }
            // Only the control moves search on its own.
            Action::PublishSearch => {
                self.has("view-before-load") && s.search < s.confirmed && Self::switch_done(s)
            }
            Action::Cache => s.cached.is_none(),
            Action::Read(q) => s.queries[q].is_none(),
        }
    }
}

impl Model for Protocol {
    type State = State;
    type Action = Action;

    fn init_states(&self) -> Vec<State> {
        vec![State {
            files: Vec::new(),
            confirmed: 0,
            status: [Status::Pending; COMMITS],
            view: 0,
            search: 0,
            searchable: 0,
            queries: [None; QUERIES],
            published_after_failure: false,
            published_uncovered: false,
            served_while_loading: false,
            served_from_runs: false,
            cached: None,
            served_from_cache: false,
        }]
    }

    fn actions(&self, s: &State, a: &mut Vec<Action>) {
        a.extend([
            Action::Commit(Cover::Run),
            Action::Commit(Cover::UnloadableRun),
            Action::Commit(Cover::Uncovered),
            Action::Confirm,
            Action::PublishView,
            Action::PublishSearch,
            Action::Cache,
        ]);
        for f in 0..COMMITS {
            a.extend([
                Action::LoadRun(f),
                Action::LoadFails(f),
                Action::IndexFromData(f),
                Action::Skip(f),
            ]);
        }
        a.extend((0..QUERIES).map(Action::Read));
        a.retain(|action| self.enabled(s, action));
        crate::prune_for_simulation(self, s, a);
    }

    fn next_state(&self, s: &State, action: Action) -> Option<State> {
        if !self.enabled(s, &action) {
            return None;
        }
        let mut next = s.clone();
        match action {
            Action::Commit(cover) => next.files.push(cover),
            Action::Confirm => next.confirmed = Self::head(s),
            Action::LoadRun(f) => next.status[f] = Status::Loaded,
            Action::LoadFails(f) => next.status[f] = Status::Failed,
            Action::IndexFromData(f) => next.status[f] = Status::Indexed,
            Action::Skip(f) => next.status[f] = Status::Skipped,
            Action::PublishView => {
                next.view = s.confirmed;
                // The switch tells the cache: an answer read before it is not served after.
                if !self.has("cache-not-told") {
                    next.cached = None;
                }
                // The protocol publishes the scan view and the searcher
                // together; the control moves the searcher on its own.
                if !self.has("view-before-load") {
                    next.search = s.confirmed;
                    next.searchable = Self::searchable_files(s);
                    let indexed = |cover: Cover| {
                        (0..usize::from(s.confirmed))
                            .any(|f| s.files[f] == cover && s.status[f] == Status::Indexed)
                    };
                    next.published_after_failure |= indexed(Cover::UnloadableRun);
                    next.published_uncovered |= indexed(Cover::Uncovered);
                }
            }
            Action::PublishSearch => {
                next.search = s.confirmed;
                next.searchable = Self::searchable_files(s);
            }
            Action::Cache => next.cached = Some(s.search),
            Action::Read(q) => {
                // A cached answer holds the files of the version it was read at.
                let (search, searched) = match s.cached {
                    Some(version) => (version, Self::files_of(version) & s.searchable),
                    None => (s.search, s.searchable),
                };
                let missing = Self::files_of(s.view) & !searched != 0;
                next.queries[q] = Some(Query {
                    scan: s.view,
                    search,
                    missing,
                });
                next.served_from_cache |= s.cached.is_some();
                next.served_while_loading |= s.view < s.confirmed;
                next.served_from_runs |= s.view > 0
                    && s.view == s.search
                    && (0..usize::from(s.view)).all(|f| s.status[f] == Status::Loaded);
            }
        }
        (next != *s).then_some(next)
    }

    fn format_action(&self, action: &Action) -> String {
        match *action {
            Action::Commit(Cover::Run) => {
                "the writer commits a file with the run built over it".into()
            }
            Action::Commit(Cover::UnloadableRun) => {
                "the writer commits a file with a run whose object will not load".into()
            }
            Action::Commit(Cover::Uncovered) => {
                "the writer commits a file that no run covers".into()
            }
            Action::Confirm => "the replica confirms the head".into(),
            Action::LoadRun(f) => format!("the replica loads the run over file {f}"),
            Action::LoadFails(f) => format!("the run over file {f} fails to load"),
            Action::IndexFromData(f) => format!("the replica indexes file {f} from the data"),
            Action::Skip(f) => format!("the replica skips the run over file {f}"),
            Action::PublishView => "the replica publishes the confirmed version".into(),
            Action::PublishSearch => "the replica moves search to the confirmed version".into(),
            Action::Cache => "the replica caches the answer a search reads now".into(),
            Action::Read(q) => format!("query {q} reads the scan view and the searcher"),
        }
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "a query's scan and search answer one version",
                |_, s: &State| s.queries.iter().flatten().all(|q| q.scan == q.search),
            ),
            Property::always("search finds every file the scan reads", |_, s: &State| {
                s.queries.iter().flatten().all(|q| !q.missing)
            }),
            Property::sometimes(
                "a version is published after one of its runs failed to load",
                |_, s: &State| s.published_after_failure,
            ),
            Property::sometimes(
                "a version is published with an uncovered file",
                |_, s: &State| s.published_uncovered,
            ),
            Property::sometimes(
                "a query answers the previous version while a newer one loads",
                |_, s: &State| s.served_while_loading,
            ),
            Property::sometimes(
                "a query answers a version whose files are all in loaded runs",
                |_, s: &State| s.served_from_runs,
            ),
            Property::sometimes(
                "a query's search is answered from the cache",
                |_, s: &State| s.served_from_cache,
            ),
        ]
    }
}
