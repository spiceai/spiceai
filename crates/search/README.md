# Search development notes

## Tantivy and search cancellation

At Spice commit `085d0bbe49`, the reported `oneshot` waker-drop hazard is
unreachable through the audited `spiced` paths. Cargo resolves Tantivy 0.26.1
with `oneshot` 0.1.13 and its `async` feature. Exposure requires a channel
receiver to be polled as a future and then dropped while its sender completes.

- **Queries.** [The full-text result stream](src/generation/text_search/mod.rs)
  calls synchronous `Searcher::search` and `Searcher::doc` inside Tokio
  blocking tasks. Dropping the stream while either task runs drops its Tokio
  join handle. The running closure retains its searcher. Tantivy's own
  channel-backed `Executor::spawn_blocking` requires the `quickwit` feature,
  which is absent even with all `spiced` features enabled.
- **Index updates.** [The writer](src/generation/text_search/index.rs) uses
  synchronous `IndexWriter::commit`. Tantivy completes the prepared commit
  via `commit_future().wait()`. Segment registration and merge finalization
  also wait synchronously. `FutureResult::wait(self)` consumes the receiver
  in blocking `recv()`, so a cancelled request cannot drop that receiver
  during the wait.
- **Background work.** Tantivy drops an automatic merge's result handle
  without polling it. Its RAM directory does the same for watch broadcasts,
  while its mmap file watcher calls `wait()`. None registers an async waker
  on those receivers.

Revisit this assessment when updating either dependency, enabling Tantivy's
`quickwit` feature, or introducing a call that polls a Tantivy future, such
as awaiting a commit, explicit merge, or garbage collection. The conclusion
is specific to Spice's use of the locked versions. [Tracking issue #12552](https://github.com/spiceai/spiceai/issues/12552)

The workspace Clippy rules flag calls to `PreparedCommit::commit_future`,
`IndexWriter::merge`, and `IndexWriter::garbage_collect_files`. Use
`commit()` for commits. If explicit merge or garbage collection is needed,
consume the result with `.wait()` on a blocking thread and explain the
synchronous wait in a local `#[expect(clippy::disallowed_methods, reason = "...")]`.
Run `make check-tantivy-features` to check the resolved `spiced` dependency
graph for `quickwit`. CI runs the same check through `make lint-rust`.
