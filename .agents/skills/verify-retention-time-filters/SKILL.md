---
name: verify-retention-time-filters
description: Check retention_period and refresh_data_window time filters against a running spiced. Use after changing TimestampFilterConvert, retention deletes, or the refresh window filter, to confirm ISO 8601 string columns compare as instants, NULL-time rows survive a retention-driven load, and a DATE time_partition_column loads the whole 24h window on Cayenne, with spiced in a non-UTC time zone.
---

# Verify retention and refresh-window time filters

## What it checks

`gen.py` writes one parquet file with data relative to now: 48h of rows at
1 per minute, 1 per second around `now - 24h`, 3 future rows and 4 NULL-time
rows. `ts_iso` (`...Z`), `ts_iso_off` (mixed UTC offsets) and `ts_iso_naive`
(`YYYY-MM-DD HH:MM:SS`) hold the same instant as `ts`.

On Cayenne in each mode in `MODES` (default `memory file`), with `spiced` run
under `TZ=$SPICED_TZ` (default `Asia/Tokyo`, so a read of an offset-free string in
the host zone shows up):

1. **ISO 8601 retention.** One dataset per string column, `time_format: iso8601`,
   `retention_period: 24h`. No row older than `24h` before the loads start is
   visible (a row that ages out after its load waits for the hourly check). Cayenne's
   scans hide expired rows, so this count cannot tell a deleted row from a hidden one;
   `test/spicescript/retention.yaml` checks that retention deletes them, by its
   `Evicted N records` log line. The count of
   rows at or after one cutoff (30 s past the query's start, 24 h back) equals the
   parquet's, and the 4 NULL-time rows remain. A text
   compare of the cutoff keeps or drops rows by string order, and can fail with
   `LargeUtf8 >= Utf8`. A parse that drops `ts_iso_off`'s offsets or reads
   `ts_iso_naive` in the host zone deletes or keeps hours of rows. Rows between the two
   cutoffs are not checked: `spiced` also hides, at scan time, rows older than 24 h
   before the scan by its own clock, which cannot be read from outside, so the live
   cutoff sits 30 s past the query's start, and a query that may have run past that
   moment (by a monotonic clock), or during which or since the datasets began loading
   the clock is set by more than about 0.5 s, net, fails as unchecked; steps that
   cancel out between the clock readings are not seen. A cutoff wrong by hours fails; one wrong by
   seconds does not.
2. **NULL time with retention only.** `retention_period: 24h` without
   `refresh_data_window` keeps the 4 NULL-time rows.
3. **DATE partition window.** `time_partition_column: ts_date`,
   `time_partition_format: date`, `refresh_data_window: 24h` loads the whole 24h
   window, not only rows since UTC midnight. The expected rows come from the parquet
   file: none at or before the earliest possible cut (`24h` before the load starts;
   the load keeps `ts > cut`), and exactly the parquet's rows after the latest one
   (`24h` before `spiced` is ready). A load cuts once, so the rows it keeps are
   every source row from one time between the two cuts onward, ties included. The cut
   is bounded only by the clocks read around the load: a cut anywhere in that span
   passes, so one off by less than the load's length is not caught. Every
   loaded row is matched to the parquet file by `id` and time to the microsecond, so
   a duplicate, a changed time, a gap, or a row from outside the window fails, and no
   NULL-time row may load: an explicit `refresh_data_window` excludes them (#15646).
   At least one required row must be dated before the load's UTC day, or a filter
   that loads only rows since that midnight would pass; within a minute of UTC
   midnight there is none, and the check fails as inconclusive (run it again). A load
   during which the clock is set by more than 0.5 s, net, fails as unchecked; steps
   that cancel out during it are not seen.

## Run

Needs a `spiced` build (Cayenne is always linked), `curl`, `python3` with
`pyarrow`, and, without `/proc` (macOS), `lsof`.

Each pod's `spiced` counts as started once it has logged binding the HTTP port and
answers `GET /v1/ready` with a whole HTTP 200 `ready` while it holds the listening
socket (`/proc/net/tcp` on Linux, `lsof` on macOS). Every query requires that
`spiced` to run and hold the socket before and after it, so no answer comes from
another process.

```bash
SPICED=/path/to/spiced .agents/skills/verify-retention-time-filters/run.sh
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `SPICED` | `spiced` | binary under test |
| `PY` | `python3` | interpreter with `pyarrow` |
| `HP` / `FP` | `18190` / `50161` | HTTP / Flight ports (metrics at `HP+1000`) |
| `MODES` | `memory file` | Cayenne acceleration modes to cover: `memory`, `file`, or both; unset or empty means both. A value with any other word, or with no word (blanks only), is refused with exit 2, as is a non-empty `ENGINES`, which named accelerators |
| `SPICED_TZ` | `Asia/Tokyo` | `TZ` for `spiced` |
| `KEEP` | `0` | `1` keeps the workdir with each `spiced.log`; a run that started `spiced` and did not pass (it failed or was interrupted) keeps it too |

Each check prints `PASS` or `FAIL`. The script ends with `ALL PASS` (exit 0) or
`SOME CHECKS FAILED` (exit 1).
