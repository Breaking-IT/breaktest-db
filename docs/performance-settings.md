# Performance testing, settings and recovery

**Start with the native run API for BreakTest load tests.** Its asynchronous checkpoints allow fast ingestion. Keep a recoverable record at each generator until the database has checkpointed the corresponding batches. For separate, replayable telemetry such as UniFi or a k6 export into a generic dataset, start with buffered writes and an explicit end-of-test flush. Choose sync writes when losing acknowledged telemetry is unacceptable and the source cannot replay it.

This guide covers ingestion, query, storage and recovery tuning in the metric-tags worktree. The [benchmarks](accumulation.md) exercise generic datasets. They do not measure native run throughput, and their rates should not be used as native run capacity estimates.

## Choose a path

| Workload | Start with | Main cost or limitation |
| --- | --- | --- |
| Native BreakTest requests, errors and timings | Native binary ingestion, asynchronous checkpoints, canonical BTC3 request columns, raw timings retained | A crash can leave unknown coverage. Keep the producer data needed to reconcile it. |
| Replayable generic performance samples | Buffered, four persistent senders, batches of 4,096 rows as a starting point | Acknowledgement precedes persistence. Give samples stable identities and retain originals. |
| Generic data with no replay copy | Sync and default WAL | More write traffic, especially on large batches. Single senders did well here. |
| Concurrent durable ingestion with a tight I/O budget | Compare direct serial commits with WAL at the intended batch size | Direct waits for final data and catalog sync. Small isolated writes can be slow. |
| Frequent grouped queries on repeated tags with durable direct ingestion | Enable consolidation and accumulation together. Test delta catalogs independently. | Groups can exceed memory limits. Some queries still need raw replay. |
| Many unique series or changing tags | Start with raw data, restrict summary dimensions to recurring tags | High-cardinality summaries can duplicate much of the raw work. |

## Native BreakTest runs

Use the application's existing seven-table profile with `POST /profiles/create`. The following is the **settings portion** of that profile. These are the current application defaults. They are a starting point for a producer that can retain and reconcile its data.

```json
{
  "block_seconds": 10,
  "block_buffer_bytes": 536870912,
  "checkpoint_ms": 10000,
  "checkpoint_exposure_bytes": 536870912,
  "grace_ms": 2000,
  "producer_timeout_ms": 0
}
```

With `POST /runs/create`, the server accepts `block_seconds` and `producer_timeout_ms` but sets the buffer, checkpoint thresholds, alignment and grace itself. Use the profile API to tune these. The standalone TOML storage policy, dataset WAL and direct commit flags do not control native runs. See the [profile compiler](../src/engine/run_profile.rs) and [run creation code](../src/engine/live/service.rs).

| Profile setting | Default | Recommendation and trade-off |
| --- | --- | --- |
| `block_seconds` | 10 | Keep 10. Try 1 or 5 for smaller blocks if latency matters. 300 can delay processing and increase working memory. |
| `block_buffer_bytes` | 512 MiB | Keep with adequate RAM. Reduce for concurrent runs or constrained hosts. Smaller buffers can fragment blocks. Range 1 KiB–512 MiB. |
| `checkpoint_ms` | 10,000 | Keep with replay. Try 2,000–5,000 when a shorter potential loss window matters more than checkpoint overhead. Range 100–3,600,000. |
| `checkpoint_exposure_bytes` | 512 MiB | Estimated uncheckpointed bytes can trigger a checkpoint before the timer. Try 128 MiB if producer retention is limited. Range 1 KiB–512 MiB. |
| `grace_ms` | 2,000 | Time for lagging sources. Increase for high network jitter. Lower values can close seconds with missing sources sooner. Range 0–60,000. |
| `producer_timeout_ms` | 0, disabled | Leave off when a generator may reconnect. A value from 1,000 to 86,400,000 can permanently retire a stalled producer and record a gap. |

The shorter thresholds are proposed tuning points, not measured optima. These triggers cannot guarantee a maximum amount of loss. Monitor `oldest_uncheckpointed_ms`, `exposure_bytes`, `exposure_bound_exceeded`, `backlog_bytes`, `peak_block_buffer_bytes` and available RAM. A threshold is not a process memory cap.

### Native tags and advanced controls

These tag settings belong at the top level of the create request. See [run tags](run-tags.md#performance-controls) and the [ingest protocol](../ingest/README.md).

| Setting | Default | When to change |
| --- | --- | --- |
| `compact_request_columns` | omitted | Deprecated. Both boolean values write canonical BTC3 columns. See [migration and rollback](operations.md#changing-request-column-formats). |
| `run_tags` | empty | Put constant metadata here. Keep dynamic values such as scenario and endpoint on the request series. Avoid unique request IDs as indexed tags. |
| `tag_rollups` | false | Enable for repeated aligned histogram and percentile queries. Adds histogram construction and storage for occupied groups. |
| `tag_rollup_by` | full series when enabled | Select 1–16 frequently queried keys. Prefer a small set such as service and scenario. An uncovered filter or grouping requires raw timings. |
| `tag_rollup_us` | 1,000,000 | Choose one aligned interval from 1 to 3,600 whole seconds. A wider interval reduces summary count but limits eligible queries. |
| `max_tag_keys`, `max_tag_values` | 64 keys, 10,000 values per key | Keep admission limits. Investigate accidental high cardinality before raising them. |
| `max_tag_sets`, `max_tagged_series`, `max_tag_bytes` | 100,000 sets, 250,000 series, 16 MiB | Protect dictionary memory. Excess batches can receive HTTP 413. These and the preceding limits are overrides on `/runs/create` only. |

Use negotiated binary v2 for tagged batches. Reuse of tag sets is automatic. Native v1 and COPY remain options for compatible producers. Keep the default shared storage engine and aligned checkpoints. The lower-level run path also reads `finish_checkpoint_ms` (1,000, grouping finish barriers), `hard_age_ms` (60,000, exposure warning), `resume_grace_ms` (10,000, recovery grace before retiring unreconciled sources) and `max_backlog_bytes` (larger of twice the block buffer and half the admission budget). These are implementation controls outside the strict application profile. Avoid relying on them as portable profile options.

When the default backlog fills during an asynchronous checkpoint, a new native batch can wait briefly for publication. The server releases both writer locks between checks and schedules at most 225 ms of sleep per attempt. Lock acquisition and storage work can add time. An explicit `max_backlog_bytes` keeps immediate rejection. Acknowledged retries and barriers skip this wait. On HTTP 429, back off and retry the same batch with the same sequence. Monitor `backlog_429_total` and reduce the producer rate if rejections continue.

### Linux container memory

The server image sets `MALLOC_ARENA_MAX=8` to reduce glibc allocator contention with concurrent producers. This caps the number of arenas. It does not reserve eight copies of the heap or set a limit on RSS. To compare the previous setting, run the image with `-e MALLOC_ARENA_MAX=2`. Embedded applications choose their own allocator settings.

Measure peak RSS, container memory including file cache, and query latency together. In local four-CPU tests with 100 million requests, eight arenas improved sustained ingestion but could use more peak memory than a slower two-arena run. A 4 GiB container still reached its memory limit during ingestion and required retries. Leave headroom for other processes and check the workload under its actual container limits.

## Generic continuous datasets

For disposable or replayable telemetry use a dedicated dataset and a per-database override. The example is a section of a standalone server TOML file for a dataset named `loadtest`. The application still creates the schema.

```toml
[databases.loadtest]
durability = "buffered"
flush_interval = "5s"
flush_rows = 100000
flush_bytes = "32MiB"
```

This balances batching with a shorter age trigger. The timed UniFi runs used 60 s, 100,000 rows and 64 MiB with an explicit flush. The example above was tested for recovery, not tuned for maximum throughput. Confirm the active values under `effective_settings` on `POST /datasets/loadtest/status`. Each field resolves from the database override, then global `[storage]`, then the stored profile. Use `serve --config` for TOML. Direct server arguments and the embedded API do not load TOML. See [configuration](configuration.md).

| Setting | Default or range | Recommendation and trade-off |
| --- | --- | --- |
| `durability` / profile `durable_writes` | buffered / false | Buffered for reconstructable data. Sync / true for durable acknowledgements on continuous calendar datasets. |
| `flush_interval` or `flush_ms` | 100 ms–7 days | Trigger on oldest pending age. Shorter can mean more files or fragmented summary blocks. Profile alias `seal_interval_ms`. |
| `flush_rows` | 1–1,000,000 | Start at 100,000. Increase if write pressure dominates and RAM allows. |
| `flush_bytes` | 1 KiB–64 MiB | Start at 32 MiB. Wide rows can trigger this before row count. Profile alias `max_buffer_bytes`. |
| `partition` | UTC year or month | Year for short runs. Month for long histories and calendar management. |
| `max_file_bytes` | 1 GiB, 64 KiB–1 TiB | Keep unless rotation or operational file size matters. An indivisible block can exceed the target. |
| `max_block_rows` | 8,192, range 1–8,192 | Keep to amortize encoding and indexing. Smaller blocks can benefit narrow reads at the cost of more frames. |
| `align_rollups` | false | Consider for ordered buffered streams with automatic rollups. It can hold the last bucket and split a batch across commits. Incompatible with sync. Leave off for simple replay. |
| `tags` | none | Declare dimensions used for tag filters and grouping. Keep raw samples for repairs. |
| `aggregate_rollups`, `grouped_rollups` | none | Add only frequently read fields and intervals. Grouped levels add dimensions and state per occupied tuple. Use 1–8 increasing widths in ticks or microseconds and an optional origin, default zero. |
| `rollups`, `windows.json` | none | Use legacy nested summaries for their supported single text dimension, or derived windows for scheduled materialization. Omit for an ingestion baseline. |

The three flush thresholds are required at creation unless TOML supplies them. In that case the stored compatibility fallbacks for omitted values are 60 s, 50,000 rows and 8 MiB. The thresholds are background triggers. An explicit flush, pressure or shutdown may publish earlier, and a stalled disk may finish later. Storage layout and rollup declarations are creation-time choices. Never edit a stored profile in place.

### Dataset writer environment

Each name below begins with `BREAKTEST_DB_`. Set before starting the process. Leave all direct flags unset for buffered writes or WAL. The following switches are independent of native run tags.

| Suffix | Default | When to use or avoid |
| --- | --- | --- |
| `WAL_GROUP` | combine waiting writes | Unset shares a sync among already queued appends. Set 0 for individual files or 1 for an optional 250 µs gather window. See [rollback guidance](dataset-wal.md#concurrent-wal-publication). |
| `DIRECT_COMMIT` | off | Set 1 for durable final-block publication without per-batch WAL. Takes precedence over grouped WAL. Try with multiple senders or a tight I/O budget. |
| `DIRECT_SYNC` | serial | Try `parallel` for writes spanning several shards. Keep serial on a single busy disk unless measured faster. |
| `DIRECT_SMALL` | on | Keep small-batch encoding optimizations. Set 0 for comparison or troubleshooting. |
| `DIRECT_COALESCE_US` | 1,000 | Adaptive wait for overlapping small requests. Zero disables it. Higher values can save syncs at a latency cost. Capped at 2,000. |
| `DIRECT_GATHER_US` | 250 | Wait for outstanding large encoders. Zero disables. Capped at 2,000. |
| `DIRECT_DELTA` | off | Set 1 to reduce repeated large-catalog writes. Adds metadata frames and requires compatible readers. A small catalog may see little benefit. |
| `DIRECT_ROLLUPS` | off | Set 1 to consolidate grouped summaries across small publications. Faster grouped reads are possible. Defers work to flush or recovery. |
| `DIRECT_ACCUMULATE` | off | Set 1 with direct and consolidation for recurring series. Reduces flush work and often memory. High cardinality can force a return to chunk consolidation. Delta catalogs are optional. |
| `CONTINUOUS_WORKERS` | CPU count minus one, limited to 1–3 | Override from 1 through the smaller of 8 and available CPUs. Reduce if the load generator shares cores with the database. |
| `APPROXIMATE_DECIMAL` | off | Leave off for reconciled results. Set 1 only when approximate float64 decimal aggregates are acceptable. |

[Direct commit eligibility and downgrade rules](dataset-wal.md) apply. The 16,384-row direct consolidation limit, 65,536-row suffix, 1,024 chunks and 8 MiB state estimate are internal limits. There is no separate per-tag ingestion rate setting.

## Server, resource and access controls

| Setting | Default and use |
| --- | --- |
| `[server].listen`, `data_dir` | Required with TOML. Select the endpoint and a persistent local volume. Use a separate machine or reserve CPU for the generator when measuring the database. |
| `[server].memory_limit`, `BT_MEMORY_LIMIT_BYTES` | Optional admission limits. The smallest configured or detected container budget applies with 5% headroom. Use a container for a hard limit. Avoid forcing memory pressure during tests unless that is the scenario. |
| `[server].max_connections`, `BREAKTEST_DB_CONNECTION_BUFFER_BYTES` | Explicit count overrides a 64 MiB budget divided by 16 KiB, normally 4,096 slots with a minimum of 37. Reuse connections before raising limits. |
| `[server].shutdown_timeout_seconds`, `BT_SHUTDOWN_TIMEOUT_SECONDS` | 30 seconds, range 1–300. TOML wins. Allow longer than this for graceful process termination. |
| `BT_MIN_FREE_BYTES` | 64 MiB readiness threshold. Raise to reserve room for the largest expected flush and operational headroom. It does not reserve disk space. |
| `BREAKTEST_DB_ENCODE_THREADS` | Native encoder pool defaults to available CPUs capped at 8, fallback 2. Use a positive override to reduce contention with a colocated generator. |
| `BT_STORAGE_PROFILE`, `BT_STORAGE_PROFILE_LEGACY_BUDGETS` | Diagnostics disabled. The second switch with profiling forces historical buffering and alignment for experiments. Leave both unset for normal comparisons. |
| `BREAKTEST_DB_ROLE` | `main` selects read-only behavior. Keep the ingestion owner writable. |
| `BREAKTEST_DB_ADMIN_TOKEN`, `BREAKTEST_DB_DATASET_READ_TOKEN`, `BREAKTEST_DB_RUN_TAGS_READ_TOKEN`, `BREAKTEST_DB_RUN_TAGS_READ_IDS` | Administration and scoped readers. Keep admin credentials separate from per-source writer tokens. See [installation](install.md) and [tag reader access](run-tags.md). |
| `[ingestion.influxdb]` and per-database `ingestion.influxdb` | Enable the endpoint and each writer explicitly in TOML. `max_request_size` defaults to 8 MiB before and after gzip. Set `bucket` and `token_env` per writer. |
| `BREAKTEST_DB_INFLUX_BUCKET`, `BREAKTEST_DB_INFLUX_TOKEN`, `BREAKTEST_DB_INFLUX_ROUTES` | Alternative [Influx routing](influx-write.md) when TOML ingestion is absent. Use routes for per-point deduplication or projections. |

## Correcting results after loss

**A gap marker can identify uncertainty. It cannot infer missing latency values, failures or percentiles.** If the producer loses its only copy, preserve the measurements you have and mark affected intervals incomplete. Do not scale P95, P99 or error counts to fill the gap. A known expected count supports a coverage percentage only when you can identify distinct received samples from the same population.

### Native runs

The [checkpoint-aware writer](producer-replay.md) automates retention, prefix verification, ordered replay and final count checks for a surviving producer. Set `BT_DB_CHECKPOINT_REPLAY_BYTES` on each generator to a positive per-lane byte budget. It defaults to 0. Keep an independent record if the producer can also fail. Follow the manual recovery guidance below only when no live replay writer owns the lane.

1. Keep a producer-side manifest per source and sequence with sample counts, time bounds, a payload digest and the original payload or a replayable source. Retain the data until a verified checkpoint covers it and any gaps are reconciled. Record generator-side drops separately. This is a producer responsibility.
2. On uncertain delivery within an incarnation, retry the same sequence and identical body. A successful response may still be uncheckpointed. Do not advance the watermark past events that may still arrive.
3. On restart reconnect promptly through `/runs/{id}/hello` with a non-regressing `source_clock_us`. Check the new incarnation, `accepted_sequence`, `checkpoint_sequence` and the snapshot’s `resume_instruction`. Follow that instruction for unacknowledged batches. Never automatically resend acknowledged payloads. A sequence number counts batches and can include explicit retired gaps.
4. Compare the manifest against recovered raw data and `gaps`. A controlled backfill requires proof that the data is absent, a live eligible source, valid sequence order and timestamps permitted by the watermark. Corrections add missing data. They cannot overwrite accepted requests or reopen sealed or expired sources. For ambiguous overlaps, rebuild a separate run from the retained input. The legacy `/reconcile` operation cannot regenerate missing samples.
5. Finish each producer. Verify the checkpoint with `/runs/{id}/snapshot` or request an administrator checkpoint. Check `checkpoint_seq`, source status, `pending_records`, missing buckets, `gaps` and `unknown_coverage`. Follow [prepare-finalize and finalize](api.md#performance-runs). Check `run_complete` after sealing. A successful replay can restore every sample while the database still records uncertainty.

The [native recovery test](../tools/recovery_compat.py) killed a writer after two acknowledged 100-row batches with only the first checkpointed. It confirmed the second batch was missing, replayed it from the test producer, retried it without duplication and verified 200 rows. The sealed run still reported incomplete coverage. This is a controlled recovery test, not a guarantee that every external producer keeps a replay copy.

### Generic datasets

Use stable source and event IDs or a proven unique composite key. Store the identity in raw data without adding unique IDs to grouped summaries. Pause ingestion for the affected range, compare against retained input, append only proven missing samples, flush explicitly and verify raw identities, counts and recalculated aggregates after reopening. Plain appends can duplicate rows, including identical timestamps. An Influx retry cache is bounded and does not replace reconciliation.

For incorrect values, prefer rebuilding a fresh dataset when the original input is available. If an in-place repair is necessary, review the [selective delete preview and cascade repair](selective-delete.md), keep a backup and account for a separate corrected append. These operations are not a single atomic replacement. Keep raw samples until validation is complete.

In a [local and Linux Docker crash test](../tools/check_buffered_recovery.py), the writer flushed 12,288 generated rows, acknowledged 4,096 more in memory and was killed. On both hosts only the flushed prefix remained. Matching the retained input by the test’s unique time, device and port key and appending only missing rows restored exactly 16,384 samples and all 64 query groups after a second restart. This fixture has unique timestamps. Real requests can share a timestamp and need a stronger identity.
