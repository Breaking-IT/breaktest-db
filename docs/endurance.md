# Endurance runs

Both the service and embedded database maintain native run indexes as checkpoints arrive. No operator action is required. Keep sending watermarks from each producer. For a day-long overview, request 120-second buckets (720 chart points) and switch to seconds when zooming in.

```json
{
  "table": "requests_aggregated_1s",
  "start_us": 0,
  "end_us": 86400000000,
  "metrics_bucket_us": 120000000,
  "correct_connect": true
}
```

## During the run

- The writer retains the latest two full recovery snapshots. After the successor is durable, the next publication replaces the older snapshot with a checksummed inventory of blocks, file extents, dictionaries and summary updates. Atomic replacement keeps the same inventory readable across a crash.
- An in-memory directory groups the persisted block time bounds into at most 8,192 ranges. When a stream outgrows the detailed block index, the reader checks only overlapping groups of checkpoints. The directory includes late writes and rebuilds on open.
- The most recent 64 closed seconds stay individually addressable. Older incomplete seconds share ranges of missing producers and revision numbers. Late arrivals split the affected range. A producer watermark releases its completed portion. Update the writer before resuming a live run with compressed missing-source ranges. Older writers cannot resume that checkpoint shape.
- Complete minutes store exact request counts and mergeable decimal states for response and connect means. The reader also builds 10-minute and hourly states, retaining 4,096 entries per resolution. Clipped edges, gaps and interrupted minutes use the canonical seconds. Detailed samples and histogram counts remain available for spikes and percentile queries.
- For new runs, aligned transaction charts can use an independent minute index when the 32 MiB seconds index fills. Each checkpoint stores only changed minute keys. If the minute index exceeds its 8 MiB accounting budget or a writer omitted required updates, queries fall back to finer data.

Sealing still verifies and packages the inventories, computes final statistics and peaks, and publishes the bundle. Already rotated frames are copied as compressed bytes. The latest checkpoint carries the full recovery state and schemas. Existing sealed results keep their previous read path. The offline compact command is available for historical runs.

Storage still grows with unique samples, blocks, dictionary keys and checkpoint count. There is no automatic raw-data expiry. Each index has its own budget. Total process memory and disk usage depend on the workload.

## Simulated 24-hour comparison

Release binaries ran sequentially on an Apple M4 Pro with macOS arm64 and Rust 1.98.1. Each received the same 8,640,000 requests and 172,800 transactions over loopback HTTP. Two producers each submitted 50 requests and one transaction per simulated second, in minute batches. There were four request labels, 1% failed requests, and a one-second latency spike every ten minutes. Each run used 300-second blocks and an explicit checkpoint every simulated minute.

| Measurement | main 7225146 | PR #10 ea5f973 | Rolling checkpoints |
| --- | ---: | ---: | ---: |
| Live request chart at 1 h | 11.4 ms | 12.1 ms | 0.66 ms |
| At 6 h | 55.0 ms | 43.8 ms | 2.01 ms |
| At 12 h | 96.7 ms | 88.6 ms | 2.06 ms |
| At 24 h | 182.6 ms | 184.8 ms | 3.25 ms |
| Slowest of four concurrent chart reads at 24 h | 388.1 ms | 321.6 ms | 3.96 ms |
| Live transaction chart at 24 h | 68.7 ms | 68.0 ms | 1.00 ms |
| Five-minute zoom at 1 s resolution | 2.08 ms | 1.92 ms | 1.02 ms |
| Five-minute exact histogram | 1.15 ms | 1.14 ms | 1.29 ms |
| Live checkpoint files | 7.14 MB | 7.14 MB | 1.14 MB |
| All live data files | 14.10 MB | 14.10 MB | 8.11 MB |
| RSS sampled after hour-24 reads | 891 MiB | 918 MiB | 51 MiB |
| Finalize after both producers finish | 1,427 ms | 1,337 ms | 632 ms |
| Sealed data files | 14.25 MB | 7.98 MB | 8.13 MB |
| First summary bounds in a fresh process | 406 ms | 161 ms | 71 ms |
| Next full saved request chart | 145 ms | 158 ms | 2.09 ms |
| Ingest and checkpoint calls combined | 33.0 s | 30.2 s | 38.0 s |
| Child CPU time | 12.6 s | 11.7 s | 10.4 s |
| Elapsed simulation time | 39.3 s | 35.8 s | 42.3 s |

The chart, zoom, transaction and histogram rows had identical SHA-256 digests on all three builds at all four observation points. Each saved chart matched the live result. The harness also checks totals, errors, and all 100 high-latency samples in the final second of each zoom.

The accelerated write loop took 15% longer than main. Rotation adds a durable file replacement per checkpoint. The sealed result was 1.9% larger than PR #10. File sizes are logical bytes in the data directory. This highly repetitive workload compresses well.

Each cell represents one run per revision. Reads were sampled between writes. The four readers ran concurrently with each other. RSS is a point sample. Restarting the process leaves the OS file cache warm. These measurements cover the DB API, exclude browser rendering and network latency to the cloud, and cannot establish behavior over 24 hours of wall time.

## Forced restart with 10-second blocks

A separate run used the default 10-second blocks and the same input. It matched all 16 row digests above. The live chart at 24 hours took 2.27 ms. The harness killed the disposable DB process after the checkpoint. The first chart read on the restarted writer took 590 ms including recovery. Both charts matched and the receiver correctly reported a restart gap. Finalization took 2.41 s, sealed size was 36.22 MB and the next fresh process opened the saved summary in 173 ms. This stress check ran alongside local tests and changed the block size, so use the table above for the version comparison.

## Reproduce

Use Python 3.14 on macOS or Linux with assertions enabled. Keep the candidate checkout for the harness. Build each revision with `cargo build --locked --release` and save the three executables separately.

```sh
python3 tools/endurance_24h.py /path/to/main main.json
python3 tools/endurance_24h.py /path/to/pr10 pr10.json --compare main.json
python3 tools/endurance_24h.py /path/to/candidate candidate.json --compare main.json
python3 tools/endurance_24h.py /path/to/candidate crash.json --block-seconds 10 --restart --compare main.json
```

The optional restart case kills the harness's temporary server after the last live checkpoint, checks both charts on recovery and verifies that the interrupted run reports a coverage gap.

## Losing one of four producers after one hour

A simulated 24-hour run started with four independently authenticated producers
at 50 requests and one transaction per second each. At second 3,600 the fourth
producer stopped sending everything, including its finish barrier. The other
three continued during the timeout and through hour 24. Throughput fell from
200 to 150 requests/s. The run retained 13,140,000 requests, 86,400 errors and
262,800 transactions.

The two local release binaries ran sequentially with 10-second storage blocks,
one batch per producer per simulated minute and an explicit checkpoint after each
minute. The accelerated test used a 20 ms grace period for closing seconds and
a 3 s receiver timeout for retirement. The harness slowed four batch intervals
to 900 ms each at the failure so that the timer observed continued activity.
The previous PR head needed an explicit incomplete finalize. With retirement
enabled the ordinary finalize call succeeded after the other three producers
finished. Both results were incomplete. The updated database retained one
`producer_timeout` gap beginning at second 3,600 after sealing and reopening.

| Database measurement | Before (273b471) | Retirement (b2e4b8a) |
| --- | ---: | ---: |
| Full live request chart at 1 h | 1.64 ms | 1.70 ms |
| Full live request chart at 6 h | 142.20 ms | 5.33 ms |
| Full live request chart at 12 h | 274.97 ms | 2.19 ms |
| Full live request chart at 24 h | 569.19 ms | 7.56 ms |
| Slowest of four concurrent reads at 24 h | 1760.17 ms | 6.73 ms |
| RSS sampled after hour-24 reads | 954.72 MiB | 39.33 MiB |
| Live data files | 36.89 MB | 37.25 MB |
| Ingest and checkpoint calls | 36.45 s | 65.70 s |
| Child CPU time | 30.74 s | 21.89 s |
| Finalize | 2471.87 ms | 2790.23 ms |
| Sealed data files | 36.91 MB | 37.29 MB |
| First summary bounds after reopening | 136.98 ms | 197.72 ms |
| Next full saved request chart | 509.35 ms | 3.13 ms |

The full live chart at 24 hours was 75.3× faster. Minute summaries resume
for the remaining producers. Minutes closed while waiting for the lost producer
still use the underlying seconds. All 16 result digests matched across the two
builds for the overview, zoom, transaction chart and histogram. The saved
request and transaction charts also matched their live results.

These are single observations from accelerated loopback traffic on an Apple
M4 Pro. Reads ran between writes. RSS is a point sample. The test simulates
a silent producer at the DB boundary and excludes Cloud scheduling, browser
rendering and the effects of running for a day in real time.

Use the [application profile](https://github.com/Breaking-IT/breaktest/blob/3db4168d/crates/bt-writer-db/src/run-profile.json)
with Python 3.14 and the harness from b2e4b8a.

```sh
python3 tools/endurance_24h.py /path/to/273b471 before.json --block-seconds 10 --crash-profile run-profile.json
python3 tools/endurance_24h.py /path/to/b2e4b8a after.json --block-seconds 10 --crash-profile run-profile.json --retirement --compare before.json
```

See [producer retirement](operations.md#retiring-an-unresponsive-producer)
for the opt-in setting and heartbeat contract.
