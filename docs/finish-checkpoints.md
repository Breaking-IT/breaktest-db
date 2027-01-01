# Sharing one checkpoint at the end of a run

**Four replay lanes confirmed their finish with one checkpoint on both platforms.** In the 3.28 million row test on macOS, the median time spent finishing fell from 118 to 59 ms. Throughput rose from 11.07 to 13.55 million rows/s. With four times the data, the gain was 7.1%. Linux Docker showed little change. Its four-lane throughput moved by −2.0% on the shorter test and +2.3% on the longer one, with overlapping trial ranges.

Use [checkpoint replay](producer-replay.md) when the producer can stay alive across a DB failure. The writer automatically shares the finish checkpoint when all lanes advertise support. On four lanes this takes seven HTTP requests instead of four. These loopback tests show the benefit when synchronization is expensive. A slower network could change that trade-off. A single lane follows the original synchronous path.

## What reached disk

The [harness](../tools/bench_checkpoint_replay.py) observed the checkpoint generation before and after each HTTP finish on a separate, untimed fixture of 327,680 rows. Both the local and Docker runs started at generation 0 and produced identical results.

| Protocol | Generation after each finish request | Publications |
| --- | --- | ---: |
| Previous replay | 1, 2, 3, 4 | 4 |
| Shared checkpoint | 0, 0, 0, 1, 1, 1, 1 | 1 |

The first three deferred acknowledgements left the checkpoint unchanged. The fourth request published all four lanes. Each earlier lane then independently confirmed its receipt and row count. The writer reported success only after those checks.

### Forced crashes

Both platforms passed the same 11 fault trials. The proxy dropped an accepted batch response and observed a duplicate acknowledgement on retry. It then forced the indicated SIGKILL and, for surviving writers, withheld a finish response to test an ambiguous acknowledgement. For the one-lane replay tests, it killed the DB again after the first frame was replayed.

| Fault | Lanes | Protocol | Rows recovered | Lost | Duplicates | Complete |
| --- | --- | --- | ---: | ---: | ---: | --- |
| Before finish | 1, 4 | Both builds, replay off | 8,192 | 319,488 | 0 | No |
| Before finish | 1, 4 | Both builds, replay on | 327,680 | 0 | 0 | No |
| Producer and DB killed | 1 | Shared build, replay on | 8,192 | 319,488 | 0 | No |
| First deferred response forwarded | 4 | Shared checkpoint | 327,680 | 0 | 0 | No |
| Published, final synchronous response lost | 4 | Shared checkpoint | 327,680 | 0 | 0 | Yes |

At the first deferred acknowledgement, one lane appeared finished in memory. All four reopened unfinished. Only the 8,192-row prefix survived on disk, and the producer restored the missing 319,488 rows. Once the shared checkpoint had been published, all lanes reopened finished and the producer resent **zero** data batches. A freshly started reader verified every sealed ordinal, timestamp and duration. Losing the producer too destroyed its journal. The replacement correctly refused to resume a nonempty source, leaving the original durable prefix intact.

A restart with unfinished sources retained a coverage gap even when the producer restored every request. These are process crashes with a fixed historical end time to avoid a coincident aligned checkpoint. They do not simulate power loss.

### Upgrade order

Separate four-lane crash checks on macOS paired the previous producer with the new database and the new producer with the previous database. Both restored all 327,680 requests with replay enabled. With replay disabled, both retained just the 8,192-row checkpoint. These checks used the same proxy with each mixed pair and are outside the paired benchmark totals. The shared finish optimization takes effect after both sides have been upgraded.

## Timings

The previous builds were DB `34708d0` and BreakTest `34056bed`. The candidate used both updated components. Each comparison kept the producer's per-lane `BT_DB_CHECKPOINT_REPLAY_BYTES` budget identical. Off means zero. The [earlier replay report](producer-replay-bench.md) used a different baseline.

Rates are medians in millions of rows/s with the full five-trial range in parentheses. Arrows run from previous to candidate. Finish is the estimated wall time in ms across all lane barriers and any explicit checkpoint. Publications count generation changes from run creation through finish, including any automatic checkpoints. Pressure counts producer requests for a checkpoint when its replay journal filled. One publication can satisfy requests from several lanes.

| DB | M rows | Lanes | Budget | Previous rate | Candidate rate | Change | Finish ms | Publications | Pressure |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 3.28 | 1 | 64 MiB | 9.23 (8.93–9.51) | 9.20 (7.78–9.69) | -0.3% | 45.5 → 57.0 | 1 → 1 | 0 → 0 |
| macOS | 3.28 | 1 | off | 9.85 (8.93–10.08) | 9.85 (9.38–10.05) | +0.0% | 45.6 → 45.8 | 1 → 1 | 0 → 0 |
| macOS | 3.28 | 4 | 64 MiB | 11.07 (10.37–11.95) | 13.55 (11.97–14.62) | +22.3% | 118.2 → 59.1 | 4 → 1 | 0 → 0 |
| macOS | 3.28 | 4 | off | 14.47 (12.86–15.47) | 14.16 (12.31–15.13) | -2.1% | 55.0 → 56.5 | 1 → 1 | 0 → 0 |
| macOS | 3.28 | 4 | 1 MiB | 9.37 (7.88–10.23) | 12.23 (11.73–12.36) | +30.6% | 100.1 → 24.9 | 7 → 4 | 9 → 9 |
| macOS | 13.11 | 4 | 64 MiB | 17.49 (17.03–17.78) | 18.73 (18.49–18.92) | +7.1% | 118.8 → 54.7 | 5 → 2 | 0 → 0 |
| Linux | 3.28 | 1 | 64 MiB | 8.44 (8.24–8.97) | 8.44 (8.15–8.73) | +0.0% | 44.3 → 42.0 | 1 → 1 | 0 → 0 |
| Linux | 3.28 | 1 | off | 9.11 (8.60–9.43) | 8.86 (8.65–9.52) | -2.7% | 43.9 → 44.1 | 1 → 1 | 0 → 0 |
| Linux | 3.28 | 4 | 64 MiB | 14.80 (13.45–15.10) | 14.51 (11.88–15.34) | -2.0% | 50.1 → 48.9 | 4 → 1 | 0 → 0 |
| Linux | 3.28 | 4 | off | 14.17 (13.61–15.14) | 14.30 (13.80–15.32) | +0.9% | 59.1 → 49.8 | 1 → 1 | 0 → 0 |
| Linux | 3.28 | 4 | 1 MiB | 13.04 (12.49–14.89) | 13.40 (12.67–14.73) | +2.8% | 13.7 → 9.4 | 7 → 4 | 9 → 9 |
| Linux | 13.11 | 4 | 64 MiB | 18.09 (17.35–19.03) | 18.50 (18.01–18.96) | +2.3% | 66.5 → 62.6 | 5 → 2 | 0 → 0 |

The 64 MiB budget avoided pressure requests in every round. A 1 MiB budget forced checkpoints during ingestion, even after the finish optimization. Size the journal for peak encoded traffic across a checkpoint interval and leave room for large frames and metadata. The configured limit is per lane.

## Resource use

CPU is seconds. Peaks, DB writes and logical storage after sealing are MiB. macOS reports DB process footprint and Linux reports container cgroup memory. The producer peak is RSS. Kernel I/O counters can lag and can reflect caching. Linux samples include small measurement commands.

| DB | M rows | Lanes | Budget | Writer CPU | DB CPU | Writer peak | DB peak | Written | Stored |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 3.28 | 1 | 64 MiB | 0.226 → 0.227 | 0.421 → 0.429 | 140 → 140 | 143 → 142 | 7.72 → 7.73 | 7.72 → 7.72 |
| macOS | 3.28 | 1 | off | 0.210 → 0.209 | 0.418 → 0.417 | 135 → 134 | 146 → 143 | 7.71 → 7.71 | 7.72 → 7.72 |
| macOS | 3.28 | 4 | 64 MiB | 0.234 → 0.239 | 0.448 → 0.450 | 151 → 150 | 176 → 179 | 7.83 → 7.79 | 7.79 → 7.79 |
| macOS | 3.28 | 4 | off | 0.214 → 0.222 | 0.452 → 0.441 | 144 → 143 | 178 → 178 | 7.79 → 7.79 | 7.79 → 7.79 |
| macOS | 3.28 | 4 | 1 MiB | 0.232 → 0.232 | 0.441 → 0.424 | 147 → 147 | 99 → 98 | 7.92 → 7.88 | 7.82 → 7.82 |
| macOS | 13.11 | 4 | 64 MiB | 0.897 → 0.909 | 1.737 → 1.748 | 324 → 323 | 208 → 220 | 31.21 → 31.14 | 31.10 → 31.11 |
| Linux | 3.28 | 1 | 64 MiB | 0.221 → 0.221 | 0.548 → 0.560 | 140 → 140 | 167 → 173 | 7.73 → 7.72 | 7.72 → 7.72 |
| Linux | 3.28 | 1 | off | 0.203 → 0.202 | 0.543 → 0.565 | 134 → 135 | 169 → 167 | 7.71 → 7.71 | 7.72 → 7.72 |
| Linux | 3.28 | 4 | 64 MiB | 0.224 → 0.228 | 0.574 → 0.606 | 151 → 150 | 209 → 213 | 7.82 → 7.79 | 7.79 → 7.79 |
| Linux | 3.28 | 4 | off | 0.209 → 0.209 | 0.586 → 0.583 | 143 → 142 | 215 → 215 | 7.78 → 7.78 | 7.78 → 7.78 |
| Linux | 3.28 | 4 | 1 MiB | 0.224 → 0.225 | 0.564 → 0.547 | 146 → 146 | 128 → 127 | 7.89 → 7.86 | 7.82 → 7.82 |
| Linux | 13.11 | 4 | 64 MiB | 0.926 → 0.912 | 2.295 → 2.292 | 328 → 330 | 321 → 311 | 31.24 → 31.14 | 31.13 → 31.12 |

## Method and reproduction

On 26 December 2026 the native producer ran on an Apple M4 Pro with macOS 27.3 and Rust 1.98.1. The DB ran either locally or in a Linux ARM64 Docker Desktop container with Engine 29.10.1, Rust 1.100.1 Bookworm, four CPUs, 4 GiB, swap disabled and a disposable Linux volume. Timed runs connected directly over HTTP. Only the generation probes and fault trials used the loopback proxy.

Within each paired round both builds used the same starting timestamp and synthetic requests from the Rust `checkpoint_replay` example. The example uses one worker, compressed native batches, 32 sampler names, an ordinal in request size and durations cycling from 1 to 101 ms. Timestamps advance by 1 ms every 200 rows. These repetitive samples compress well. The benchmark targets bounded test runs. The continuous UniFi dataset uses a separate ingestion protocol.

The harness alternated build order across five rounds. Wall time includes process launch, negotiation, generation, encoding, delivery, finish and checkpoint publication. Replay waited for durable finish acknowledgements. With replay off, an explicit admin checkpoint followed finish. The timer excluded final sealing and query checks. Finish estimates use timestamps of existing shutdown diagnostics and can include pipe and scheduling delays. For the shared finish the first interval includes the three deferred exchanges. The overall rate uses an independent wall timer.

All 120 timed runs verified exact row counts, ordinal and elapsed sums, complete coverage, zero retries and checkpoint sequences matching accepted sequences. Replay-enabled producers independently verified DB request counts. The [individual measurements](finish-checkpoints.json) contain 589,824,000 timed requests across the 120 trials, plus 22 fault trials and four generation probes.

Build each DB with `cargo build --locked --release --bin breaktest-db` and its Linux image with `tools/Dockerfile.bench`. In each corresponding BreakTest checkout build `cargo build --locked --release -p bt-writer-db --example checkpoint_replay`. Supply the two native server paths, two image names and two writer executable paths in the shell variables below. Run from the candidate DB directory.

```bash
for runtime in native docker; do
  server="$DB"
  previous="$OLD_DB"
  if [[ "$runtime" == docker ]]; then
    server="$IMAGE"
    previous="$OLD_IMAGE"
  fi
  bench=(python3 tools/bench_checkpoint_replay.py "$server" "$WRITER"
         --baseline "$previous" "$OLD_WRITER" --baseline-replay --runtime "$runtime")
  "${bench[@]}" --rounds 0 --finish-crashes
  "${bench[@]}" --rounds 5 --lanes 1 --rows 3276800 --skip-crashes
  "${bench[@]}" --rounds 5 --lanes 4 --rows 3276800 --pressure-bytes 1048576 --skip-crashes
  "${bench[@]}" --rounds 5 --lanes 4 --rows 13107200 --replay-only --skip-crashes
done
```
