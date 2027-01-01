# Checkpoint replay for bounded test runs

This report measures the original replay implementation with a separate synchronous checkpoint per lane. For the current implementation, see [shared finish checkpoints](finish-checkpoints.md).

A surviving producer restored all **327,680 request rows** on both platforms after the server lost its acknowledged tail. Killing the producer too left only **8,192** rows. The journal lives in the producer's memory. Keep an independent source when a full reconstruction must survive both processes failing.

## Forced crashes

The [harness](../tools/bench_checkpoint_replay.py) used a loopback proxy only for these trials. It checkpointed the first 8,192 rows, dropped a successful batch response and observed exactly one duplicate acknowledgement on retry. It waited for the producer to send its first finish barrier, then withheld that request and killed the database with SIGKILL. This placed another 319,488 acknowledged rows beyond the saved checkpoint. With replay on and one lane it killed the server a second time during recovery. The proxy also dropped the first successful finish response.

| Mode | Lanes | DB kills | Rows on disk after recovery | Missing | Duplicate rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Current | 1, 4 | 1 | 8,192 | 319,488 | 0 |
| Candidate, off | 1, 4 | 1 | 8,192 | 319,488 | 0 |
| Candidate, 64 MiB | 1 | 2 | 327,680 | 0 | 0 |
| Candidate, 64 MiB | 4 | 1 | 327,680 | 0 | 0 |
| Candidate, producer also killed | 1 | 1 | 8,192 | 319,488 | 0 |

macOS and Linux returned identical counts. Every surviving replay-enabled writer also required the database’s verified request count to match all 327,680 generated requests. Attempts to resend a frame can exceed the number of unique rows restored when a restart interrupts recovery. For each surviving producer a fresh reader checked the sealed raw request ordinals, timestamps and elapsed times, including duplicate detection. In the last case a replacement producer refused to reuse an already populated source without a journal. The raw prefix and sequence were unchanged. All crash cases retained an explicit coverage gap and `run_complete=false`. A successful replay can prove the producer's submitted rows while the database still records uncertainty about the interrupted run. These process kills do not simulate disk or VM power loss.

## Throughput through the final checkpoint

Five rounds per configuration on 26 December 2026, with rotating order, isolated storage and 3,276,800 synthetic requests per round. Each row has a unique ordinal in request size, one of 32 sampler names and a deterministic duration from 1 to 101 ms. Timestamps advance by 1 ms every 200 rows. These repetitive values compress well, so varied traffic or large diagnostics can fill the same journal sooner. The real Rust producer generated native compressed HTTP batches with one worker and either one or four active payload lanes. This tests bounded run ingestion. The continuous UniFi dataset endpoint has a different protocol.

**Current** used DB `7dfc38f` and producer `b090db9f`. **Off** used both candidate builds with `BT_DB_CHECKPOINT_REPLAY_BYTES=0`. Other rows show the configured budget per lane. The timer covered process launch, negotiation, row generation, encoding, delivery, finish and checkpoint publication. Current and Off needed an explicit checkpoint after finish. Replay finish waited for publication. Both paths called the same database checkpoint method. The `compact` parameter for an explicit checkpoint reduces only the JSON response size. Sealing and queries ran outside the timer. Every round required exact checkpoint sequences, a complete run, no retries, 3,276,800 stored requests, elapsed sum 167,115,546 ms and ordinal sum 5,368,710,758,400.

Medians follow. Range covers the five rates in millions of rows/s. Delta compares each median to Current on that platform and lane count. Finish is the estimated final barrier cost in ms including any explicit checkpoint. The harness timestamped the producer’s existing finish and acknowledgement diagnostics on stderr for each lane. Pipe buffering and scheduling limit the accuracy of this breakdown. The primary throughput uses a separate end-to-end wall timer. CPU is seconds. Memory, writes, stored size and journal are MiB. Journal sums lane peak charges. Extra counts checkpoints requested because the journal filled.

| Server | Lanes | Mode | M rows/s | Range | Delta | Finish | Writer CPU | DB CPU | Writer peak | DB peak | Written | Stored | Journal | Extra |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| macOS | 1 | Current | 10.02 | 9.81–10.27 | +0.0% | 45.4 | 0.208 | 0.417 | 134 | 134 | 7.71 | 7.72 | 0.00 | 0 |
| macOS | 1 | Off | 10.09 | 9.59–10.38 | +0.7% | 42.1 | 0.206 | 0.415 | 135 | 140 | 7.71 | 7.72 | 0.00 | 0 |
| macOS | 1 | 64 MiB | 9.58 | 8.84–9.84 | -4.4% | 38.3 | 0.225 | 0.424 | 140 | 143 | 7.73 | 7.73 | 9.16 | 0 |
| macOS | 1 | 1 MiB | 6.05 | 5.69–6.25 | -39.7% | 27.6 | 0.224 | 0.406 | 137 | 54 | 7.84 | 7.69 | 0.93 | 9 |
| macOS | 4 | Current | 14.47 | 14.07–14.88 | +0.0% | 51.7 | 0.213 | 0.438 | 143 | 168 | 7.78 | 7.78 | 0.00 | 0 |
| macOS | 4 | Off | 14.08 | 13.60–14.72 | -2.7% | 55.1 | 0.219 | 0.442 | 143 | 161 | 7.79 | 7.78 | 0.00 | 0 |
| macOS | 4 | 64 MiB | 11.49 | 10.63–12.16 | -20.6% | 109.2 | 0.232 | 0.444 | 150 | 161 | 7.82 | 7.78 | 9.16 | 0 |
| macOS | 4 | 1 MiB | 9.89 | 9.24–10.91 | -31.7% | 76.2 | 0.230 | 0.430 | 148 | 95 | 7.92 | 7.82 | 2.89 | 9 |
| Linux | 1 | Current | 8.54 | 7.84–9.07 | +0.0% | 54.2 | 0.209 | 0.570 | 135 | 171 | 7.71 | 7.72 | 0.00 | 0 |
| Linux | 1 | Off | 8.42 | 8.12–9.16 | -1.5% | 45.7 | 0.208 | 0.574 | 135 | 163 | 7.71 | 7.71 | 0.00 | 0 |
| Linux | 1 | 64 MiB | 8.11 | 7.74–8.85 | -5.0% | 60.4 | 0.223 | 0.564 | 141 | 160 | 7.72 | 7.71 | 9.16 | 0 |
| Linux | 1 | 1 MiB | 7.11 | 6.83–7.24 | -16.8% | 12.9 | 0.231 | 0.482 | 137 | 75 | 7.79 | 7.68 | 0.93 | 9 |
| Linux | 4 | Current | 14.27 | 12.47–14.39 | +0.0% | 49.8 | 0.214 | 0.606 | 144 | 220 | 7.79 | 7.79 | 0.00 | 0 |
| Linux | 4 | Off | 14.36 | 12.68–14.75 | +0.6% | 51.7 | 0.213 | 0.611 | 143 | 212 | 7.79 | 7.78 | 0.00 | 0 |
| Linux | 4 | 64 MiB | 14.31 | 12.93–15.23 | +0.3% | 48.5 | 0.232 | 0.592 | 151 | 214 | 7.82 | 7.78 | 9.16 | 0 |
| Linux | 4 | 1 MiB | 13.06 | 12.90–13.59 | -8.5% | 17.6 | 0.228 | 0.557 | 147 | 129 | 7.91 | 7.83 | 2.86 | 8 |

Replay waits for each lane’s final acknowledgement in sequence. Finishing four lanes can cost several synchronous publications. On macOS the median four-lane finish cost was 51.7 ms for Current and 109.2 ms with 64 MiB replay. On Linux the median four-lane finish cost was 49.8 ms for Current and 48.5 ms with 64 MiB replay. The 64 MiB setting left enough space to avoid pressure checkpoints in every trial. A 1 MiB window forced publication during ingestion. Size the budget for peak encoded traffic per lane across a checkpoint interval, leaving room for metadata and large frames. A single frame larger than the configured budget fails the run. The measured rates include a short run's finish costs. Long tests, more varied samples, different devices and concurrent clients can change the result.

The producer ran on an Apple M4 Pro with macOS 27.3 and Rust 1.98.1 in all trials. The DB ran locally or in a Linux ARM64 container on Docker Desktop Engine 29.10.1 with four CPUs, 4 GiB, swap disabled, a fresh Linux volume and Rust 1.100.1 Bookworm. Native server peak is the process footprint. Linux counters include the container cgroup and small measurement commands. File lengths were summed after sealing. Kernel I/O counters can lag and can include cache effects. [Per-trial counters and crash observations](producer-replay-bench.json) include the producer's own finish clock, which omits the explicit legacy checkpoint.

## Larger four-lane runs

To check the effect of finish time, we increased each run to 13,107,200 requests, using three rotating rounds per configuration and the same verification. All 18 trials passed without retries. The table shows medians in millions of rows per second.

| Server | Current | Off | 64 MiB per lane | Replay vs current | Finish, current → replay |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS | 19.21 | 19.28 | 17.55 | −8.7% | 54.5 → 115.4 ms |
| Linux Docker | 18.91 | 18.78 | 18.17 | −3.9% | 47.9 → 57.3 ms |

On macOS the extra finish time stayed near 60 ms while the throughput penalty fell from 20.6% to 8.7%. The Linux ranges overlap. These short trials include the producer and final publication. They cannot establish sustained throughput during an outage.

## Compatibility and recovery checks

The replay-disabled producer passed the engine's tagged and untagged HTTP round trips against DB revisions `15d0c4d` (initial native V2) and `7dfc38f`. The replay-enabled producer passed those tests against the candidate. A separate local smoke test substituted `Writer::start_for_run` with backdated samples for native negotiation to exercise multipart COPY over HTTP. Its one-lane replay restored all 327,680 rows across two server kills. These checks are separate from the native timing tables.

Run `cargo test --locked --test checkpoint_replay` for the embedded regression tests. One exits a child process with an acknowledged, uncheckpointed batch after an aligned watermark and a synchronous checkpoint barrier. The parent checks the restored sequence, prefix, count and watermark before retrying the missing frame twice. The second test covers receipt eviction and mixed-mode rejection on reopen.

## Reproduction

Build both DB revisions in release mode and build the Linux images with `tools/Dockerfile.bench`. In each corresponding BreakTest checkout build `cargo build --locked --release -p bt-writer-db --example checkpoint_replay`. For the earlier producer, copy the candidate example and omit its output fields referencing `totals.replay*`, `totals.reconciliations` and `totals.verified_request_rows`. Preserve the workspace's sibling DB dependency path. From the candidate DB directory run the following with paths to those executables and image tags.

```sh
python3 tools/bench_checkpoint_replay.py "$DB" "$WRITER" --baseline "$OLD_DB" "$OLD_WRITER" \
  --rows 3276800 --rounds 5 --pressure-bytes 1048576
python3 tools/bench_checkpoint_replay.py "$IMAGE" "$WRITER" --baseline "$OLD_IMAGE" "$OLD_WRITER" \
  --runtime docker --rows 3276800 --rounds 5 --pressure-bytes 1048576
```

For the larger trials replace the row, round and pressure flags with `--rows 13107200 --rounds 3 --lanes 4 --skip-crashes`. Use `--rounds 0` for crash checks alone and `--skip-crashes` for timing alone. Crash checks use a fixed historical end time to keep the checkpoint boundary deterministic. Timed runs use the normal live writer without a proxy. The kill tests exercise restart recovery with controlled event times. They do not measure interruption of a live wall-clock watermark.
