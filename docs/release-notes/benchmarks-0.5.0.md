# Reproducing the 0.5.0 measurements

The [release notes](0.5.0.md) compare `v0.4.0` (`f5695a0`) with `f6f7185` on an Apple M4 Pro running macOS with Rust 1.98.1. Both servers ran natively over loopback HTTP in fresh temporary stores. The [observations](observations-0.5.0.json) retain the per-trial measurements. Percentages compare medians of each build, calculated before rounding. The small number of trials, especially at 100 million rows, limits precision.

## Build and run

From the 0.5.0 checkout, with C++17 and Zstandard development files available, use an empty temporary directory for the baseline and benchmark inputs.

```bash
d=$(mktemp -d)
git worktree add --detach "$d/old" v0.4.0
(cd "$d/old" && cargo build --locked --release --bin breaktest-db)
cargo build --locked --release --bin breaktest-db --example schema_bench
cp "$d/old/target/release/breaktest-db" "$d/old/server"
cp target/release/breaktest-db "$d/server"
cp target/release/examples/schema_bench "$d/embedded"
python3 tools/benchmark_profile.py > "$d/profile.json"
BT_BENCH_BLOCK_SECONDS=10 python3 tools/parallel_run_bench.py \
    "$d/old" "$d" "$d/profile.json" --workers 4 --seconds 100 --pairs 24

for order in '' '--baseline-last' ''; do
    python3 tools/bench_run_tags.py "$d/server" --baseline "$d/old/server" \
        --seconds 200 --cases untagged --compact $order
done

c++ -std=c++17 -O3 -DBT_COLUMNS_ZSTD -fPIC -shared tools/request_fixture.cpp \
    -I/opt/homebrew/include -L/opt/homebrew/lib -lzstd -o "$d/fixture.so"
python3 tools/bench_dataset_writes.py "$d/fixture.so" "$d/old/server" "$d/server" \
    --formats json --modes buffered wal --rows 4000000 --rounds 3 --reads 3
python3 tools/bench_dataset_writes.py "$d/fixture.so" "$d/old/server" "$d/server" \
    --formats json --modes wal --rows 100000000 --rounds 1 --reads 1
git worktree remove "$d/old"
```

## Reading the results

- **Four-producer COPY** uses 100 simulated seconds of 1,500 requests per producer per second, sent as fast as possible. Each pair reverses execution order relative to the preceding pair. The benchmark checks the total and the digest of the same two-second aggregate after sealing. Live p95 is calculated per trial, then summarized by its median across trials.
- **Native v1** uses one producer and 200 batches of 50,000 requests. The timer sums HTTP POST durations and excludes frame generation and sealing. These are checkpointed runs. Dashboard reads cover 60 seconds. The candidate uses compact request columns.
- **Continuous datasets** use four writers and the same JSON input on both builds. A single raw query groups the full interval by sampler without rollups. Each trial discards the first read and reports the median of the remaining reads. The 100-million-row run measures one warm read per build. Throughput includes the final flush. Buffered and WAL runs have different acknowledgement guarantees.
