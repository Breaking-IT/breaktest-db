# Historical storage experiments

These modules preserve development benchmarks; they are not supported deployment modes.

- `codec_lab.rs` / `codecs.rs`: original compression and JSON aggregation experiment.
- `checkpoint/`: earlier checkpoint/network experiment (historically `v2`).
- `series.rs`, `jmeter.rs`, `summary.rs`: offline series/Parquet and prototype HTTP adapters (historically `v3`).

Production builds exclude these modules and the Parquet dependency. Build the explicit experimental image to reproduce historical harness commands:

```sh
docker build -f Dockerfile.experiments \
  -t breaktest-storage-lab:experiments .
cargo test --release --locked --features experiments \
  --manifest-path Cargo.toml -- --test-threads=1
```

Pass `--image breaktest-storage-lab:experiments` to an old benchmark runner rather than replacing a production image. For native prototype runners, build `cargo build --release --locked --features experiments --manifest-path Cargo.toml`; their binary path is now `target/release/breaktest-db`.

The experimental image alone provides the `storage-lab` executable alias and `v2`/`v3` command dispatch. Historical reports and image tags remain evidence of earlier measurements; this source cleanup does not rerun or renew their performance claims. Use fresh benchmark output directories and owned volumes.
