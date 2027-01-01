# UniFi port tag replay

This local test used 63,096 anonymized UniFi port observations covering
about 24 hours, four devices, 12 distinct port indices and 2,868 poll times.
The sample is private and is excluded from the repository. No production writes
are part of the benchmark.

The baseline was `0f76c2c`. Both release servers ran on the same Apple M4 Pro
using temporary directories, monthly partitioning, 5-minute and hourly grouped
rollups, buffered writes and a final explicit flush. Both profiles had the same
seven columns and dimensions. The candidate explicitly declared three tags.

| Metric | Baseline | Candidate, physical names | Candidate, tag names |
| --- | ---: | ---: | ---: |
| Rows per second including flush | 894,021 | 883,653 | same write path |
| Dataset files in bytes | 832,991 | 833,050 | same files |
| 5-minute grouped query, automatic rollups | 2.152 ms | 2.186 ms | 2.168 ms |
| Same grouped query, forced raw | 11.565 ms | 11.487 ms | 11.508 ms |

These are medians across 12 fresh server runs per binary, alternating which
server starts first. Each query measurement used the median of nine warm
HTTP reads including response parsing. Ingestion posted prebuilt JSON in
4,096-row batches on loopback. Dataset size includes the profile and catalogs.
The 59-byte increase matches the role declaration. The observed ingestion
difference was about 1.16%. These short single-client timings are sensitive to
machine load. They do not measure sustained throughput or native run ingestion.

The test checks total rows and all distinct non-null tag values. The timed
query filters one powered switch and groups by port. For each of 2,890 occupied
bucket/port pairs a Python reference checks counts, average power and exact
receive/transmit sums. The candidate plan on this sample read one summary
block, or eight raw blocks with rollups disabled.

## Reproduce

Supply a headerless CSV ordered by timestamp with Unix microseconds, anonymized
device name, integer port index, PoE mode, PoE power, received bytes and
transmitted bytes. Empty optional cells indicate null. Build both binaries
with `cargo build --release --bin breaktest-db` and run

```sh
python3 tools/bench_dataset_tags.py /path/to/ports.csv \
  ../breaktest-db-tags-base/target/release/breaktest-db \
  target/release/breaktest-db --rounds 12 --reads 9
```

The report includes individual observations and medians. Use a sample with
at least one non-null power reading. For a small synthetic correctness test
run `cargo test --test dataset_tags`.
