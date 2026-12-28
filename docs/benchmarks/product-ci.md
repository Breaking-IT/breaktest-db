# Product performance checks

The blocking native performance job compares with the historical reference `55596d9`. It uses 24 alternating pairs, checks answer digests and applies a one-sided sign test with a 5% family-wise error rate over 20 metrics. Live RSS and embedded peak memory have a 5% margin. Bundle size has a 0.1% margin in both modes. A metadata change of about 20 bytes in a 125 KB bundle previously triggered a review in every pair. The margin applies only to size. Output checks, the fixed-layout compatibility test, throughput and latency retain their existing rules.

The additional PR job publishes the following comparisons in the job summary and the `product-comparison` artifact.

| Reference | Embedded | HTTP |
| --- | --- | --- |
| main | Main checkout | Same checkout |
| products | BreakTest at DB revision `80f9786` | BreakTest Platform at DB v0.4.0 (`f5695a0`) |

Update the two checkout SHAs independently when the committed dependency in BreakTest's `crates/bt-local-db/Cargo.toml` or Platform's `breaktest-db/revision` changes. CI uses the generated public wire profile and records the exact revisions, compiler and executable hashes. PRs targeting main use their base SHA. Stacked PRs compare against main at job checkout. Each comparison uses separate release builds, the same fixture for both sides, 10-second blocks and 12 live repeats per sampling point.

The concurrent test runs four producers, live charts, monitoring and ten grouped analytical reads per second against main and the candidate. It compares 16 alternating pairs and reports the median of paired p95 changes for writes, live charts, saved queries and analytical reads. A one-sided sign test adjusts for the four metrics. The harness checks the analytical results and saved chart digests across builds.

New comparisons warn on consistent regressions while collecting runner history. Invalid samples, mismatched answers, compiler differences and benchmark errors fail the job. Inspect changes against main alongside the product versions to distinguish a new slowdown from one already on main. A passing test cannot establish equivalence.
