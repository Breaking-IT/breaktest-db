# Time-series follow-ups

These proposals are independent of Influx write policies. Each change should preserve current defaults and include paired embedded and server comparisons against main and the two application baselines.

## 1. Verify selective grouped rollups on real telemetry

Replay the original 0.5.2 Home Assistant workload on a read-only copy. Compare 30-day and 90-day windows across about 1,200 domain and entity combinations. Group by entity, select a single entity, and repeat with and without the domain filter. Compare forced raw reads with automatic selection on the same snapshot. Record exact result equality, CPU time, warm and cold latency, bytes decoded, summary and raw blocks, and replayed buckets.

The synthetic check on 10,368,000 readings used only consolidated hourly summaries. With the domain filter it took about 15 ms for 30 days and 44–45 ms for 90 days on Apple silicon. Raw reads took about 7 and 20 ms. Those results leave the reported 18-fold CPU slowdown on real data unverified. Check the 50 ms target on the original hardware. If sparse summaries remain slower, measure how many group keys are decoded before filtering and evaluate pruning or choosing raw reads.

## 2. Append nullable columns without rewriting history

Start with nullable columns appended to the end of a table. Keep existing column identities and types stable. Persist a schema generation so readers know the physical width of each extent and WAL record. Older rows should return null for appended columns. Extracting old values from historical JSON still requires an explicit backfill.

Test readers spanning old and new extents, writes across the schema change, crash recovery, backup and restore, compaction, old rollups and concurrent snapshots. Verify unsupported readers fail safely. Measure memory and throughput on unchanged schemas and on mixed generations.

## 3. Add optional calendar-day buckets

Keep fixed-duration UTC intervals as the default. Accept an explicit IANA zone for calendar days and derive consecutive local midnight boundaries independently. Exercise Europe/Amsterdam across both clock changes, including 23-hour and 25-hour days, repeated hours and partial ranges. Include a zone with a non-hour offset.

Reuse only summaries that fit within the requested boundaries. Compare against a raw reference for each function. Sum increments, account for resets on cumulative meters, and integrate power over elapsed time. Combine averages using their counts. Include the zone in plan and cache identity.
