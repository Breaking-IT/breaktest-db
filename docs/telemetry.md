# Discrete and irregular telemetry

These additive requests use the existing dataset authentication, HTTP POST routes and embedded JSON interface. The standard percentile operations keep their current raw execution. No new data is collected automatically.

## Historical integer ranks and heatmaps

Create an optional grouped level for a recurring measurement such as thermostat power steps. Send this to `/datasets/site/create` for a new dataset.

```json
{
  "version":1,"lifecycle":"continuous",
  "tables":{"power":[["time","timestamp_s",false],["watts","int64",true],["device","text",false]]},
  "settings":{"partition":"month"},
  "grouped_rollups":{"power":{"dimensions":["device","watts"],"fields":["watts"],"intervals":[3600]}}
}
```

Append readings to `/datasets/site/append` with `{"table":"power","rows":[[0,10,"pump"],[20,10,"pump"],[60,40,"pump"],[90,null,"pump"]]}`. Send the following to `/datasets/site/aggregate`.

```json
{
  "table":"power","start":0,"end":86400,"interval":86400,"group_by":["device"],
  "distribution":{"field":"watts","percentiles":[50,95,99],"histogram":true,"max_bins":64},
  "explain":true
}
```

The example row is `[0,"pump",3,1,2,30,10,40,40,[[10,2],[40,1]]]`. After the timestamp and keys come count of non-null readings, null count, distinct non-null values, interquartile range, requested ranks and optional sorted value/count pairs. Plot time against value with frequency as intensity. For counts alone pass an empty rank array. Each integer percentile from 0 to 100 selects the first cumulative count reaching max(1, ceil(N × p / 100)). The interquartile range uses p75 minus p25. Null-only groups have zero count, null ranks and an empty histogram. Empty periods produce no rows. Use a parser that preserves 64-bit JSON integers.

### Storage and query architecture

The compiler adds the measured value to the grouping keys and asks for COUNT(*). One stored dimension tuple represents a sparse bin. The grouped reader already merges matching counts across levels, late fragments and omitted dimensions. A single ordered pass over these grouped rows builds one numeric tree per output key. All requested ranks share it. No sample expansion or conversion to floating point occurs. This reuses the compressed version 4 grouped format including its regular numeric states and endpoint overhead. It is most suitable when many observations repeat within a level. The same table has one dimension list across levels. Adding another independent measured dimension can multiply the number of tuples.

* Either supply a distribution or conventional aggregates. Distribution uses row output, supports the usual bounds, filters, groups, resolution, use_rollups and explain, and excludes profile and series transforms. Request 0–64 unique ranks and an explicit max_bins from 1 to 100,000 per group. Histograms default off.
* The intermediate query has the ordinary 100,000-key, 500,000-cell and 32 MiB key limits. Final output also has a 500,000-cell limit counting both elements of each histogram pair. Exceeding a limit fails the request. max_bins bounds the final frequency table after the grouped query. It imposes no writer quota. Pilot the profile in a disposable store and check bytes per reading before choosing retention. Use raw percentiles for unique values or tight disk budgets.
* Without a compatible summary the reader uses raw data. Partial buckets need exact raw edges. After raw-only retention a compatible complete level still answers historical ranks. Missing required raw coverage returns 409. Validate with explain before expiring anything.
* Existing datasets stay readable. No file header, WAL, publication, repair or recovery change is required. Adding a new grouping to an existing profile requires replay into a new dataset. For fragmented backfills use the existing [grouped consolidation procedure](datasets.md#reading-fragmented-grouped-rollups) before retention. Reserve room for a second partition. Compaction holds the flush lock.

## Irregular energy measurements

Use native timestamps and an explicit maximum gap in table ticks.

```json
{
  "table":"power","start":0,"end":3600,"interval":3600,"group_by":["device"],
  "aggregates":[
    ["integral","watts",{"interpolation":"step","max_gap":120}],
    ["time_weighted_avg","watts",{"interpolation":"step","max_gap":120}]
  ]
}
```

The example pump consumes 600 watt-seconds over the 60 covered seconds. Divide by 3600 for watt-hours. Step uses the left value. Linear uses the mean of both endpoints. These raw-only measures sort observations within each group and bucket, share matching histories, and consume the ordinary 32 MiB sample budget. Arithmetic uses finite binary64 results, so large integers may round. Overflow fails the request.

Only consecutive non-null endpoints separated by at most max_gap contribute. A null breaks continuity. Equal readings at the same timestamp add zero duration. Conflicting readings at the same timestamp fail the request. There is no extrapolation or interpolation across bucket or request boundaries. No covered time yields null for both outputs. A sum of small bucket integrals can therefore omit intervals covered by a larger bucket.

For a sparse series use `"aggregates":[["max","watts"]],"calculate":[["change","max_watts","derivative",1],["rise","max_watts","non_negative_derivative",1]]`. The offset counts rows after fill. The denominator is elapsed seconds between bucket timestamps. Missing operands yield null. A decrease yields null for the non-negative variant. Use counter_rate when reset handling is required.

## Dashboard panels

```json
{
  "table":"power","start":0,"end":86400,"interval":300,"group_by":["device"],
  "panels":[[["avg","watts"],["max","watts"]],[["max","watts"],["p95","watts"]]],
  "timeout_ms":5000,"explain":true
}
```

One snapshot, one compiled aggregate and one scan supply all panels. The response has columns and rows plus `"panels":[[0,1,2,3],[0,1,3,4]]`. Select those zero-based positions from each row and from columns to recover each panel in request order. This avoids repeating large text keys on the wire. Exact duplicate specifications reuse a metric. Different definitions producing the same label fail compilation. A raw-only measure makes the whole scan raw-only. Use separate calls for incompatible ranges, filters, groupings, formats or series operations.

Up to eight nonempty panels may request 64 measures total including repetitions. The fused query shares ordinary admission, process worker permits and query budgets. The projected table is limited to 500,000 cells and the encoded response to 32 MiB. The latter is checked by counting serialized bytes before returning. timeout_ms accepts 1–30,000 milliseconds and defaults to 30,000. The deadline is cooperative at regular scan admission points and after result sizing. It cannot interrupt blocked I/O, a running decoder or final HTTP transmission. Errors apply to the entire request.

## Inspect committed storage

POST `{"storage_stats":true,"maintenance_plan":true}` to `/datasets/site/status` or call `db.storage_stats("site")?` on Database or Embedded. For all analytics use `db.admin("/datasets/site/aggregate", &request)?`. A missing container catalog gives null or None. Status still reports pending rows separately.

The catalog supplies exact committed shard lengths, partition and file counts, dirty and retained table counts, and retired file counts. The first 256 shard/stream entries include physical leaf counts derived from tree depth, inclusive bounds in native ticks and shard mask counts. The truncated flag covers omitted entries. Shard sizes and masks repeat across streams. Sum each shard once. Streams ending in /0 are raw, # marks grouped summaries and @ marks aggregate summaries. Bounds include deleted data and holes. They cannot establish live retention coverage.

This operation reads metadata after releasing the writer mutex. Recommendations follow the displayed masks, deferred work, dirty coverage and retired file count. Pair them with maintenance_plan for estimated waste and rewrite cost. No maintenance is scheduled automatically. The catalog does not measure WAL, legacy generations, filesystem allocation, retired bytes or per-column compressed sizes. Internal node lengths describe index pages. Attributing the underlying data bytes would require a separate page walk.

See [measurements and remaining work](benchmarks/telemetry.md).
