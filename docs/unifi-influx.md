# UniFi Poller without a bridge

The [seven-table route](../examples/unifi-routes.json) targets an existing `unifi` dataset with the bridge's column names. It includes `clients`, `subsystems`, `uap`, `uap_radios`, `uap_vaps`, `usw` and `usw_ports`. Check the aliases against the destination profile first. A [new offline import](influx-import.md) generates its own names and matching route. Use that generated route when starting from scratch.

## Cutover

1. Back up the destination. Replay a closed [export](influx-export.md) into a staging database with the same profile. Compare row counts, selected time ranges and rollups with the existing bridge.
2. Merge the `unifi` entry into a private JSON file and set `BREAKTEST_DB_INFLUX_ROUTES` to its path. Set `UNIFI_WRITE_TOKEN` to an independent random secret of at least 32 characters. Keep the TOML ingestion section absent when using JSON. [Validate the rest of the file](influx-routes.md#upgrading-json-routes-from-050).
3. Stop the old poller output and drain the bridge. Record the last timestamp per measurement. Configure the poller's InfluxDB v1 output with the BreakTest DB listener URL, database `unifi`, a nonempty username and the writer token as password. Use TLS via a proxy or a trusted private network. The native endpoint accepts the client's startup `GET /ping?wait_for_leader=2s` and Basic-authenticated `POST /write?consistency=&db=unifi&precision=ns&rp=`.
4. Check `influx_routes.unifi` under the administrator's `/status`. Verify fresh rows in all seven tables before retiring the bridge. On failure, stop the new output, restore the original URL and credentials, and reconcile the cutover range. Avoid concurrent writes from both paths to the same dataset.

The alias maps keep tag and field namespaces separate. For example, `uap_radios` stores the channel tag in `channel` and the numeric field in `channel_num`. The radio field maps to `radio_field`. Unmapped fields use their original names in `influx_extra` and unmapped tags use the prefix `tag:`. Unknown measurements and incompatible conversions reject the **entire batch**. The bridge could skip unknown measurements. Check the [route counters](influx-routes.md) when upgrading the poller. InfluxQL, database creation and Flux queries are outside this write interface.

## Replay against 0.5.0

A one-hour read-only InfluxDB export from 2026-12-25 13:31:30 UTC contained 11,166 points across the seven measurements. The replay used the deployed profile with monthly partitions and grouped rollups. Both servers ran locally on an Apple M4 Pro, with separate temporary storage and loopback HTTP. The baseline ran the existing Python bridge against 0.5.0. The native writer received the same unmodified line protocol using the route above. The two control paths received pre-renamed fields without a bridge or mapped routes.

Each trial started a fresh server, created the dataset, sent sequential requests with 96 points per batch and a fresh connection per request, then explicitly flushed. The table shows medians of seven buffered trials or three durable trials with alternating run order. Throughput excludes startup. CPU includes process startup and flush, and resident memory is sampled after flush. Bridge measurements include both processes. File sizes are logical bytes in the dataset directory.

| Path | Points/s acknowledged | Points/s through flush | p95 request ms | CPU seconds | RSS MiB | Bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.5.0 + bridge, buffered | 8,637 | 8,383 | 12.20 | 1.360 | 48.2 | 345,512 |
| Native mapped, buffered | 79,750 | 59,919 | 1.44 | 0.153 | 21.3 | 345,512 |
| 0.5.0 + bridge, durable | 1,264 | 1,252 | 86.97 | 1.885 | 48.7 | 345,571 |
| Native mapped, durable | 8,864 | 8,573 | 13.12 | 0.239 | 21.7 | 353,409 |
| 0.5.0 control, buffered | 82,753 | 63,866 | 1.46 | 0.144 | 19.7 | 345,512 |
| Updated control, buffered | 87,175 | 65,906 | 1.58 | 0.142 | 19.6 | 345,512 |

The 9.2× buffered and 7.0× durable increases compare the complete write paths. The controls show how much of this difference comes from removing the bridge. This small, local replay does not measure a maximum engine rate, peak memory or physical disk I/O. Durable file sizes include retry bookkeeping.

Separate correctness runs compared normalized row multisets and five-minute count, minimum, maximum and average results for a numeric field on each table. All matched, including after reopening. Six additional trials ran both paths concurrently on independent stores with 48 or 96 points per request and produced equal results. The native durable replay also killed the process before the explicit flush and retried the final batch on restart.
