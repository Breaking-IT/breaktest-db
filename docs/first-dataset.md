# Your first dataset

A checkout service records the duration and outcome of each request. We'll store four samples, read the first second and find the average duration of successful requests.

Use the [admin helper](install.md#check-readiness) from installation. Each new dataset gets a fresh ID so you can repeat the tutorial without mixing results.

## Create a table

```sh
dataset_id="shop_$(openssl rand -hex 4)"
dataset() { admin "datasets/$dataset_id/$1" "$2"; }
dataset create '{
  "version":1, "lifecycle":"continuous",
  "tables":{"checkout":[
    ["time","timestamp_ms",false],
    ["route","text",false],
    ["duration_ms","int32",true],
    ["failed","int32",false]
  ]},
  "settings":{"flush_ms":60000,"flush_rows":500,"flush_bytes":65536},
  "grouped_rollups":{"checkout":{
    "dimensions":["route"],"fields":["duration_ms","failed"],"intervals":[1000]
  }}
}'
```

Each column specifies a name, type and whether it accepts nulls. The first column holds Unix time in milliseconds. We use times close to zero to make the arithmetic easy. The optional `grouped_rollups` setting saves one-second summaries per route at flush time.

## Append four requests

```sh
dataset append '{
  "table":"checkout",
  "rows":[
    [100,"/cart",40,0],
    [400,"/pay",120,0],
    [1000,"/pay",300,0],
    [1500,"/pay",null,1]
  ]
}'
```

Rows follow the column order. The last request failed before a duration was recorded. Retrying an accepted append can duplicate the rows.

## Read the first second

```sh
dataset query '{"table":"checkout","start":0,"end":1000}'
```

Look at `rows` in the response.

```json
[[100,"/cart",40,0],[400,"/pay",120,0]]
```

The start is inclusive and the end is exclusive. The request at exactly 1000 ms belongs to the next second.

## Calculate the average

```sh
dataset aggregate '{
  "table":"checkout","start":0,"end":2000,"interval":2000,
  "aggregates":[["count","*"],["count","duration_ms"],["avg","duration_ms"]]
}'
```

```json
{
  "columns":["time","count_all","count_duration_ms","avg_duration_ms"],
  "rows":[[0,4,3,153.33333333333334]]
}
```

Four requests arrived. Three had durations, so the mean is (40 + 120 + 300) / 3. This example records a duration only on success. If failures also have timings, the average includes them.

## Save the samples

```sh
dataset flush '{}'
dataset status '{}'
echo "$dataset_id"
```

Queries can see pending rows immediately. A crash can lose them before the worker flushes. The explicit flush above writes them now. Save the ID to query the same dataset after restarting.

Next, [break down the results by route](queries.md).
