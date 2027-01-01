# BreakTest binary ingress v1

The Rust producer and DB share the `bt-ingest` crate. Embedded callers pass a borrowed `Batch` directly. HTTP callers default to `application/x-breaktest-binary-v1` with a single Zstandard frame containing a declared content size. The reference encoder adds a checksum, uses level 1 and sets a 256 KiB compression window. No multipart or additional HTTP content encoding is necessary.

The canonical batch representation below is also the input to SHA-256 for receipt identity. The direct path streams this representation into the hash in bounded chunks. It allocates neither a serialized batch nor compression buffers. Every series, request and auxiliary cell participates, including null markers, lengths and ordering. The frame and compression parameters do not affect identity.

## Cloud compression

The Rust writer reads `BT_DB_NATIVE_COMPRESSION` when opening a negotiated remote writer. The default `on` sends the original Zstandard frame. Set `off` on a generator to send uncompressed batches to a server advertising both `native_v1` and `native_v1_plain` in its hello reply. Older native servers continue to receive Zstandard. Embedded typed ingestion and the legacy COPY fallback are unaffected.

An uncompressed HTTP body consists of the canonical bytes starting with `BTI1`, followed by their 32-byte SHA-256 digest. The server verifies this trailer before parsing and reuses the digest for the retry receipt. The 8 MiB HTTP limit includes the trailer. The Rust writer targets 4 MiB batches. Clients with larger canonical payloads must split them or use compression. The uncompressed and compressed representations of the same batch share one receipt identity. Retries reuse their original body.

## Canonical bytes

All integer fields below are little endian. A string is a byte count (u32) and that many UTF-8 bytes. The reserved count 0xffffffff marks a null optional value. Empty and null are distinct.

1. Four ASCII bytes `BTI1`, then three u32 counts for series, requests and auxiliary table sections.
2. Series entries in dictionary order. Each contains run ID, location, optional transaction name, sampler name, one success byte (0 or 1) and response code string. Indices start at zero.
3. Requests in consecutive blocks of 512, with a shorter final block as needed. Each block contains seven dense columns in the following order. Its size follows from the remaining request count. No padding or per-block count is written.

| Column | Type | Meaning |
|---|---|---|
| Time | i64 | PostgreSQL-epoch microseconds. First value in the block is absolute, subsequent values are wrapping deltas. |
| Series | u32 | Dictionary index in bits 0–30, connect-present flag in bit 31 |
| Sent | i32 | Request bytes |
| Received | i32 | Response bytes |
| Connect | i32 | Milliseconds, zero when absent |
| Latency | i32 | Milliseconds |
| Elapsed | i32 | Milliseconds |

4. Each auxiliary section has a table name string and a u32 row count. Each row has a u8 column count followed by cells. Cells are length-prefixed like optional strings, but the payload is arbitrary bytes in the original run profile's binary cell representation. For example, numeric auxiliary cell payloads keep their existing big-endian byte order.

5. End of input. Trailing bytes and concatenated frames are rejected.

## Limits and responsibilities

| Limit | Maximum |
|---|---:|
| HTTP batch | 8 MiB |
| Canonical batch | 32 MiB |
| Series and requests | 262,144 each |
| Auxiliary sections | 128 |
| Auxiliary rows across all sections | 100,000 |
| Auxiliary cells across all sections | 1,000,000 |
| Fields per auxiliary row | 127, minimum 1 |

The codec checks framing, UTF-8, boolean tags, sizes, dictionary references and null encoding. The DB checks authorization, run ownership, table schema, timestamps, sequence and watermark constraints before applying samples. This is a transport protocol. Neither the wire frame nor the canonical representation replaces the DB's persisted run data.

## Negotiation and scope

The producer registers on `/runs/{id}/hello` before sending data. A server with this codec includes `"native_v1": true`. The Rust sink selects it only when every lane advertises it. An in-process adapter must additionally implement `LocalEndpoint::supports_typed` and `ingest_typed`. Otherwise the writer keeps multipart binary COPY. The low-level `Writer::start` API continues to pair with `Rows::new`. Clients selecting `Writer::negotiated` must create buffers with `Writer::worker_rows`.

Use the existing bearer token, incarnation, sequence and optional watermark on `/runs/{id}/ingest/batch`. Send the negotiated frame as the entire body, with the media type above and no additional Content-Encoding. Retries keep the original encoding and sequence. A server can receive COPY and native batches on successive sequence numbers. Re-encoding a previously accepted COPY batch as native under the same sequence conflicts with its receipt.

The decoder feeds the existing run store. The on-disk files, finalization and query APIs stay unchanged. Telegraf uses a [separate continuous dataset](../docs/telegraf-live.md). Producers that do not negotiate this format, including existing Java listeners, continue using their existing transports.

For local builds the Rust client checkout and DB checkout are siblings named `breaktest` and `breaktest-db`. A registry release requires publishing the shared crate first, publishing the DB with that dependency, then replacing the client's local paths with the released versions. Upgrade Cloud's DB and the Rust CLI used by the generators to enable the binary path.

## Adaptive writer lanes

The writer registers its sources once, then selects the number of lanes carrying payloads at each flush. Every registered source continues to acknowledge watermarks and finish, including sources without data in that flush. The on-disk format and the protocol version are unchanged.

* With `BT_DB_WRITER_LANES=auto` or unset, standalone and CLI-created runs reserve up to four source identities, limited by available parallelism. An existing run uses exactly the tokens its controller supplies.
* The adaptive width is the smallest of the server pressure ceiling, the reserved lane count, the per-writer share of available logical CPUs (rounded up), and one lane per 4 MiB of outstanding charged work (rounded up). Width is at least one. Byte accounting includes handoffs awaiting acknowledgement. The writer drains only available work and does not wait to fill spare lanes.
* Set `BT_DB_WRITER_LANES` on the Rust process to 1 through 4 for a fixed limit. Supplying fewer tokens caps the effective width. The Cloud controller's separate `BREAKTEST_DB_LANES` setting controls token reservation. In auto mode only a managed Rust fleet advertising adaptive support reserves four per generator.
* The core count comes from Rust's available parallelism when the writer starts. The writer count covers this process. Other processes and machines do not share that counter. The policy observes producer backlog, server wait time and memory pressure. It does not sample host-wide CPU utilization or dashboard query latency.

## Native admission and feedback

A process-wide gate bounds concurrent native batch decoding and commits. The gate uses available logical CPUs and an estimated 64 MiB of remaining process memory budget per slot, with a minimum of one slot for work that passes normal memory admission. This estimate guides concurrency and cannot guarantee peak memory. Up to 128 batches can wait before decode. An additional request receives HTTP 429 and uses the existing retry policy. On release the next slot goes to the waiting run with the fewest active batches. Ties use arrival order. Watermark, finish and query requests bypass this gate.

A native batch acknowledgement may include an `ingest_pressure` object. Its unsigned `wait_us` sums server admission wait and exclusive run-lock wait. The `memory_pct` value is measured process working memory as a percentage of the admission budget. These hints do not participate in receipt identity or the stored data.

The writer's adaptive ceiling starts at four lanes. A 429 batch response or three consecutive hints of at least 10 ms wait halve the ceiling, with a floor of one. A memory hint of 90% or more immediately sets the ceiling to one. Twelve consecutive hints below 80% memory and below 3 ms wait restore one lane, up to four. Fixed lane settings bypass client-side adjustment. Server admission remains active. Writers accept responses from older servers without these hints.

## Adaptive live block buffering

The DB initially targets up to 16 MiB per live block buffer. Each additional MiB of observed growth in at most 64 ms doubles the target up to the configured `block_buffer_bytes` ceiling. Slower growth returns the target to 16 MiB or the lower configured ceiling. Each adjustment also limits the target to one eighth of current process memory headroom with a 1 MiB floor, subject to that ceiling. This controls when to hand large blocks to the encoders. Outstanding asynchronous work and whole producer batches can exceed the target. Existing checkpoint, publication, admission and acknowledgement rules still apply. The adaptive state is transient.
