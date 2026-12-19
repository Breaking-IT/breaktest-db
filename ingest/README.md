# BreakTest binary ingress v1

The Rust producer and DB share the `bt-ingest` crate. Embedded callers pass a borrowed `Batch` directly. By default, HTTP callers use `application/x-breaktest-binary-v1` with a single Zstandard frame containing a declared content size. The reference encoder adds a checksum, uses level 1 and sets a 256 KiB compression window. No multipart or additional HTTP content encoding is necessary.

When the server advertises `native_v1_plain`, HTTP callers may use the same media type and send the uncompressed canonical bytes followed by their 32-byte SHA-256 digest.

The canonical batch representation below is also the input to SHA-256 for receipt identity. The direct path streams this representation into the hash in bounded chunks. It allocates neither a serialized batch nor compression buffers. Every series, request and auxiliary cell participates, including null markers, lengths and ordering. The frame and compression parameters do not affect identity.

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

Use the existing bearer token, incarnation, sequence and optional watermark on `/runs/{id}/ingest/batch`. Send the negotiated payload as the entire body, with the media type above and no additional Content-Encoding. Retries keep the original encoding and sequence. A server can receive COPY and native batches on successive sequence numbers. Re-encoding a previously accepted COPY batch as native under the same sequence conflicts with its receipt.

The decoder feeds the existing run store. The on-disk files, finalization and query APIs stay unchanged. Telegraf uses a [separate continuous dataset](../docs/telegraf-live.md). Producers that do not negotiate this format, including existing Java listeners, continue using their existing transports.

For local builds the Rust client checkout and DB checkout are siblings named `breaktest` and `breaktest-db`. A registry release requires publishing the shared crate first, publishing the DB with that dependency, then replacing the client's local paths with the released versions. Upgrade Cloud's DB and the Rust CLI used by the generators to enable the binary path.
