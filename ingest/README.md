# BreakTest binary ingress

## Upgrading to bt-ingest 0.2.0

This release adds tagged binary ingress v2 and sparse request metadata.
Untagged v1 payloads retain their wire format. When constructing untagged
Rust values with struct literals, set `Series::tag_set` to zero and initialize
`Batch::tag_sets` and `Batch::metadata` with empty vectors. You can also use
`..Default::default()` for these fields. Use `batch.content_type()` and check
the server's advertised capabilities before sending a tagged batch.

## Binary ingress v1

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

## Tagged binary ingress v2

A server advertising `native_v2: true` accepts
`application/x-breaktest-binary-v2` (plain with receipt checksum or Zstd).
Keep untagged traffic on v1. Use `batch.content_type()` to select the media
type. A producer with tags or metadata must negotiate v2 before sending them.

The canonical v2 batch starts with `BTI2`, uses the complete v1 layout after
the magic, then appends the following trailer, also covered by the receipt.

1. Number of tag sets and number of request annotations (two u32 counts).
2. One u32 tag set reference per series. Zero is untagged. Positive IDs start
   at one, local to this batch.
3. Tag sets in dictionary order. A set is a u8 count (1–64), followed by
   that many non-null UTF-8 string key/value pairs using the v1 length format.
   Keys must be in strictly ascending byte order. A key matches
   `[A-Za-z_][A-Za-z0-9_.-]{0,63}`. Values can use up to 1,024 bytes.
   The tags `sampler`, `transaction`, `location`, `success`, `status`, `source`,
   `run_id` and `time` are reserved.
4. Annotations in strictly ascending request order. Each is a zero-based u32
   request index followed by a set of metadata pairs, using the same rules
   except that metadata has no reserved names.

For a transaction with custom tags, send a `tagged_transactions` auxiliary
section instead of `transactions`. Append a ninth UTF-8 cell containing the
sorted tag pairs as a JSON array, for example `[["service","payment"]]`.
The server validates the pairs and stores the original transaction plus
an auxiliary stream for tag queries. A transaction-only v2 batch can have
two zero trailer counts. Otherwise at least one count must be nonzero. There can be at most one dictionary
entry per series and one annotation per request, and at most 262,144 pairs
across both sections. The v1 wire and uncompressed limits still apply. The
request columns remain 32 bytes per sample before compression (one i64 plus
six 32-bit cells). V2 adds no per-request ID or validity bitmap.

### Codec benchmark

Run `cargo run --release --example benchmark_tags` here. Each case encodes
the same generated 50,000-request batch 2,000 times with a reused Zstd encoder.
The distinct dictionary entries represent five tags per tagged series. The
first three cases have identical series and request columns. The larger cases
also vary the series IDs. Each case verifies one round trip outside the timer.

One local Apple Silicon run produced the following results. This measures
encoder throughput, excluding the cost of constructing dictionaries, network,
storage, and queries. Small differences between runs are subject to noise.

| Tag sets | Series | Plain bytes per batch with receipt | Compressed bytes per batch | Million requests/s |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 100 | 1,605,238 | 425,071 | 20.26 |
| 1 | 100 | 1,605,748 | 425,169 | 20.84 |
| 100 | 100 | 1,615,986 | 425,676 | 20.69 |
| 1,000 | 1,000 | 1,759,356 | 455,841 | 19.83 |
| 10,000 | 10,000 | 3,202,056 | 501,677 | 14.65 |
