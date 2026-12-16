# Error detail and screenshot storage study

16 December 2026 · Local measurements · No change to native run files

**Keep the current encoding for screenshots and repeated HTTP failures.** If real runs contain many distinct, small HTTP details, the simplest candidate to test is plain length-prefixed text followed by Zstandard on those columns. Trying every encoding during a run adds CPU. A new encoding for native columns would also require compatible readers, including projected reads, trimming and export.

## Screenshots

The Engine defaults to WebP quality 80. The writer stores the SHA-256 of the base64 text in the browser error and emits a time-stamped row in `browser_screenshots`. The desktop reader filters by both time and hash. A repeated capture still needs its timestamp after trimming. The [native column dictionary](../src/engine/codec.rs) stores an exact value once per physical block. [Synthetic monitoring](../src/engine/monitor_native.rs) already reuses a stored screenshot by key within a tenant.

Each case below contains 32 captures of a synthetic checkout page at 1280 × 720, using Chromium 145.0.7632.6. Values are bytes for the data column including its 40-byte frame header per block. They exclude timestamps, hash columns, block headers, indexes and other run data. The first three columns use the existing codec. The other approaches use one block of 32 images.

| Capture pattern | 1 per block | 4 per block | 32 per block | Adaptive base64 | Binary dictionary |
| --- | ---: | ---: | ---: | ---: | ---: |
| Same capture repeated | 492,288 | 123,096 | 15,415 | 15,382 | 15,406 |
| Four repeating captures | 491,104 | 475,528 | 59,476 | 59,476 | 59,606 |
| Only the reference ID changes | 490,368 | 473,453 | 457,338 | 457,151 | 458,337 |
| Reference, products and prices change | 493,659 | 476,853 | 463,461 | 463,283 | 463,982 |

When just the ID changed, adaptive encoding saved 187 bytes in 457,338. Storing binary WebP provided no consistent advantage because the existing compression already removes most base64 overhead. A separate experiment compressed each distinct WebP with the first file as a Zstandard dictionary and kept raw bytes whenever smaller. Its estimated 474,316 bytes for the ID-only case exceeded the current 457,338. The estimate includes a length per distinct file, a one-byte reference per row and a frame header. It excludes any additional indexing. The test verifies byte-exact reconstruction, including the original base64 text.

Visually similar images can differ throughout their compressed bytes. Pixel differences could be smaller but would require decoding images and preserving a way to reconstruct the exact original file and hash. Never merge visually similar captures by hash similarity. The changed reference can be the key evidence for diagnosing a failure.

**Block boundaries matter more than the codec for exact repeats.** The [offline payload rewrite](../src/engine/live/optimize.rs) can already combine auxiliary rows across source blocks up to its byte or row threshold. Larger blocks also increase the data decoded for a single time-based lookup. Measure that trade-off on sealed copies before changing defaults. Keep the original error and screenshot rows together through customer-specific pruning, exclusions, trimming and backup. Avoid cross-run image dependencies.

## HTTP details

The Engine combines the request body and request headers. We tested that column, response headers and response data together. The fixture varies a 32-character ID in all three columns. Each error also has a distinct UUIDv7. The padded case adds 2,048 repeated characters to the response message inside the JSON body. A real payload with unrelated content can behave differently.

| Rows / distinct IDs | Current entire error block | Current three columns | Plain + Zstd | Adaptive | Estimated entire block saving with adaptive |
| --- | ---: | ---: | ---: | ---: | ---: |
| 64 / 64 | 6,235 | 4,496 | 4,177 | 4,172 | 5.2% |
| 4,096 / 1 | 59,017 | 538 | 679 | 525 | 0.02% |
| 4,096 / 32 | 61,103 | 2,624 | 2,611 | 2,588 | 0.06% |
| 4,096 / 3,200 | 272,231 | 213,752 | 189,682 | 189,682 | 8.8% |
| 4,096 / 4,096 | 332,283 | 273,804 | 243,839 | 243,829 | 9.0% |
| 4,096 / 4,096 padded | 338,590 | 280,111 | 252,194 | 252,110 | 8.3% |

Sizes are bytes. The entire native error block was encoded and decoded with the existing writer and reader. Savings subtract the change in the three column frames only. They are estimates for an error block, not a whole run. All candidates use Zstandard level 3. Adaptive compares plain, dictionary, run-length and dictionary with run-length encoding separately per column.

Median elapsed time in milliseconds across seven warm in-memory trials for the three columns, including checksums. Scan decodes the full columns. These are isolated codec timings and exclude disk, service overhead, peak memory and individual error retrieval.

| IDs in 4,096 rows | Dictionary encode / scan | Plain encode / scan | Adaptive encode / scan |
| --- | ---: | ---: | ---: |
| 32 | 0.55 / 0.31 | 3.36 / 3.67 | 2.81 / 1.95 |
| 3,200 | 4.79 / 3.32 | 4.55 / 3.88 | 9.89 / 3.75 |
| 4,096 | 6.42 / 4.15 | 4.83 / 3.79 | 11.23 / 3.87 |

The 32-ID case saved 36 bytes but made the scan more than six times slower. For entirely distinct IDs, adaptive saved only 10 additional bytes over plain. Before introducing a new native format, measure how often these columns dominate actual run storage. If warranted, benchmark choosing between dictionary and plain using a small sample per column. Include mixed traffic, lookup latency, peak memory, live ingestion, sealing and compatibility with older readers. Keep the existing format until the benefit justifies the migration.

## Reproduction

Use an installed Node Playwright package and Chromium. Optionally point `CHROMIUM_BIN` at a compatible Chromium executable. Run from the repository root. [The generator](../tools/error_screenshots.cjs) uses an offline local HTML fixture. [The ignored tests](../src/engine/codec/adaptive/study.rs) use only generated data. The HTTP test can run separately without a browser.

```sh
node tools/error_screenshots.cjs
cargo test --locked --release --lib codec::adaptive::study -- --ignored --nocapture --test-threads=1
```

Mode 0 uses the current dictionary. Mode 1 uses plain values. Mode 2 chooses the smallest frame. Browser version and fonts can change screenshot sizes.
