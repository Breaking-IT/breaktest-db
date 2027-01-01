# Checkpoint-aware replay for native runs

Use this option when the generator can stay alive across a database restart. It applies to native BreakTest performance runs. It is independent of dataset WAL, buffered ingestion and direct commits.

## Enable on the producer

Start a **new run** on a server supporting replay. Set the following on each generator running the matching `bt-writer-db` client before starting the writer.

```sh
export BT_DB_CHECKPOINT_REPLAY_BYTES=67108864
```

This example allows 64 MiB **per lane**. Four lanes can retain 256 MiB in addition to the normal sending queue, encoding buffers and allocator overhead. Omit the variable or set it to 0 for the original delivery policy. This is a producer opt-in. The server requires no extra environment variable. Use one live writer per source token. Do not mix writer modes on the same lane.

Size the journal for a peak checkpoint interval of compressed traffic per lane, with room for at least one full encoded batch plus metadata. A small journal can force extra synchronous checkpoints. If a single frame exceeds the budget, the writer fails before sending that frame. Check for a full producer queue under sustained backpressure. The journal stores exact wire bodies, so a plain native frame can cost considerably more than a compressed frame. Embedded replay uses encoded batches instead of the usual borrowed typed batches.

## Guarantees and limits

1. Before sending, the writer retains the sequence, content type, wire bytes, request count, cumulative receipt and any watermark. It never evicts an unconfirmed frame to make room.
2. The database acknowledges the accepted prefix and reports the last published checkpoint. The producer verifies the receipt and independently counted request rows before releasing anything through that checkpoint. Each lane retains the checkpoint receipt after dropping its covered frames.
3. For an ambiguous response, the producer retries the same sequence and body. A stale incarnation triggers another hello. The producer verifies run generation, source, epoch, prefix and counts, then replays only the missing suffix in sequence order. A second restart during replay goes through the same checks. A standalone watermark is restored after the missing batches.
4. The writer requires durable confirmation for every lane before reporting success. Multiple lanes can share the same final checkpoint. The producer checks the sum of confirmed request counts against the generated total. A changed identity, an unknown prefix, a rollback behind discarded frames, a same-incarnation conflict or a missing protocol field stops the writer. It never silently downgrades a requested replay session.

**The journal is in process memory.** Losing the producer can lose the only copy of uncheckpointed data. A fresh writer cannot attach in replay mode to a nonempty lane. A zero sequence alone cannot prove that a previous producer never existed. Persist an independent source record when both sides can fail. The writer has a shared 60-second retry window per delivery, including reconnects and repeated replay. An in-flight request can finish later. A prolonged outage, a permanently retired source or an incompatible server can end the run incomplete.

**A verified prefix covers only what this writer submitted.** It cannot detect generator-side omissions or prove continuous time coverage. A forced database restart still records `restart_unknown_tail` for active sources. A restart after every finish has been published creates no new gap for those finished sources. Preserve those gaps and inspect `/runs/{id}/snapshot` before using recovered results. Even with all requests restored and duplicate checks passing, a sealed run can have `run_complete=false`. Do not change the stored coverage flags or reapply the same acknowledged batches manually.

## Operator checks

At successful finish the producer reports `BREAKTEST_DB_REPLAY` with final sequences, verified request rows, reconciliation count, resend attempts and bytes, peak retained bytes summed across lanes, and pressure-triggered checkpoints. Replay counters include repeated attempts if recovery was interrupted again. They are not a count of distinct lost samples.

Compare the producer total against the run query, check that each `checkpoint_seq` entry covers the source sequence, and inspect pending records, missing buckets, gaps and finalization status. The [benchmark and fault tests](producer-replay-bench.md) include lost acknowledgements, process termination during replay, per-request identity checks and a negative control that loses the producer.

## Wire contract

* Include both the `X-Checkpoint-Replay: 1` header and `"checkpoint_replay":true` in the authenticated producer hello. The response includes `checkpoint_replay`, `run_generation`, `source`, `epoch`, `incarnation`, `watermark_us`, `finished`, `sealed`, `accepted_sequence`, `checkpoint_sequence`, `replay_hash` and `replay_request_rows` alongside codec negotiation. A new lane starts at zero. Run generation persists across restarts but changes on recreation.
* Use `X-Checkpoint-Replay: 1` with the usual source token, `X-Incarnation` and `X-Sequence` on batch, watermark, checkpoint and finish requests. Preserve the originally negotiated content type and body. The replay response augments the normal acknowledgement with `checkpoint_sequence`, `replay_hash` and `replay_request_rows`. The latter two describe the accepted prefix, which can be ahead of the checkpoint.
* The initial receipt is 32 zero bytes. For each new frame, hash the concatenation of the prior 32 bytes, the sequence as a little-endian unsigned 64-bit integer and the 32-byte SHA-256 digest of the wire body using SHA-256. Exchange the result as lowercase hex. The normal canonical codec receipt still checks duplicate identity. This second digest binds the retained wire history, including auxiliary tables. The cumulative row counter covers request rows only.
* A full journal requests `POST /runs/{id}/checkpoint-replay` with an empty JSON object and the last accepted sequence. An ordinary replay finish also waits for publication. Both barriers can checkpoint other lanes in the run. There is no extra per-batch sync in steady state.

## One finish checkpoint across multiple lanes

This optimization is automatic when the writer has multiple replay lanes and every authenticated hello advertises `"deferred_finish":true`. Single-lane runs and connections to earlier replay servers keep the synchronous finish on each lane. A writer with replay disabled retains its existing finish behavior.

1. For all lanes except the last, send `POST /runs/{id}/finish` with that lane's credentials, incarnation, sequence, replay header and JSON body `{"defer_checkpoint":true}`. Each response must have `finished:true` and `finish_deferred:true`. The lane stops accepting new data. Its final state can still be lost on a crash. Retain frames beyond the reported checkpoint.
2. Send a normal replay finish on the last lane with an empty body or `{}`. The database synchronously publishes all staged finishes in the run. Even an empty lane needs its finish recorded. A checkpoint that previously covered the lane's sequence alone cannot prove this.
3. Send a normal replay finish on each earlier lane to verify its own receipt, counts and published sequence. The server acknowledges an already published finish without another synchronous checkpoint. The writer emits one final acknowledgement per confirmed lane. A deferred reply never counts as final.

Use an empty body or a JSON object for replay finishes. The server rejects malformed replay finish bodies and requires a boolean `defer_checkpoint` field if present. A client without the replay header cannot request deferral. In a hello, `finished:true` with `finish_deferred:true` signals that the lane still needs confirmation. Never infer durability from that response alone.

The usual case takes `2 × lanes − 1` requests and one synchronous publication. Additional round trips can matter over high-latency links. No lane receives another lane's credentials or permission to finish it. A periodic checkpoint, a separate writer or recovery can cause additional publications. If the server restarts during this exchange, each source reconciles independently. A recovered finish must match the writer's full history. An unfinished source replays any missing suffix and finishes again. See [finish checkpoint measurements and crash tests](finish-checkpoints.md).

The [normal protocol](api.md#performance-runs) and its resume instruction still apply to clients without a verified replay journal. Keep the matching server running until every replay-enabled writer has finished.
