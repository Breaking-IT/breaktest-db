//! Optional checkpoint receipts for an exclusively owned producer lane.
//! The latest receipt survives the existing 32-entry checkpoint window.
//! Its prefix commits to *all* earlier frames, including ones no longer in
//! that window. This is separate from the codec-independent retry digest.
use super::*;

const EMPTY: &str = "0000000000000000000000000000000000000000000000000000000000000000";

pub(super) struct ReplayReceipt {
    pub hash: String,
    pub wire: String,
    pub request_rows: u64,
}

/// Older producers send an empty body or {}. Only an authenticated replay
/// producer may opt out of synchronous publication for this particular ACK.
pub(super) fn defer_finish(body: &[u8], replay: bool) -> Result<bool> {
    if body.is_empty() {
        return Ok(false);
    }
    let value = match serde_json::from_slice::<Value>(body) {
        Ok(v) if v.is_object() => v,
        // The legacy protocol did not interpret the finish body.
        _ if !replay => return Ok(false),
        _ => return Err("400 invalid replay finish body".into()),
    };
    match value.get("defer_checkpoint") {
        None | Some(Value::Bool(false)) => Ok(false),
        Some(Value::Bool(true)) if replay => Ok(true),
        Some(_) => Err("400 defer_checkpoint requires a replay finish and boolean flag".into()),
    }
}

impl State {
    fn replay_prefix(&self, source: usize) -> Result<&str> {
        let seq = self.sources[source].seq;
        if seq == 0 {
            return Ok(EMPTY);
        }
        self.receipts
            .get(&(source, seq))
            .and_then(|v| v["replay_hash"].as_str())
            .ok_or_else(|| "409 missing checkpoint replay prefix".into())
    }

    fn replay_rows(&self, source: usize) -> Result<u64> {
        let seq = self.sources[source].seq;
        if seq == 0 {
            return Ok(0);
        }
        self.receipts
            .get(&(source, seq))
            .and_then(|v| v["replay_request_rows"].as_u64())
            .ok_or_else(|| "409 missing checkpoint replay count".into())
    }

    pub(super) fn replay_supported(&self, source: usize) -> Result<()> {
        if self.config["run_generation"].as_str().is_none()
            || self.uses_receipt_ledger()
            || self.sources[source].retired
        {
            return Err("409 checkpoint replay unavailable for this source".into());
        }
        self.replay_prefix(source)?;
        Ok(())
    }

    /// Validate before acceptance. A retry of the latest batch still has to
    /// pass the ordinary sequence, payload and watermark validation.
    pub(super) fn replay_next(
        &self,
        source: usize,
        seq: u64,
        wire_hash: &[u8; 32],
        requests: usize,
    ) -> Result<Option<ReplayReceipt>> {
        let current = self.sources[source].seq;
        if seq == current && current > 0 {
            if self
                .receipts
                .get(&(source, seq))
                .ok_or("409 missing replay receipt")?["replay_wire"]
                != hex::encode(wire_hash)
            {
                return Err("409 checkpoint replay frame differs".into());
            }
            return Ok(None);
        }
        if seq != current + 1 {
            return Err("409 checkpoint replay requires next sequence".into());
        }
        let mut previous = [0; 32];
        hex::decode_to_slice(self.replay_prefix(source)?, &mut previous)
            .map_err(|_| "409 invalid checkpoint replay prefix")?;
        Ok(Some(ReplayReceipt {
            hash: hex::encode(
                Sha256::new()
                    .chain_update(previous)
                    .chain_update(seq.to_le_bytes())
                    .chain_update(wire_hash)
                    .finalize(),
            ),
            wire: hex::encode(wire_hash),
            request_rows: self
                .replay_rows(source)?
                .checked_add(requests as u64)
                .ok_or("503 replay count overflow")?,
        }))
    }

    pub(super) fn replay_ack(&self, source: usize, reply: &mut Value) -> Result<()> {
        reply["checkpoint_sequence"] = json!(self.checkpoint_seq[source]);
        reply["replay_hash"] = json!(self.replay_prefix(source)?);
        reply["replay_request_rows"] = json!(self.replay_rows(source)?);
        Ok(())
    }

    pub(super) fn replay_hello(&self, source: usize, reply: &mut Value) -> Result<()> {
        self.replay_supported(source)?;
        self.replay_ack(source, reply)?;
        reply["checkpoint_replay"] = json!(true);
        reply["deferred_finish"] = json!(true);
        if self.sources[source].finish_needs_sync {
            reply["finish_deferred"] = json!(true);
        }
        reply["run_generation"] = self.config["run_generation"].clone();
        reply["watermark_us"] = json!(self.sources[source].watermark);
        reply["finished"] = json!(self.sources[source].finished);
        Ok(())
    }
}
