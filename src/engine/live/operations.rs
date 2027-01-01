use super::*;
pub(super) use crate::engine::operations::*;
pub(super) fn run(s: &State) -> Value {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as i64
        - 946684800_000000;
    json!({"sealed":s.sealed,"halted":s.halted,"recovered":s.recovered,"unknown_coverage":s.unknown,"gap_count":s.gaps.len(),"pending_samples":s.pending.values().sum::<usize>(),"open_seconds":s.open_groups.len(),"exposure_bytes":s.exposure,"checkpoint_age_seconds":s.last_checkpoint.elapsed().as_secs_f64(),"frontier_us":s.frontier*1_000_000,"watermark_lag_seconds":if s.sealed {Value::Null}else{json!((now-s.frontier*1_000_000).max(0) as f64/1e6)},"sources":s.sources.iter().enumerate().map(|(i,x)|json!({"source":i,"accepted_sequence":x.seq,"checkpoint_sequence":s.checkpoint_seq[i],"finished":x.finished,"lifecycle":x.lifecycle(s.producer_timeout),"watermark_us":x.watermark})).collect::<Vec<_>>()})
}

use std::sync::atomic::AtomicU64;
static BATCHES: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
static SAMPLES: AtomicU64 = AtomicU64::new(0);
static DUPLICATES: AtomicU64 = AtomicU64::new(0);
static BACKLOG: AtomicU64 = AtomicU64::new(0);
/// Ingest refused because this run's unpublished backlog reached its bound.
pub(super) fn backlog_rejected() {
    BACKLOG.fetch_add(1, Ordering::Relaxed);
}
pub(super) fn accepted(bytes: usize, samples: usize, duplicate: bool) {
    if duplicate {
        DUPLICATES.fetch_add(1, Ordering::Relaxed);
    } else {
        BATCHES.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
        SAMPLES.fetch_add(samples as u64, Ordering::Relaxed);
    }
}
pub(super) fn extend_counters(counters: &mut Value) {
    let Value::Object(extra) = json!({"accepted_batches_total":BATCHES.load(Ordering::Relaxed),"accepted_wire_bytes_total":BYTES.load(Ordering::Relaxed),"accepted_request_samples_total":SAMPLES.load(Ordering::Relaxed),"duplicate_batches_total":DUPLICATES.load(Ordering::Relaxed),"backlog_429_total":BACKLOG.load(Ordering::Relaxed)})
    else {
        unreachable!()
    };
    counters.as_object_mut().unwrap().extend(extra);
}
