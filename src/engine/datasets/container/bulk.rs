//! An exclusive, single-period transaction. Only the final catalog rename
//! makes the appended suffixes visible. Ordinary writer recovery trims tails.
use super::super::{Policy, buffer, valid};
use super::*;
use crate::engine::MAX_REQUEST_BYTES;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Batch {
    table: String,
    rows: Vec<Row>,
}

pub(crate) fn bulk_import(args: &[String], mut input: impl Read) -> Result<serde_json::Value> {
    let [root, id, period] = args else {
        return Err("expected ROOT DATASET PERIOD".into());
    };
    if !valid(id) {
        return Err("400 dataset id".into());
    }
    let period: u32 = period.parse().map_err(|_| "400 invalid period")?;
    let root = Path::new(root)
        .join(".datasets")
        .join(format!("dataset-{id}"));
    let dataset = Dataset::open(root, false, Policy::default())?;
    dataset.persist(false)?;
    let settings = &dataset.profile.settings;
    let monthly = settings
        .partition
        .as_deref()
        .ok_or("409 calendar storage required")?
        == "month";
    let mut next = (**dataset.state.lock().unwrap().index.as_ref().unwrap()).clone();
    next.link = None;
    next.record_publication(period);
    let mut tx = Transaction {
        root: &dataset.root,
        next,
        limit: settings.max_file_bytes,
        active: None,
        parked: None,
        new_shard: false,
    };
    let mut rows = 0u64;
    let mut bytes = vec![];
    let mut buffer = Buffer::default();
    loop {
        let mut size = [0; 4];
        input
            .read_exact(&mut size)
            .map_err(|_| "400 missing frame length or terminator")?;
        let n = u32::from_le_bytes(size) as usize;
        if n == 0 {
            if rows == 0 || input.read(&mut [0]).map_err(storage)? != 0 {
                return Err("400 empty import or trailing data".into());
            }
            break;
        }
        if n > MAX_REQUEST_BYTES {
            return Err("413 frame too large".into());
        }
        bytes.resize(n, 0);
        input
            .read_exact(&mut bytes)
            .map_err(|_| "400 truncated batch")?;
        let (table, data, logical) = if bytes.starts_with(b"BTC") {
            dataset.parse_columns(&bytes)?.0
        } else {
            let mut batch: Batch =
                serde_json::from_slice(&bytes).map_err(|_| "400 invalid batch")?;
            if !(1..=65536).contains(&batch.rows.len()) {
                return Err("400 invalid batch size".into());
            }
            dataset.validate(&batch.table, &mut batch.rows)?;
            let prepared = buffer::prepare(&dataset.plans[&batch.table], batch.rows, monthly)?;
            (batch.table, prepared, n)
        };
        let count = data.ticks().len();
        rows += count as u64;
        dataset.push_table(&mut buffer, &table, vec![], Some(data), count, logical);
        if buffer.count >= 65536 || buffer.bytes >= MAX_REQUEST_BYTES {
            drain(&dataset, &mut tx, &buffer, period)?;
            buffer = Buffer::default();
        }
    }
    drain(&dataset, &mut tx, &buffer, period)?;
    tx.next.commits = tx
        .next
        .commits
        .checked_add(1)
        .ok_or("503 container commit overflow")?;
    let index = tx.finish(false)?;
    sync_directory(&dataset.root).map_err(storage)?;
    Ok(
        json!({"accepted":rows, "period":period, "commits":index.commits, "container_bytes":index.bytes()}),
    )
}

fn drain(dataset: &Dataset, tx: &mut Transaction<'_>, buffer: &Buffer, period: u32) -> Result<()> {
    if buffer
        .chunks
        .values()
        .flatten()
        .any(|chunk| chunk.period != period)
    {
        return Err("400 batch outside import period".into());
    }
    write_batches(dataset, tx, buffer, false, false)
}
