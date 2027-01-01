//! Fixed-width batches for embedded clients. The on-disk format, writer lock,
//! backpressure and publication boundaries are shared with the JSON routes.
use super::*;
use crate::engine::{codec::adaptive::project, memory};

fn plan<'a, const N: usize>(dataset: &'a Dataset, table: &str) -> Result<&'a Plan> {
    let p = dataset.plans.get(table).ok_or("400 unknown table")?;
    if dataset.profile.settings.partition.is_none()
        || p.time.0 != 1_000_000
        || p.columns.len() - 1 != N
        || p.columns[1..]
            .iter()
            .any(|(_, kind)| kind != "double precision")
        || !p.required.iter().all(|v| *v)
    {
        return Err("400 expected continuous timestamp_us and required float64 fields".into());
    }
    Ok(p)
}

impl Store {
    pub(crate) fn append_f64<const N: usize>(
        &self,
        root: &Path,
        id: &str,
        table: &str,
        rows: &[(i64, [f64; N])],
    ) -> Result<()> {
        memory::admit("/ingest/batch")?;
        if !valid(id)
            || !(1..=63).contains(&N)
            || rows.is_empty()
            || rows.len() > 65536
            || std::mem::size_of_val(rows) > 8 << 20
        {
            return Err("400 invalid dense batch".into());
        }
        let dataset = {
            let mut catalog = self.catalog.datasets.lock().unwrap();
            if let Some(d) = catalog.get(id) {
                d.clone()
            } else {
                let d = Arc::new(Dataset::open(
                    root.join(".datasets").join(format!("dataset-{id}")),
                    false,
                    self.policy(id),
                )?);
                catalog.insert(id.to_owned(), d.clone());
                d
            }
        };
        let p = plan::<N>(&dataset, table)?;
        drop(dataset.admit_append(dataset.state.lock().unwrap())?);
        let monthly = dataset.profile.settings.partition.as_deref() == Some("month");
        if dataset.effective.durable_writes {
            let batch = rows
                .iter()
                .map(|(t, fields)| {
                    std::iter::once(Value::from(*t))
                        .chain(fields.iter().copied().map(Value::from))
                        .collect()
                })
                .collect();
            dataset.append(table, batch, std::mem::size_of_val(rows))?;
            self.wake();
            return Ok(());
        }
        let data = buffer::prepare_f64(p, rows, monthly)?;
        dataset.accept(
            table,
            Vec::new(),
            Some(data),
            rows.len(),
            std::mem::size_of_val(rows),
        )?;
        self.wake();
        Ok(())
    }

    pub(crate) fn committed_f64<const N: usize>(
        &self,
        root: &Path,
        id: &str,
        table: &str,
        start: i64,
        end: i64,
    ) -> Result<Vec<(i64, [f64; N])>> {
        memory::admit("/query")?;
        if !valid(id) || !(1..=63).contains(&N) || start < 0 || end <= start {
            return Err("400 invalid dense query".into());
        }
        let dataset = Dataset::open(
            root.join(".datasets").join(format!("dataset-{id}")),
            true,
            self.policy(id),
        )?;
        plan::<N>(&dataset, table)?;
        let state = dataset.state.lock().unwrap();
        if !state.generations.is_empty() {
            return Err("409 legacy dataset history".into());
        }
        let index = state
            .index
            .as_ref()
            .ok_or("409 calendar storage required")?;
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let mut output = Vec::new();
        let mut columns: [Vec<f64>; N] = std::array::from_fn(|_| Vec::new());
        index.blocks(&dataset.root, table, 0, start, end, |block, deleted, _| {
            let mut times = Vec::new();
            decoder.scan(
                project::Block::VerifiedContainer(block),
                N + 1,
                u64::MAX,
                |col, n, data| {
                    if col == 0 {
                        times = project::times(data, n);
                    } else {
                        project::floats(data, n, &mut columns[col - 1]);
                    }
                    Ok(())
                },
            )?;
            for (i, t) in times.into_iter().enumerate() {
                if !deleted.has(i) && t >= start && t < end {
                    if output.len() >= 65536
                        || (output.len() + 1) * std::mem::size_of::<(i64, [f64; N])>() > 8 << 20
                    {
                        return Err("400 narrow dense query".into());
                    }
                    let row: [f64; N] = std::array::from_fn(|j| columns[j][i]);
                    if !row.iter().all(|v| v.is_finite()) {
                        return Err("503 invalid float64 sample".into());
                    }
                    output.push((t, row));
                }
            }
            Ok(())
        })?;
        Ok(output)
    }
}
