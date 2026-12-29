//! Repack small historical raw blocks off the flush path. A pinned index
//! protects the source. Recheck the entire period before swapping the roots.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

impl Dataset {
    pub(in crate::engine::datasets) fn compact_closed(&self) -> Result<()> {
        let limit = self.effective.auto_compact_after;
        if limit == 0 || self.profile.settings.partition.as_deref() != Some("month") {
            return Ok(());
        }
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(storage)?;
        let current = super::super::time::Time(1).period(now.as_secs() as i64, true)?;
        let (index, period) = {
            let mut state = self.state.lock().unwrap();
            let Some(index) = state.index.clone() else {
                return Ok(());
            };
            if !state.generations.is_empty() || index.deferred.is_some() || state.error.is_some() {
                return Ok(());
            }
            let Some((&period, _)) = index.partitions.range(..current).find(|(p, parts)| {
                let count = index.publications(**p);
                count > limit
                    && state
                        .compact_attempts
                        .get(p)
                        .is_none_or(|last| count.saturating_sub(*last) >= limit)
                    && parts.iter().all(|part| part.deleted.is_empty())
            }) else {
                return Ok(());
            };
            // Avoid repeatedly rewriting incompressible periods on every tick.
            state
                .compact_attempts
                .insert(period, index.publications(period));
            (index, period)
        };
        let stage = self.root.join(".reblock");
        if stage.try_exists().map_err(storage)? {
            if !fs::symlink_metadata(&stage).map_err(storage)?.is_dir() {
                return Err(storage("invalid compaction staging directory"));
            }
            Index::discard_unpublished(&stage, &Default::default())?;
            fs::remove_dir(&stage).map_err(storage)?;
        }
        fs::create_dir(&stage).map_err(storage)?;
        let result = self.reblock(&index, period, &stage);
        let _ = Index::discard_unpublished(&stage, &Default::default());
        let _ = fs::remove_dir(&stage);
        result
    }

    pub(super) fn reblock(&self, index: &Index, period: u32, stage: &Path) -> Result<()> {
        let parts = &index.partitions[&period];
        let view = Index {
            partitions: BTreeMap::from([(period, parts.clone())]),
            widths: index.widths.clone(),
            ..Default::default()
        };
        let mut tx = Transaction {
            root: stage,
            limit: self.profile.settings.max_file_bytes,
            next: Index {
                schema: index.schema.clone(),
                ..Default::default()
            },
            active: None,
            parked: None,
            new_shard: false,
        };
        let keys: std::collections::BTreeSet<_> =
            parts.iter().flat_map(|p| p.trees.keys()).collect();
        for key in keys {
            let raw = key.strip_suffix("/0").and_then(|name| self.plans.get(name));
            let mut rows = vec![];
            let mut bytes = 0;
            // Appended columns never change the exact totals of older ones.
            let copy = |tx: &mut Transaction, data: &[u8], node: &Node, edges: &[u8]| {
                let totals = node.totals.clone();
                tx.append_indexed(period, key, node.lo, node.hi, data, edges, totals)
            };
            let limit = self.profile.settings.max_block_rows;
            view.walk(
                &self.root,
                key,
                0,
                i64::MAX,
                None,
                true,
                ReadMode::Full,
                None,
                |_, _, _| true,
                |data, _, _, node, edges| {
                    let Some(plan) = raw else {
                        return copy(&mut tx, data, node, edges);
                    };
                    if rows.is_empty() && codec::adaptive::project::verified_rows(data)? >= limit {
                        return copy(&mut tx, data, node, edges);
                    }
                    let mut result = Ok(());
                    codec::read_stream(data, |row| {
                        if result.is_err() {
                            return;
                        }
                        bytes += 8 + row
                            .iter()
                            .map(|v| 4 + v.as_ref().map_or(0, Vec::len))
                            .sum::<usize>();
                        rows.push(row);
                        if rows.len() >= limit || bytes >= 4 << 20 {
                            result = tx.raw_block(period, key, &rows, &plan.columns);
                            rows.clear();
                            bytes = 0;
                        }
                    });
                    result
                },
            )?;
            if !rows.is_empty() {
                tx.raw_block(period, key, &rows, &raw.unwrap().columns)?;
            }
        }
        tx.close()?;
        if tx.next.bytes() >= view.bytes() {
            return Ok(());
        }
        let mut replacements = tx
            .next
            .partitions
            .remove(&period)
            .ok_or("503 missing replacement")?;
        // Match selective maintenance lock order. Never apply a stale preview
        // (its addresses are offsets into the retired shards).
        let mut preview = self.preview.lock().unwrap();
        let _gate = self.flush.lock().unwrap();
        let mut next = {
            let mut state = self.state.lock().unwrap();
            let latest = state.index.as_ref().unwrap();
            if state.frozen.is_some()
                || state.error.is_some()
                || latest.deferred.is_some()
                || latest.partitions.get(&period) != Some(parts)
            {
                state.compact_attempts.remove(&period);
                return Ok(());
            }
            (**latest).clone()
        };
        for (i, part) in replacements.iter_mut().enumerate() {
            let name = replacement_name(next.commits, period, i);
            publish(stage.join(part.name(period, i)), self.root.join(&name)).map_err(storage)?;
            part.replacement = Some(name);
        }
        sync_directory(stage).map_err(storage)?;
        next.retired
            .extend(parts.iter().enumerate().map(|(i, p)| p.name(period, i)));
        next.partitions.insert(period, replacements);
        next.publications.insert(period, 1);
        *preview = None;
        self.state.lock().unwrap().compact_attempts.remove(&period);
        self.publish_compaction(next)
    }
}

impl Transaction<'_> {
    // Rebuilt raw blocks carry the same optional totals as flushed ones.
    fn raw_block(
        &mut self,
        period: u32,
        key: &str,
        rows: &[crate::Row],
        columns: &segments::Schema,
    ) -> Result<()> {
        let (min, max, data) = Self::encode_block(rows, columns);
        let totals = totals::encode(rows, columns);
        self.append_indexed(period, key, min, max, &data, &[], totals)
    }
}
