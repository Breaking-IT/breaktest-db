//! Replace a single grouped level without mutating any published shard.
//! The existing compact gate serializes catalog publication with flushes.
use super::super::repair;
use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    confirm: bool,
    consolidate_grouped: Level,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Level {
    table: String,
    period: u32,
    interval: i64,
}

impl Dataset {
    pub(super) fn consolidate_grouped(
        &self,
        index: &Index,
        bytes: &[u8],
    ) -> Result<serde_json::Value> {
        let request: Request =
            serde_json::from_slice(bytes).map_err(|_| "400 invalid consolidation request")?;
        if !request.confirm {
            return Err("400 compact confirmation required".into());
        }
        let Level {
            table,
            period,
            interval,
        } = request.consolidate_grouped;
        let plan = self.plans.get(&table).ok_or("400 unknown table")?;
        let grouped = plan
            .grouped
            .as_ref()
            .ok_or("400 grouped rollups required")?;
        let day = plan.time.0 * 86400;
        // Calendar boundaries must not split an output bucket across
        // independently maintained periods.
        if !grouped.measures.widths.contains(&interval)
            || day % interval != 0
            || grouped.measures.origin.rem_euclid(interval) != 0
        {
            return Err("400 expected configured UTC day-aligned grouped interval".into());
        }
        let parts = index.partitions.get(&period).ok_or("400 unknown period")?;
        if index.deferred.is_some() || parts.iter().any(|part| !part.deleted.is_empty()) {
            return Err("409 consolidate requires settled unmasked shards".into());
        }
        let raw = format!("{table}/0");
        let target = format!("#{table}/{interval}");
        let keys: std::collections::BTreeSet<_> =
            parts.iter().flat_map(|p| p.trees.keys()).collect();
        if !keys.contains(&raw) || !keys.contains(&target) {
            return Err("409 missing raw or grouped history".into());
        }
        // An earlier raw-only deletion can leave summaries outside the
        // surviving raw range even after ordinary compaction removes masks.
        let (lo, hi) = parts
            .iter()
            .flat_map(|p| [p.trees.get(&raw), p.trees.get(&target)])
            .flatten()
            .flatten()
            .fold((i64::MAX, 0), |(a, b), n| (a.min(n.lo), b.max(n.hi)));
        let monthly = self.profile.settings.partition.as_deref() == Some("month");
        if lo > hi
            || lo < 0
            || hi == i64::MAX
            || plan.time.period(lo, monthly)? != period
            || plan.time.period(hi, monthly)? != period
            || !index.clean(&table, lo, hi + 1)
            || index.retained(&table, lo, hi.saturating_add(interval))
        {
            return Err("409 incomplete raw period".into());
        }
        let view = Index {
            partitions: BTreeMap::from([(period, parts.clone())]),
            widths: index.widths.clone(),
            ..Default::default()
        };
        let mut next = index.clone();
        next.partitions.remove(&period);
        // append_block uses fresh replacement names for retired shard paths.
        for (i, p) in parts.iter().enumerate() {
            next.retired.push(p.name(period, i));
        }
        let mut tx = Transaction {
            root: &self.root,
            limit: self.profile.settings.max_file_bytes,
            next,
            active: None,
            parked: None,
            new_shard: false,
        };
        let mut raw_rows = 0u64;
        let mut summary_rows = 0u64;
        let mut covered = 0u64;
        let build = (|| -> Result<()> {
            let mut start = lo - lo % day;
            while start <= hi {
                let end = start.saturating_add(day);
                let (samples, summaries) = repair::rebuild_grouped(
                    self,
                    &view,
                    &table,
                    interval,
                    start..end,
                    |rows, edges| tx.block(period, &target, rows, &grouped.schema, edges),
                )?;
                covered += samples;
                summary_rows += summaries;
                start = end;
            }
            // Preserve all other streams byte for byte and in original
            // leaf order, even when the new shard boundaries differ.
            for key in keys {
                if key == &target {
                    continue;
                }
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
                        if key == &raw {
                            raw_rows += codec::adaptive::project::verified_rows(data)? as u64;
                        }
                        tx.append_indexed(
                            period,
                            key,
                            node.lo,
                            node.hi,
                            data,
                            edges,
                            node.totals.clone(),
                        )
                    },
                )?;
            }
            if covered != raw_rows || covered == 0 {
                return Err("503 incomplete raw coverage".into());
            }
            tx.close()
        })();
        if let Err(error) = build {
            drop(tx.active.take());
            if let Some(parts) = tx.next.partitions.get(&period) {
                for (i, p) in parts.iter().enumerate() {
                    let _ = fs::remove_file(self.root.join(p.name(period, i)));
                }
            }
            return Err(error);
        }
        let written: u64 = tx.next.partitions[&period].iter().map(|p| p.len).sum();
        let retired: u64 = parts.iter().map(|p| p.len).sum();
        self.publish_compaction(tx.next)?;
        Ok(
            json!({"period":period,"table":table,"interval":interval,"raw_rows":raw_rows,
            "summary_rows":summary_rows,"bytes_published":written,"bytes_retired":retired}),
        )
    }
}
