use super::*;
impl Dataset {
    // On a cold snapshot find each key's last time using only two columns.
    // Codes are local to the frame. Resolve a key once per frame, even when
    // thousands of samples share it. Out-of-order rows must still use max.
    fn latest_start(
        &self,
        index: &Index,
        table: &str,
        plan: &Plan,
        col: usize,
        range: std::ops::Range<i64>,
    ) -> Result<i64> {
        let mut decoder = project::Decoder::new().map_err(storage)?;
        let mut tails = std::collections::HashMap::<Option<Vec<u8>>, i64>::new();
        let mut budget = 8usize << 20;
        index.blocks(
            &self.root,
            table,
            0,
            range.start,
            range.end,
            |bytes, deleted, _| {
                memory::admit("/query")?;
                let mut times = vec![];
                let mut update = |v: Option<&[u8]>, t: i64| -> Result<()> {
                    let key = v.map(<[u8]>::to_vec);
                    if let Some(old) = tails.get_mut(&key) {
                        *old = (*old).max(t);
                    } else {
                        if tails.len() >= 100000 {
                            return Err("400 narrow dataset query".into());
                        }
                        budget = budget
                            .checked_sub(v.map_or(0, <[u8]>::len))
                            .ok_or("413 reduce latest_by range")?;
                        tails.insert(key, t);
                    }
                    Ok(())
                };
                decoder.scan(
                    project::Block::VerifiedContainer(bytes),
                    plan.columns.len(),
                    1 | (1 << col),
                    |c, n, data| {
                        if c == 0 {
                            times = project::times(data, n);
                            return Ok(());
                        }
                        if let Some((dict, ids)) = project::byte_dictionary(data, n) {
                            let mut last = [None::<i64>; 128];
                            for (i, &id) in ids.iter().enumerate() {
                                let t = times[i];
                                if range.contains(&t) && !deleted.has(i) {
                                    let slot = &mut last[id as usize];
                                    *slot = Some(slot.map_or(t, |old| old.max(t)));
                                }
                            }
                            for (key, t) in dict.into_iter().zip(last) {
                                if let Some(t) = t {
                                    update(key, t)?;
                                }
                            }
                            return Ok(());
                        }
                        project::visit_bytes(data, n, |i, v| {
                            if range.contains(&times[i]) && !deleted.has(i) {
                                update(v, times[i])?;
                            }
                            Ok(())
                        })
                    },
                )
            },
        )?;
        Ok(tails.into_values().min().unwrap_or(range.start))
    }

    pub(super) fn latest_rows(
        &self,
        table: &str,
        plan: &Plan,
        range: std::ops::Range<i64>,
        cols: &mut Vec<usize>,
        col: usize,
        filters: Option<&Value>,
    ) -> Result<Vec<Row>> {
        let snap = self.snapshot(table);
        let width = cols.len();
        let mut ensure = |c| {
            cols.iter().position(|&x| x == c).unwrap_or_else(|| {
                cols.push(c);
                cols.len() - 1
            })
        };
        let time = ensure(0);
        let key = ensure(col);
        // Only a fully persisted, unfiltered snapshot is reusable. Historical
        // upper bounds must match, and widening the lower bound may add keys.
        let stable = snap.index.as_ref().filter(|_| {
            filters.is_none()
                && snap.paths.is_empty()
                && snap.active.is_empty()
                && snap.chunks.is_empty()
                && snap.frozen.is_none()
        });
        let mut start = range.start;
        if let Some(index) = stable {
            let hint = self
                .latest
                .lock()
                .unwrap()
                .as_ref()
                .filter(|h| {
                    h.table == table
                        && h.col == col
                        && h.start <= start
                        && h.end == range.end
                        && h.index.ptr_eq(&Arc::downgrade(index))
                })
                .map(|h| h.oldest);
            start = match hint {
                Some(oldest) => start.max(oldest),
                None => self.latest_start(index, table, plan, col, range.clone())?,
            };
        }
        let mut winners = BTreeMap::<Option<String>, Row>::new();
        let mut bytes = 0usize;
        self.projected(
            table,
            plan,
            &snap,
            start..range.end,
            cols,
            filters,
            &TimePage::default(),
            |_, row| {
                let k = row[key].as_str().map(str::to_owned);
                let size = |r: &Row| {
                    r.iter()
                        .map(|v| {
                            std::mem::size_of::<Value>()
                                + v.as_str().map_or_else(
                                    || {
                                        if v.is_array() || v.is_object() {
                                            v.to_string().len()
                                        } else {
                                            0
                                        }
                                    },
                                    str::len,
                                )
                        })
                        .sum::<usize>()
                };
                if let Some(old) = winners.get(&k) {
                    if old[time].as_i64() > row[time].as_i64() {
                        return Ok(());
                    }
                    bytes -= size(old);
                } else if winners.len() >= 100000 {
                    return Err("400 narrow dataset query".into());
                }
                bytes += size(&row);
                if bytes > 32 << 20 {
                    return Err("413 reduce latest_by range".into());
                }
                winners.insert(k, row);
                Ok(())
            },
        )?;
        if let Some(index) = stable
            && let Some(oldest) = winners.values().filter_map(|r| r[time].as_i64()).min()
        {
            *self.latest.lock().unwrap() = Some(Tail {
                index: Arc::downgrade(index),
                table: table.into(),
                col,
                end: range.end,
                start: range.start,
                oldest,
            });
        }
        Ok(winners
            .into_values()
            .map(|mut r| {
                r.truncate(width);
                r
            })
            .collect())
    }
}
