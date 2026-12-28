use super::*;

impl Store {
    pub(crate) fn metrics(&self, root: &Path) -> Result<Value> {
        let mut counts = self.row_counts.try_lock().map_err(|_| "429 metrics busy")?;
        let mut datasets = BTreeMap::new();
        let parent = root.join(".datasets");
        if parent.try_exists().map_err(storage)? {
            for entry in fs::read_dir(parent).map_err(storage)? {
                let entry = entry.map_err(storage)?;
                let name = entry.file_name();
                let Some(id) = name
                    .to_str()
                    .and_then(|v| v.strip_prefix("dataset-"))
                    .filter(|id| valid(id))
                else {
                    continue;
                };
                let active = self.catalog.datasets.lock().unwrap().get(id).cloned();
                let result = match active {
                    Some(db) => db.metrics(&mut counts),
                    None => Dataset::open(entry.path(), true, Policy::default())
                        .and_then(|db| db.metrics(&mut counts)),
                };
                datasets.insert(
                    id.to_owned(),
                    result.unwrap_or_else(|_| json!({"unavailable":true})),
                );
            }
        }
        Ok(
            json!({"datasets":datasets,"influx_routes":self.influx_status(),"memory":crate::engine::memory::status(),"counters":crate::engine::operations::counters()}),
        )
    }
}

impl Dataset {
    fn metrics(&self, counts: &mut BTreeMap<String, u64>) -> Result<Value> {
        let state = self.state.lock().unwrap();
        let frozen = state.frozen.as_ref().map_or(0, |f| f.count);
        let buffered = state.active.count + frozen;
        let index = state.index.clone();
        let paths = state.generations.clone();
        let mut stats = json!({"pending_rows":buffered,"flushing_rows":frozen,"waiting_writers":state.waiting_for_space,
            "flush_failed":state.error.is_some(),"http_429_total":state.rejected,
            "generations":paths.len() as u64+index.as_ref().map_or(0,|i|i.commits),
            "container_bytes":index.as_ref().map_or(0,|i|i.bytes())});
        drop(state);
        let mut rows = 0;
        if let Some(i) = index {
            rows = i.live_rows(&self.root, counts)?;
        }
        let mut bytes = stats["container_bytes"].as_u64().unwrap();
        for path in paths {
            for table in self.plans.keys() {
                if let Some(segment) = raw_segment(&path, table)? {
                    rows += segments::row_count(&segment)?;
                }
            }
            bytes += directory_bytes(&path)?;
        }
        stats["bytes"] = json!(bytes);
        stats["committed_rows"] = json!(rows);
        stats["rows"] = json!(rows + buffered as u64);
        Ok(stats)
    }
}

fn directory_bytes(path: &Path) -> Result<u64> {
    let mut total = 0;
    for entry in fs::read_dir(path).map_err(storage)? {
        let entry = entry.map_err(storage)?;
        let ty = entry.file_type().map_err(storage)?;
        if ty.is_file() {
            total += entry.metadata().map_err(storage)?.len();
        } else if ty.is_dir() {
            total += directory_bytes(&entry.path())?;
        }
    }
    Ok(total)
}
