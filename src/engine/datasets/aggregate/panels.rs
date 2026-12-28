//! Fuse compatible panels and expose zero-copy views by column index.
use super::*;

struct Remaining(usize);
impl std::io::Write for Remaining {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(data.len())
            .ok_or_else(|| std::io::Error::other(LIMIT))?;
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Dataset {
    pub(super) fn panels(&self, q: &Value, wire: Option<&mut Vec<u8>>) -> Result<Value> {
        let mut base = q.clone();
        let obj = base.as_object_mut().unwrap();
        let timeout = match obj.remove("timeout_ms") {
            Some(v) => v
                .as_u64()
                .filter(|v| (1..=30000).contains(v))
                .ok_or("400 invalid timeout_ms")?,
            None => 30000,
        };
        let deadline = Instant::now() + std::time::Duration::from_millis(timeout);
        let panels = obj.remove("panels").unwrap();
        let panels = panels
            .as_array()
            .filter(|v| (1..=8).contains(&v.len()))
            .ok_or("400 expected 1..8 panels")?;
        if obj.contains_key("aggregates")
            || obj.contains_key("format")
            || obj.contains_key("profile")
        {
            return Err("400 invalid dashboard option".into());
        }
        let prefix = 1 + q["group_by"].as_array().map_or(0, Vec::len);
        if prefix > 63 {
            return Err("400 too many dimensions".into());
        }
        let mut specs = vec![];
        let mut views = vec![];
        let mut total = 0;
        for panel in panels {
            let metrics = panel
                .as_array()
                .filter(|v| !v.is_empty())
                .ok_or("400 expected panel measures")?;
            total += metrics.len();
            if total > 64 {
                return Err("400 too many panel measures".into());
            }
            let mut view: Vec<_> = (0..prefix).collect();
            for m in metrics {
                let id = specs.iter().position(|v| v == m).unwrap_or_else(|| {
                    specs.push(m.clone());
                    specs.len() - 1
                });
                view.push(prefix + id);
            }
            views.push(view);
        }
        base["aggregates"] = Value::Array(specs);
        let mut result = self.execute(&base, None, None, Some(deadline))?;
        result["panels"] = json!(views);
        if result["rows"]
            .as_array()
            .is_some_and(|r| r.len() * result["columns"].as_array().unwrap().len() > MAX_CELLS)
        {
            return Err(LIMIT.into());
        }
        serde_json::to_writer(Remaining(MAX_PAYLOAD), &result).map_err(|_| LIMIT)?;
        if Instant::now() >= deadline {
            return Err("503 dashboard deadline exceeded".into());
        }
        finish_response(result, None, None, wire)
    }
}
