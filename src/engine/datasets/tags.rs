//! Tags are roles on existing typed columns. Reuse the aggregate planner and
//! its snapshot, retention and cardinality checks for bounded value discovery.
use super::*;

impl Dataset {
    fn tag_keys(&self, table: &str) -> Result<BTreeSet<&str>> {
        let plan = self.plans.get(table).ok_or("400 unknown table")?;
        if let Some(keys) = self.profile.tags.get(table) {
            return Ok(keys.iter().map(String::as_str).collect());
        }
        // Older profiles already describe dimensions in their rollups.
        let mut keys = BTreeSet::new();
        if let Some(grouped) = &plan.grouped {
            for &i in &grouped.dimensions {
                keys.insert(plan.columns[i].0.as_str());
            }
        }
        if let Some((i, _, _)) = &plan.rollup {
            keys.insert(plan.columns[*i].0.as_str());
        }
        Ok(keys)
    }

    pub(super) fn resolve_tag_names(&self, body: &mut Value) -> Result<()> {
        // The tag. prefix can't collide with a legal physical column. Resolve
        // once before planning, without allocating a catalog for plain reads.
        let (mut allowed, mut table) = (None, None);
        if let Some(name) = body["table"].as_str() {
            table = self.plans.get_key_value(name).map(|(key, _)| key.as_str());
        }
        for key in ["group_by", "filters", "latest_by"] {
            if let Some(values) = body.get_mut(key).and_then(Value::as_array_mut) {
                for value in values {
                    let Some(name) = (if key == "filters" {
                        value.get_mut(0)
                    } else {
                        Some(value)
                    }) else {
                        continue;
                    };
                    if let Some(tag) = name.as_str().and_then(|s| s.strip_prefix("tag.")) {
                        if allowed.is_none() {
                            allowed = Some(self.tag_keys(table.ok_or("400 unknown table")?)?);
                        }
                        if !allowed.as_ref().unwrap().contains(tag) {
                            return Err("400 unknown tag".into());
                        }
                        *name = Value::String(tag.to_owned());
                    }
                }
            }
        }
        Ok(())
    }

    pub(super) fn discover_tags(&self, mut body: Value) -> Result<Value> {
        if body.get("tag").is_none() {
            if body == json!({}) {
                let mut tags = BTreeMap::new();
                for name in self.plans.keys() {
                    tags.insert(name, self.tag_keys(name)?);
                }
                return Ok(json!({"tags":tags}));
            }
            let table = body["table"].as_str().ok_or("400 table")?;
            if body != json!({"table":table}) {
                return Err("400 expected table and tag for value discovery".into());
            }
            return Ok(json!({"tags":self.tag_keys(table)?}));
        }
        let table = body["table"].as_str().ok_or("400 table")?;
        let key = body["tag"].as_str().ok_or("400 tag")?;
        if !self.tag_keys(table)?.contains(key) {
            return Err("400 unknown tag".into());
        }
        let (start, end, _) = self.plans[table].time.bounds(&body)?;
        let mut query = json!({
            "table":table, "group_by":[key], "aggregates":[["count","*"]],
            "start":start,"end":end,"origin":start,"interval":end-start
        });
        let options = body.as_object_mut().unwrap();
        if let Some(filters) = options.remove("filters") {
            query["filters"] = filters;
        }
        if options.keys().any(|k| {
            !matches!(
                k.as_str(),
                "table" | "tag" | "start" | "end" | "start_us" | "end_us"
            )
        }) {
            return Err("400 unsupported tag option".into());
        }
        let mut result = self.aggregate(&query, None)?;
        let values = result["rows"]
            .as_array_mut()
            .ok_or("503 missing groups")?
            .iter_mut()
            .map(|r| r[1].take())
            .filter(|v| !v.is_null())
            .collect::<Vec<_>>();
        let mut response = json!({});
        response["values"] = Value::Array(values);
        Ok(response)
    }
}
