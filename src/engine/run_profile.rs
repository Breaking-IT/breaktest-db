//! Resolve application-owned bounded datasets at provisioning time only.
//! A native adapter is an ABI: changing column order, type or nullability
//! requires a compatible reader and writer, not a best-effort projection.
use super::schema::{Kind, builtins};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn compact_default() -> bool { true }

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    run_id: String,
    source_tokens: Vec<String>,
    origin_us: i64,
    profile: Profile,
    #[serde(default)]
    run_tags: BTreeMap<String, String>,
    #[serde(default)]
    tag_rollups: bool,
    #[serde(default = "compact_default")]
    compact_request_columns: bool,
    tag_rollup_by: Option<Vec<String>>,
    tag_rollup_us: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Profile {
    version: u32,
    lifecycle: String,
    adapter: String,
    settings: Settings,
    // Column name, native type, nullable. Vector order is the COPY order.
    tables: BTreeMap<String, Vec<(String, String, bool)>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    block_seconds: i64,
    pub block_buffer_bytes: u64,
    pub checkpoint_ms: u64,
    pub checkpoint_exposure_bytes: u64,
    pub grace_ms: u64,
    #[serde(default)]
    producer_timeout_ms: u64,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            block_seconds: 10,
            block_buffer_bytes: 512 << 20,
            checkpoint_ms: 10000,
            checkpoint_exposure_bytes: 512 << 20,
            grace_ms: 2000,
            producer_timeout_ms: 0,
        }
    }
}

impl Profile {
    fn resolve(self) -> Result<Settings, String> {
        if self.version != 1 || self.lifecycle != "bounded" || self.adapter != "breaktest-db-v1" {
            return Err("400 unsupported bounded profile".into());
        }
        let inputs = || builtins().datasets().filter(|d| d.kind == Kind::RunInput);
        if self.tables.len() != inputs().count()
            || !inputs().all(|dataset| {
                self.tables.get(&dataset.name).is_some_and(|layout| {
                    layout.len() == dataset.columns.len()
                        && layout
                            .iter()
                            .zip(&dataset.columns)
                            .all(|((name, ty, nullable), c)| {
                                name == &c.name
                                    && ty == &c.data_type
                                    && Some(*nullable) == c.nullable
                            })
                })
            })
        {
            return Err("400 incompatible run input layout".into());
        }
        let settings = self.settings;
        if !super::storage::live::BLOCK_SECONDS.contains(&settings.block_seconds)
            || !(1024..=512 << 20).contains(&settings.block_buffer_bytes)
            || !(1024..=512 << 20).contains(&settings.checkpoint_exposure_bytes)
            || !(100..=3_600_000).contains(&settings.checkpoint_ms)
            || settings.grace_ms > 60_000
        {
            return Err("400 invalid run settings".into());
        }
        Ok(settings)
    }
}

/// Keep exactly the legacy persisted representation. Only recognized
/// execution settings survive this boundary. Retention belongs to the caller.
pub(super) fn compile(bytes: &[u8]) -> Result<(Value, Settings), String> {
    let request: Create =
        serde_json::from_slice(bytes).map_err(|_| "400 invalid profile request")?;
    let settings = request.profile.resolve()?;
    let mut config = json!({"run_id":request.run_id,"source_tokens":request.source_tokens,
                      "origin_us":request.origin_us,"block_seconds":settings.block_seconds});
    if !request.run_tags.is_empty() {
        config["run_tags"] = json!(request.run_tags);
    }
    config["compact_request_columns"] = json!(request.compact_request_columns);
    if request.tag_rollups {
        config["tag_rollups"] = json!(true);
    }
    if let Some(keys) = request.tag_rollup_by {
        config["tag_rollup_by"] = json!(keys);
    }
    if let Some(width) = request.tag_rollup_us {
        config["tag_rollup_us"] = json!(width);
    }
    if settings.producer_timeout_ms != 0 {
        config["producer_timeout_ms"] = json!(settings.producer_timeout_ms);
    }
    Ok((config, settings))
}
