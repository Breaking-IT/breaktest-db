//! Immutable descriptors for built-in datasets. Only run COPY inputs have wire rules.
//! Dataset discovery here is for trusted Rust callers, not an authorization check.
use serde::Serialize;
use std::{collections::BTreeMap, sync::LazyLock};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Kind {
    RunInput,
    RunTelemetry,
    RunView,
    Host,
    Synthetic,
    SyntheticView,
}

#[derive(Debug, Serialize)]
pub struct Column {
    pub name: String,
    /// Native type name in the source definition.
    pub data_type: String,
    /// None when the source has no nullability declaration.
    pub nullable: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct Dataset {
    pub name: String,
    pub kind: Kind,
    /// Declaration order is significant for positional readers.
    pub columns: Vec<Column>,
    /// Host grouping keys, in order. Other datasets use specialized grouping.
    pub host_keys: Vec<usize>,
    #[serde(skip)]
    pub(crate) rules: Vec<WireRule>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WireRule {
    pub required: bool,
    pub run_id: bool,
    pub text: bool,
    pub boolean: bool,
    pub width: Option<usize>,
}

impl Dataset {
    pub(crate) fn layout(&self) -> Vec<(String, String)> {
        self.columns
            .iter()
            .map(|c| (c.name.clone(), c.data_type.clone()))
            .collect()
    }
}

#[derive(Default)]
pub struct Registry(BTreeMap<String, Dataset>);

impl Registry {
    pub fn get(&self, name: &str) -> Option<&Dataset> {
        self.0.get(name)
    }

    pub fn datasets(&self) -> impl Iterator<Item = &Dataset> {
        self.0.values()
    }

    fn add(&mut self, name: &str, kind: Kind, layout: Vec<(String, String)>) -> &mut Dataset {
        let columns = layout
            .into_iter()
            .map(|(name, data_type)| Column {
                name,
                data_type,
                nullable: None,
            })
            .collect();
        let std::collections::btree_map::Entry::Vacant(slot) = self.0.entry(name.into()) else {
            panic!("duplicate built-in dataset {name}");
        };
        slot.insert(Dataset {
            name: name.into(),
            kind,
            columns,
            host_keys: vec![],
            rules: vec![],
        })
    }
}

fn build() -> Registry {
    let mut registry = Registry::default();
    let wire: serde_json::Value =
        serde_json::from_str(include_str!("live/wire-schema.json")).expect("run schema");
    let tables = wire["fixture_manifest"]["tables"].as_object().unwrap();
    assert_eq!(
        tables.len(),
        wire["fingerprints"].as_object().unwrap().len()
    );
    for (name, table) in tables {
        assert!(wire["fingerprints"].get(name).is_some());
        let dataset = registry.add(name, Kind::RunInput, crate::cols(&wire, name));
        for (c, source) in dataset
            .columns
            .iter_mut()
            .zip(table["columns"].as_array().unwrap())
        {
            let required = match source["is_nullable"].as_str() {
                Some("NO") => true,
                Some("YES") => false,
                _ => panic!("missing nullability for {name}"),
            };
            c.nullable = Some(!required);
            dataset.rules.push(WireRule {
                required,
                run_id: c.name == "run_id",
                text: c.data_type == "text",
                boolean: c.data_type == "boolean",
                width: match c.data_type.as_str() {
                    "integer" => Some(4),
                    "bigint" | "timestamp with time zone" | "double precision" => Some(8),
                    "boolean" => Some(1),
                    "uuid" => Some(16),
                    "text" => None,
                    other => panic!("unsupported COPY type {other}"),
                },
            });
        }
    }
    registry.add(
        "load_generator_metrics",
        Kind::RunTelemetry,
        super::live::monitoring::columns(),
    );
    registry.add(
        "requests_aggregated_1s",
        Kind::RunView,
        super::columns(REQUEST_VIEW),
    );
    #[cfg(feature = "server")]
    {
        use super::monitor_store as monitor;
        for stream in &super::host_metrics::STREAMS {
            registry
                .add(stream.name, Kind::Host, super::columns(stream.columns))
                .host_keys = stream.keys.to_vec();
        }
        // Exclude private rollup state tables generated after the public definitions.
        for (name, layout) in monitor::schema()
            .iter()
            .take_while(|(n, _)| n != monitor::ERROR_HOURS)
        {
            let kind = if monitor::ROLLUPS.iter().any(|r| r.view == name) {
                Kind::SyntheticView
            } else {
                Kind::Synthetic
            };
            registry.add(name, kind, layout.clone());
        }
    }
    registry
}

/// Default query shape. Compact and metric-specific projections have separate layouts.
pub(super) const REQUEST_VIEW: &[(&str, &str)] = &[
    ("time", "bigint"),
    ("sampler_name", "text"),
    ("transaction_name", "text"),
    ("count", "bigint"),
    ("error_count", "bigint"),
    ("successful", "bigint"),
    ("sums", "json"),
    ("counts", "json"),
    ("min", "json"),
    ("max", "json"),
    ("all_histogram", "json"),
    ("success_histogram", "json"),
];

/// The same catalog serves embedded and service callers. Monitoring requires `server`.
pub fn builtins() -> &'static Registry {
    static REGISTRY: LazyLock<Registry> = LazyLock::new(build);
    &REGISTRY
}
