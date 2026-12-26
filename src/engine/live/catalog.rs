//! BreakTest COPY contracts and read-only views.
use crate::engine::schema::{Kind, Registry, WireRule};
pub(in crate::engine) fn register(registry: &mut Registry) {
    let wire: serde_json::Value =
        serde_json::from_str(include_str!("wire-schema.json")).expect("run schema");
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
        super::monitoring::columns(),
    );
    registry.add(
        "requests_aggregated_1s",
        Kind::RunView,
        super::columns(REQUEST_VIEW),
    );
    #[cfg(feature = "server")]
    {
        use crate::engine::monitor_store as monitor;
        for stream in &crate::engine::host_metrics::STREAMS {
            registry
                .add(
                    stream.name,
                    Kind::Host,
                    crate::engine::columns(stream.columns),
                )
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
}
/// Default query shape. Compact and metric-specific projections have separate layouts.
pub(in crate::engine) const REQUEST_VIEW: &[(&str, &str)] = &[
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
