#![cfg(any(feature = "breaktest", not(feature = "generic")))]
use breaktest_db::schema::{Kind, builtins};
use sha2::{Digest, Sha256};

#[test]
fn catalog_matches_build_and_separates_inputs_from_views() {
    let registry = builtins();
    assert!(std::ptr::eq(registry, builtins()));
    assert_eq!(
        registry.datasets().count(),
        if cfg!(feature = "server") { 22 } else { 9 }
    );
    assert_eq!(
        registry
            .datasets()
            .filter(|s| s.kind == Kind::RunInput)
            .count(),
        7
    );
    assert_eq!(
        registry.get("requests_aggregated_1s").unwrap().kind,
        Kind::RunView
    );
    assert_eq!(
        registry.get("load_generator_metrics").unwrap().kind,
        Kind::RunTelemetry
    );
    assert!(registry.get("unknown").is_none());
    assert!(registry.get("monitor_error_hours").is_none());
    let raw = registry.get("requests_raw").unwrap();
    assert_eq!(raw.columns[11].name, "response_time");
    assert_eq!(raw.columns[11].data_type, "integer");
    assert_eq!(raw.columns[1].nullable, Some(false));
    assert_eq!(raw.columns[2].nullable, Some(true));
    if cfg!(feature = "server") {
        assert_eq!(registry.get("containers").unwrap().host_keys, [1, 3]);
        assert_eq!(
            registry.get("requests_raw_sm").unwrap().kind,
            Kind::Synthetic
        );
        assert_eq!(
            registry.get("requests_aggregated_1h_sm").unwrap().kind,
            Kind::SyntheticView
        );
    } else {
        assert!(registry.get("containers").is_none());
        assert!(registry.get("requests_raw_sm").is_none());
    }
}

// Pin the ordered public layouts independently of the files that define them.
// Review positional readers and older writers before updating either digest.
#[test]
fn positional_contract() {
    let mut run = Sha256::new();
    let mut monitoring = Sha256::new();
    for dataset in builtins().datasets() {
        let hash = match dataset.kind {
            Kind::RunInput | Kind::RunTelemetry | Kind::RunView => &mut run,
            _ => &mut monitoring,
        };
        hash.update(serde_json::to_vec(dataset).unwrap());
    }
    let digests = (
        hex::encode(run.finalize()),
        hex::encode(monitoring.finalize()),
    );
    assert_eq!(
        digests.0, "a5560ac470c27daf4443acd189f7132f704aed500ba8cd2464d72158013de4c6",
        "{digests:?}"
    );
    if cfg!(feature = "server") {
        assert_eq!(
            digests.1,
            "016cd4f6d45bb87ef8ff6eb0227a6c4fe7c246a3c11aece1bdcfabe2ecf6f337"
        );
    }
}
