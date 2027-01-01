//! Deterministic fixtures in a private, disposable store. The browser uses
//! the same SQL, snapshot and profiling paths as an offline database.
use super::*;
pub(super) fn seed() -> Result<tempfile::TempDir> {
    let dir = tempfile::Builder::new()
        .prefix("breaktest-studio-")
        .tempdir()
        .map_err(|e| e.to_string())?;
    let db = Embedded::open(dir.path(), LOCAL_TOKEN.into(), false)?;
    let call = |op: &str, body: Value| db.admin(&format!("/datasets/observability/{op}"), &body);
    call(
        "create",
        json!({"version":1,"lifecycle":"continuous",
            "tables":{
                "requests":[["time","timestamp_ms",false],["service","text",false],["latency_ms","float64",false],["status","int32",false],["region","text",false]],
                "cpu":[["time","timestamp_ms",false],["host","text",false],["usage_pct","float64",false]],
                "memory":[["time","timestamp_ms",false],["used_mb","int32",false]],
                "throughput":[["time","timestamp_ms",false],["requests_per_sec","int32",false]]
            },"settings":{"flush_ms":60000,"flush_rows":5000,"flush_bytes":1048576},
            "grouped_rollups":{"requests":{"dimensions":["service"],"fields":["latency_ms"],"intervals":[60000]}}
        }),
    )?;
    let mut rows = vec![];
    let mut cpu = vec![];
    let mut memory = vec![];
    let mut throughput = vec![];
    for i in 0..121 {
        let t = 1767261600000i64 + 60000 * i;
        let x = i as f64;
        let bump = |center: f64, width: f64| (-((x - center) / width).powi(2)).exp();
        let load = 26. * bump(24., 5.) + 62. * bump(67., 4.) + 34. * bump(94., 9.);
        for (k, service) in ["checkout", "payments", "search"].iter().enumerate() {
            let a = k as f64;
            let wave = 7. * (x / 5.5 + a * 2.).sin()
                + 4. * (x / 2.1 - a).sin()
                + 3. * (x * 1.72 + a).cos()
                + 4. * (x * 13.4 + a * 7.).sin();
            let ms = 91. - a * 27. + wave + load * (1. - a * 0.28) + 18. * bump(49. + a * 4., 1.4);
            rows.push(json!([
                t,
                service,
                (ms * 10.).round() / 10.,
                if ms > 140. { 503 } else { 200 },
                "eu-west"
            ]));
        }
        cpu.push(json!([
            t,
            "api-01",
            ((36. + load * 0.7 + 5. * (x / 5.).cos()) * 10.).round() / 10.
        ]));
        memory.push(json!([t, 850 + i * 2 + (i * 11) % 23]));
        throughput.push(json!([t, 730 + (load * 13.) as i64 + (i * 31) % 89]));
    }
    for (table, data) in [
        ("requests", rows),
        ("cpu", cpu),
        ("memory", memory),
        ("throughput", throughput),
    ] {
        call("append", json!({"table":table,"rows":data}))?;
    }
    call("flush", json!({}))?;
    Ok(dir)
}
