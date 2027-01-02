//! Exercise every documented InfluxDB 1.8 function family on the same pair
//! of integer observations (12, 900), one microsecond apart, on both readers.
use serde_json::Value;

pub fn catalog(table: &str, column: &str, read: impl Fn(&str) -> Value) {
    let check = |expression: &str, expected: f64| {
        let statement = format!("SELECT {} FROM {table}", expression.replace('@', column));
        let result = read(&statement);
        let x = result.as_array().unwrap().last().unwrap()[0]
            .as_f64()
            .unwrap_or_else(|| panic!("{statement}: {result}"));
        assert!(
            (x - expected).abs() < 1e-8,
            "{statement}: {result} expected {expected}"
        );
    };
    for (expr, value) in [
        ("COUNT(@)", 2.),
        ("COUNT(DISTINCT(@))", 2.),
        ("INTEGRAL(@,'1us')", 456.),
        ("MEAN(@)", 456.),
        ("MEDIAN(@)", 456.),
        ("MODE(@)", 12.),
        ("SPREAD(@)", 888.),
        ("STDDEV(@)", 888. / 2f64.sqrt()),
        ("SUM(@)", 912.),
        ("BOTTOM(@,1)", 12.),
        ("FIRST(@)", 12.),
        ("LAST(@)", 900.),
        ("MAX(@)", 900.),
        ("MIN(@)", 12.),
        ("PERCENTILE(@,0.95)", 855.6),
        ("TOP(@,1)", 900.),
        ("ABS(@ - 1000)", 100.),
        ("ACOS(@ / 900)", 0.),
        ("ASIN(@ / 900)", std::f64::consts::FRAC_PI_2),
        ("ATAN(@ / 900)", std::f64::consts::FRAC_PI_4),
        ("ATAN2(@,@)", std::f64::consts::FRAC_PI_4),
        ("CEIL(@ / 7)", 129.),
        ("COS(@ - 900)", 1.),
        ("CUMULATIVE_SUM(@)", 912.),
        ("DERIVATIVE(@,'1us')", 888.),
        ("DIFFERENCE(@)", 888.),
        ("ELAPSED(@,'1us')", 1.),
        ("EXP(@ - 900)", 1.),
        ("FLOOR(@ / 7)", 128.),
        ("LN(@ / 900)", 0.),
        ("LOG(@,30)", 2.),
        ("LOG2(@ / 450)", 1.),
        ("LOG10(@ / 9)", 2.),
        ("MOVING_AVERAGE(@,2)", 456.),
        ("NON_NEGATIVE_DERIVATIVE(@,'1us')", 888.),
        ("NON_NEGATIVE_DIFFERENCE(@)", 888.),
        ("POW(@,0.5)", 30.),
        ("ROUND(P95(@),2)", 855.6),
        ("SIN(@ - 900)", 0.),
        ("SQRT(@)", 30.),
        ("TAN(@ - 900)", 0.),
        ("HOLT_WINTERS(@,1,0)", 1788.),
        ("CHANDE_MOMENTUM_OSCILLATOR(@,1)", 100.),
        ("EXPONENTIAL_MOVING_AVERAGE(@,2)", 604.),
        ("DOUBLE_EXPONENTIAL_MOVING_AVERAGE(@,1)", 900.),
        ("TRIPLE_EXPONENTIAL_MOVING_AVERAGE(@,1)", 900.),
        ("TRIPLE_EXPONENTIAL_DERIVATIVE(@,1)", 7400.),
        ("KAUFMANS_EFFICIENCY_RATIO(@,1)", 1.),
        (
            "KAUFMANS_ADAPTIVE_MOVING_AVERAGE(@,1)",
            12. + 888. * 4. / 9.,
        ),
        ("RELATIVE_STRENGTH_INDEX(@,1)", 100.),
    ] {
        check(expr, value)
    }
    let sample = read(&format!("SELECT SAMPLE({column},1) FROM {table}"));
    assert_eq!(sample.as_array().unwrap().len(), 1);
    assert!(matches!(sample[0][0].as_i64(), Some(12 | 900)));
}
