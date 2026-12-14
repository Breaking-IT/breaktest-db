use super::*;
pub fn columns() -> Vec<(String, String)> {
    [
        ("bucket", "timestamp with time zone"),
        ("run_id", "text"),
        ("transaction_name", "text"),
        ("sampler_name", "text"),
        ("mean_response_time", "numeric"),
        ("mean_latency", "numeric"),
        ("mean_connect_time", "numeric"),
        ("count", "bigint"),
        ("error_count", "bigint"),
        ("bytes_in", "bigint"),
        ("bytes_out", "bigint"),
    ]
    .into_iter()
    .map(|(a, b)| (a.into(), b.into()))
    .collect()
}
pub use crate::numeric::mean;
pub fn rows(raw: &[Row], cols: &[(String, String)]) -> Vec<Row> {
    let idx = |n: &str| cols.iter().position(|(c, _)| c == n).unwrap();
    let t = idx("time");
    let keyidx = [idx("run_id"), idx("transaction_name"), idx("sampler_name")];
    let measures = [
        idx("response_time"),
        idx("response_latency"),
        idx("response_connect_time"),
        idx("response_size"),
        idx("request_size"),
    ];
    let success = idx("success");
    let mut groups = BTreeMap::<Row, ([i64; 5], [i64; 5], i64, i64)>::new();
    for r in raw {
        let mut key = vec![Some(
            (i64v(r[t].as_ref().unwrap()).div_euclid(1_000_000) * 1_000_000)
                .to_be_bytes()
                .to_vec(),
        )];
        key.extend(keyidx.iter().map(|&i| r[i].clone()));
        let (sums, counts, count, errors) = groups.entry(key).or_default();
        *count += 1;
        if r[success].as_deref() == Some(&[0]) {
            *errors += 1
        }
        for (j, &i) in measures.iter().enumerate() {
            if let Some(v) = &r[i] {
                sums[j] += i32v(v) as i64;
                counts[j] += 1;
            }
        }
    }
    groups
        .into_iter()
        .map(|(mut k, (s, n, count, errors))| {
            for i in 0..3 {
                k.push(mean(s[i], n[i]))
            }
            k.push(Some(count.to_be_bytes().to_vec()));
            k.push(Some(errors.to_be_bytes().to_vec()));
            for i in 3..5 {
                k.push(if n[i] == 0 {
                    None
                } else {
                    Some(s[i].to_be_bytes().to_vec())
                })
            }
            k
        })
        .collect()
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn means() {
        assert_eq!(mean(1, 3).unwrap(), b"0.33333333333333333333");
        assert_eq!(mean(100, 1).unwrap(), b"100.0000000000000000");
        assert_eq!(mean(-1, 3).unwrap(), b"-0.33333333333333333333");
        assert_eq!(mean(0, 0), None);
    }
}
