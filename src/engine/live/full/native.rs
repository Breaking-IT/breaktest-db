//! Translate native batches into shared packed request records and statistics.
//! V2 extends series keys and adds sparse streams for metadata and transactions.
use super::*;
use bt_ingest::{Batch, Series};
mod cache;
pub(in crate::engine::live) use cache::Cache;

fn auxiliary(run: &str, name: &str, rows: &[Row]) -> Result<(Option<(i64, i64)>, usize)> {
    // requests_raw has a dedicated typed representation. JVM expansion is a
    // COPY writer feature, not part of the v1 Rust writer protocol.
    if !matches!(
        name,
        "transactions"
            | "requests_error"
            | "virtual_users"
            | "runtime_metrics"
            | "browser_screenshots"
    ) {
        return Err("400 unsupported native table".into());
    }
    let rules = &crate::schema::builtins()
        .get(name)
        .ok_or("400 unknown table")?
        .rules;
    let (mut first, mut last) = (i64::MAX, i64::MIN);
    let mut bytes = 0usize;
    for row in rows {
        if row.len() != rules.len() {
            return Err("400 wrong native column count".into());
        }
        bytes += 24 + row.len() * 24;
        for (idx, (cell, rule)) in row.iter().zip(rules).enumerate() {
            let Some(bytes_cell) = cell.as_deref() else {
                if rule.required || rule.run_id {
                    return Err("400 missing native field".into());
                }
                continue;
            };
            if rule.width.is_some_and(|width| bytes_cell.len() != width)
                || (rule.run_id && bytes_cell != run.as_bytes())
                || (rule.boolean && bytes_cell != [0] && bytes_cell != [1])
                || (rule.text && std::str::from_utf8(bytes_cell).is_err())
            {
                return Err("400 invalid native field".into());
            }
            bytes += bytes_cell.len();
            if idx == 0 {
                let t = i64v(bytes_cell);
                first = first.min(t);
                last = last.max(t);
            }
        }
    }
    Ok(((first <= last).then_some((first, last)), bytes))
}

#[derive(Clone, Copy)]
struct Resolved {
    id: i32,
    label: u32,
    chart_id: i32,
    success: bool,
}

pub(in crate::engine::live) fn decode_native(
    run: &str,
    wire: &[u8],
    local: Option<&Batch>,
    cache: Option<(&Cache, usize)>,
) -> Result<(String, Decoded)> {
    let _profile = crate::engine::profile::span("full_decode");
    if wire.len() > FULL_WIRE {
        return Err("413 batch budget".into());
    }
    std::panic::catch_unwind(|| {
        crate::engine::memory::allocation(64 * 1024 * 1024);
        // Both paths validate sizes and dictionary references. Use the same
        // logical payload so a retry can be recompressed. The leading 0xff
        // cannot start a COPY receipt's UTF-8 multipart boundary.
        let remote;
        let mut frame = None;
        let (series, requests, metadata, hash, tables, mut tag_sets) = match local {
            Some(batch) => (
                &batch.series,
                &batch.requests,
                &batch.metadata,
                bt_ingest::digest(batch)?,
                batch.tables.clone(),
                batch
                    .tag_sets
                    .iter()
                    .map(|tags| serde_json::to_vec(tags).unwrap())
                    .collect(),
            ),
            None => {
                let f = bt_ingest::Frame::new(wire)?;
                let hash = f.digest;
                let probe = cache.filter(|(cache, source)| f.tagged() && cache.probe(*source));
                if let Some((cache, source)) = probe
                    && let Some(d) = cache.hit(run, source, &f)
                {
                    return Ok((receipt(hash), d));
                }
                remote = f.project(|pairs| serde_json::to_vec(pairs).unwrap())?;
                if probe.is_some() {
                    frame = Some(f);
                }
                (
                    &remote.series,
                    &remote.requests,
                    &remote.metadata,
                    hash,
                    remote.tables,
                    remote.tag_sets,
                )
            }
        };
        let digest = receipt(hash);
        if series.iter().any(|s| s.run_id != run) {
            return Err("400 native run identity".into());
        }
        let mut d = empty(run, requests.len());
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for (mut name, mut rows) in tables {
            if name == "tagged_transactions" {
                let tagged = d.tables.entry(tags::TX.into()).or_default();
                let mut known = std::collections::HashSet::new();
                for row in &mut rows {
                    if row.len() != 9 {
                        return Err("400 tagged transaction width".into());
                    }
                    let bytes = row.pop().flatten().ok_or("400 missing transaction tags")?;
                    if !known.contains(&bytes) {
                        let pairs: bt_ingest::TagSet =
                            serde_json::from_slice(&bytes).map_err(|_| "400 transaction tags")?;
                        if pairs.is_empty()
                            || pairs.len() > 64
                            || pairs.windows(2).any(|p| p[0].0 >= p[1].0)
                            || pairs
                                .iter()
                                .any(|(k, v)| !bt_ingest::valid_tag_key(k) || v.len() > 1024)
                        {
                            return Err("400 invalid transaction tags".into());
                        }
                        known.insert(bytes.clone());
                    }
                    let mut extra = [0, 1, 2, 3, 4, 7].map(|i| row[i].clone()).to_vec();
                    extra.push(Some(bytes));
                    d.admission.aux_charge +=
                        216 + extra.iter().flatten().map(Vec::len).sum::<usize>();
                    if d.admission.aux_charge > FULL_DECODED {
                        return Err("413 transaction tag budget".into());
                    }
                    tagged.push(extra);
                }
                name = "transactions".into();
            }
            let (range, tbytes) = auxiliary(run, &name, &rows)?;
            d.admission.aux_charge += tbytes;
            *d.admission.table_bytes.entry(name.clone()).or_default() += tbytes;
            if let Some((a, b)) = range {
                lo = lo.min(a);
                hi = hi.max(b);
                d.admission
                    .ranges
                    .entry(name.clone())
                    .and_modify(|(x, y)| {
                        *x = (*x).min(a);
                        *y = (*y).max(b);
                    })
                    .or_insert((a, b));
            }
            match d.tables.entry(name) {
                std::collections::btree_map::Entry::Vacant(slot) => {
                    slot.insert(rows);
                }
                std::collections::btree_map::Entry::Occupied(mut slot) => {
                    slot.get_mut().extend(rows)
                }
            }
        }

        // One large tag set may be referenced by many series. Bound the
        // expansion before copying it into the temporary series keys.
        let mut expanded = 0usize;
        for s in series {
            if s.tag_set != 0 {
                expanded += tag_sets[s.tag_set as usize - 1].len();
                if expanded > 16 << 20 {
                    return Err("413 expanded tag budget".into());
                }
            }
        }
        if !metadata.is_empty() {
            let rows = d.tables.entry(tags::METADATA.into()).or_default();
            for (index, fields) in metadata {
                let r = &requests[*index as usize];
                let s = &series[r.series as usize];
                let data = serde_json::to_vec(
                    &fields
                        .iter()
                        .map(|(k, v)| (k, v))
                        .collect::<BTreeMap<_, _>>(),
                )
                .unwrap();
                d.admission.aux_charge +=
                    240 + run.len() + s.sampler.len() + s.location.len() + data.len();
                if d.admission.aux_charge > FULL_DECODED {
                    return Err("413 metadata budget".into());
                }
                rows.push(vec![
                    i64cell(r.time),
                    Some(run.as_bytes().to_vec()),
                    Some(s.sampler.as_bytes().to_vec()),
                    Some(s.location.as_bytes().to_vec()),
                    i32cell(r.elapsed),
                    Some(data),
                    None,
                    None,
                    i32cell(*index as i32),
                ]);
            }
        }
        // Separate worker dictionaries may contain the same series. Resolve
        // each distinct index once, in request order just like COPY.
        // The hot request loop reads only this compact resolution, not
        // five String descriptors and a second dependent lookup per point.
        let mut by_key = HashMap::<&Series, Resolved, crate::engine::FxBuild>::default();
        // A series key includes the dictionary reference. In the common
        // one-to-one case, distinct indices are distinct keys by construction.
        let one_to_one = !tag_sets.is_empty()
            && series.len() == tag_sets.len()
            && series
                .iter()
                .enumerate()
                .all(|(i, s)| s.tag_set as usize == i + 1);
        if !one_to_one {
            by_key.reserve(series.len().min(requests.len()).min(4096));
        }
        let mut labels =
            HashMap::<(&String, &Option<String>), u32, crate::engine::FxBuild>::default();
        // Series vary by all tags, but the location chart uses only the
        // sampler/transaction label and location. Share a counter across
        // those variants before creating ordered chart keys.
        let single_location = series
            .first()
            .filter(|first| {
                series.iter().all(|s| s.location == first.location)
            })
            .map(|first| Some(first.location.as_bytes().to_vec()));
        let mut chart_ids = HashMap::<(u32, &str), i32, crate::engine::FxBuild>::default();
        let mut ids = vec![None; series.len()];
        // Keep only the most recent second per hot key. A late row goes
        // straight into the ordered map, so advancing never overwrites it.
        // Bound both caches independently of untrusted dictionary sizes.
        const HOT: usize = 256;
        let mut stats = Vec::<(i64, Stats)>::new();
        let mut locations = Vec::<(i64, (i64, i64))>::new();
        let mut numeric = BTreeMap::<(i64, i32), (i64, i64)>::new();
        let mut req_lo = i64::MAX;
        for r in requests {
            crate::engine::memory::row();
            req_lo = req_lo.min(r.time);
            lo = lo.min(r.time);
            hi = hi.max(r.time);
            let second = r.time.div_euclid(1_000_000);
            let start = second * 1_000_000;
            let index = r.series as usize;
            let Resolved {
                id,
                label,
                chart_id,
                success,
            } = *ids[index].get_or_insert_with(|| {
                let s = &series[index];
                let mut create = || {
                    let sampler = Some(s.sampler.as_bytes().to_vec());
                    let transaction = s.transaction.as_ref().map(|t| t.as_bytes().to_vec());
                    let label = *labels
                        .entry((&s.sampler, &s.transaction))
                        .or_insert_with(|| {
                            let label = d.labels.len() as u32;
                            if stats.len() < HOT {
                                stats.push((second, Stats::default()));
                            }
                            d.labels.push(vec![sampler.clone(), transaction.clone()]);
                            label
                        });
                    let mut key = Vec::with_capacity(7 + usize::from(s.tag_set != 0));
                    key.extend([
                        sampler,
                        transaction,
                        Some(vec![u8::from(s.success)]),
                        Some(s.code.as_bytes().to_vec()),
                        Some(s.location.as_bytes().to_vec()),
                        Some(run.as_bytes().to_vec()),
                    ]);
                    if s.tag_set != 0 {
                        let tags = &mut tag_sets[s.tag_set as usize - 1];
                        key.push(Some(if one_to_one {
                            std::mem::take(tags)
                        } else {
                            tags.clone()
                        }));
                    }
                    let id = d.series.len() as i32;
                    d.series_hash
                        .push(storage::live::key_hash(key.iter().map(Option::as_deref)));
                    d.series.push(key);
                    // Custom tags can split one sampler into many series. Keep the
                    // compact 24-byte location counters hot up to 96 KiB.
                    if single_location.is_none() && locations.len() < 4096 {
                        locations.push((start, (0, 0)));
                    }
                    let chart_id = if tag_sets.is_empty() || single_location.is_some() {
                        id
                    } else {
                        *chart_ids.entry((label, s.location.as_str())).or_insert(id)
                    };
                    Resolved {
                        id,
                        label,
                        chart_id,
                        success: s.success,
                    }
                };
                if one_to_one {
                    create()
                } else {
                    *by_key.entry(s).or_insert_with(create)
                }
            });
            let packed = storage::live::PackedRaw::new(
                r.time,
                id,
                [
                    Some(r.sent),
                    Some(r.received),
                    r.connect,
                    Some(r.latency),
                    Some(r.elapsed),
                ],
            );
            let group = match stats.get_mut(label as usize) {
                Some((time, group)) if second >= *time => {
                    if second != *time {
                        d.groups
                            .entry(*time)
                            .or_default()
                            .insert(label, std::mem::take(group));
                        *time = second;
                    }
                    group
                }
                _ => d
                    .groups
                    .entry(second)
                    .or_default()
                    .entry(label)
                    .or_default(),
            };
            group.add_values(packed.stats_values(), Some(success));

            // Native elapsed values are non-null. Fold chart preparation
            // into this pass instead of scanning the packed rows again.
            if single_location.is_none() {
                let loc = match locations.get_mut(chart_id as usize) {
                    Some((time, loc)) if start >= *time => {
                        if start != *time {
                            numeric.insert((*time, chart_id), std::mem::take(loc));
                            *time = start;
                        }
                        loc
                    }
                    _ => numeric.entry((start, chart_id)).or_default(),
                };
                loc.0 += i64::from(r.elapsed);
                loc.1 += 1;
            }
            d.packed.push(packed);
        }
        for (label, (second, group)) in stats.into_iter().enumerate() {
            d.groups
                .entry(second)
                .or_default()
                .insert(label as u32, group);
        }
        for (id, (time, loc)) in locations.into_iter().enumerate() {
            if loc.1 != 0 {
                numeric.insert((time, id as i32), loc);
            }
        }
        if !d.packed.is_empty() {
            d.admission.first_request = Some(req_lo);
        }
        if lo <= hi {
            d.admission.times = Some((lo, hi));
        }
        d.charts = chart_aggregates::finish_prepared(
            numeric,
            &d.series,
            d.tables.get("transactions").map_or(&[], Vec::as_slice),
        );
        if let Some(location) = single_location {
            d.single_location_charts(&location);
        }
        d.jvm = metric_charts::jvm_rows(d.tables.get("runtime_metrics").map_or(&[], Vec::as_slice));
        d.errors =
            error_groups::stream_rows(d.tables.get("requests_error").map_or(&[], Vec::as_slice));
        d.transactions =
            transaction_summary::prepare(d.tables.get("transactions").map_or(&[], Vec::as_slice));
        if let (Some((cache, source)), Some(f)) = (cache, frame)
            && f.tagged()
        {
            cache.remember(source, &f, &mut d, &ids);
        }
        Ok((digest, d))
    })
    .map_err(|_| "400 invalid native batch")?
}

#[cfg(test)]
mod tests {
    use super::*;
    use bt_ingest::Request;

    #[test]
    fn chart_groups_share_tagged_variants_and_keep_locations_and_statuses() {
        let mut batch = Batch::default();
        for (i, (location, success)) in [
            ("west", true),
            ("west", false),
            ("east", true),
            ("east", true),
        ]
        .into_iter()
        .enumerate()
        {
            batch
                .tag_sets
                .push(vec![("variant".into(), format!("λ-\"{i}\n"))]);
            batch.series.push(Series {
                run_id: "r".into(),
                location: location.into(),
                sampler: "checkout".into(),
                transaction: Some("pay".into()),
                success,
                tag_set: i as u32 + 1,
                ..Series::default()
            });
        }
        // Unsorted and split across second boundaries, like worker merges.
        for time in [900_000, 1_500_000, 200_000, 3_000_000, 1_100_000] {
            for id in 0..4 {
                batch.requests.push(Request {
                    time,
                    series: id,
                    elapsed: 100 + id as i32,
                    ..Request::default()
                });
            }
        }
        let wire = bt_ingest::encode(&batch).unwrap();
        let (receipt, decoded) = decode_native("r", &wire, None, None).unwrap();
        let (embedded, local) = decode_native("r", &[], Some(&batch), None).unwrap();
        assert_eq!(receipt, embedded);
        assert_eq!(decoded.series, local.series);
        assert_eq!(decoded.series.len(), 4);
        assert_eq!(decoded.labels.len(), 1);
        assert_eq!(decoded.charts.0.len(), 6);
        assert_eq!(
            decoded.charts,
            chart_aggregates::prepare(&decoded.packed, &decoded.series, &[])
        );
        assert_eq!(decoded.groups[&0][&0].errors, 2);
    }

    #[test]
    fn untagged_single_location_charts_merge_success_and_failure() {
        let mut batch = Batch::default();
        for success in [true, false] {
            batch.series.push(Series {
                run_id: "r".into(),
                location: "east".into(),
                sampler: "checkout".into(),
                success,
                ..Series::default()
            });
        }
        for time in [2_000_000, 900_000, 2_500_000] {
            for series in 0..2 {
                batch.requests.push(Request {
                    time, series, elapsed: 10 + series as i32, ..Request::default()
                });
            }
        }
        let wire = bt_ingest::encode(&batch).unwrap();
        let (_, d) = decode_native("r", &wire, None, None).unwrap();
        assert_eq!(d.charts, chart_aggregates::prepare(&d.packed, &d.series, &[]));
        assert_eq!(d.charts.0.values().copied().collect::<Vec<_>>(), [(21, 2), (42, 4)]);
    }

    #[test]
    fn native_hot_and_overflow_keys_match_reference_for_late_rows() {
        let mut batch = Batch::default();
        for i in 0..300 {
            batch.series.push(Series {
                run_id: "r".into(),
                location: "east".into(),
                sampler: format!("s{i}"),
                success: i % 2 == 0,
                ..Series::default()
            });
        }
        // A duplicate dictionary key, then a different series sharing its label.
        batch.series.push(batch.series[0].clone());
        batch.series.push(Series {
            success: false,
            location: "west".into(),
            ..batch.series[0].clone()
        });
        let mut expected = BTreeMap::<(i64, u32), Stats>::new();
        for (i, time) in [
            1_000_000, 1_000_010, 3_000_000, 999_999, 2_000_000, 4_000_000, 1_000_001, -1,
        ]
        .into_iter()
        .enumerate()
        {
            for (id, s) in batch.series.iter().enumerate() {
                let elapsed = (i + id) as i32;
                let label = if id >= 300 { 0 } else { id as u32 };
                let connect = (i % 2 == 0).then_some(-1);
                batch.requests.push(Request {
                    time,
                    series: id as u32,
                    elapsed,
                    connect,
                    latency: 5,
                    sent: 11,
                    received: 13,
                });
                expected
                    .entry((time.div_euclid(1_000_000), label))
                    .or_default()
                    .add_values(
                        [Some(elapsed), Some(5), connect, Some(13), Some(11)],
                        Some(s.success),
                    );
            }
        }
        let wire = bt_ingest::encode(&batch).unwrap();
        for local in [Some(&batch), None] {
            let (_, d) = decode_native("r", &wire, local, None).unwrap();
            assert_eq!(
                d.charts,
                chart_aggregates::prepare(&d.packed, &d.series, &[])
            );
            assert_eq!(
                d.groups.values().map(BTreeMap::len).sum::<usize>(),
                expected.len()
            );
            for (&(sec, label), group) in &expected {
                assert_eq!(
                    d.groups[&sec][&label].row(sec, label, true),
                    group.row(sec, label, true)
                );
            }
        }
    }

    #[test]
    fn native_and_copy_share_one_run_and_retry_history() {
        let root = std::env::temp_dir().join(format!("bt-native-ingest-{}", now_inc()));
        let admin = "a".repeat(48);
        let token = "b".repeat(48);
        let db = crate::Embedded::open(&root, admin.clone(), false).unwrap();
        let cfg = db
            .admin(
                "/runs/create",
                &json!({"run_id":"mixed","source_tokens":[token],"origin_us":0}),
            )
            .unwrap();
        let mut h = HashMap::from([
            ("authorization".to_owned(), format!("Bearer {token}")),
            (
                "x-incarnation".into(),
                cfg["incarnation"].as_str().unwrap().into(),
            ),
            ("x-sequence".into(), "1".into()),
            (
                "content-type".into(),
                "multipart/mixed; boundary=test-boundary".into(),
            ),
        ]);
        assert_eq!(
            db.dispatch("/runs/mixed/hello", &h, b"{}").unwrap()["native_v1"],
            true
        );
        let path = "/runs/mixed/ingest/batch";
        let copy = crate::engine::live::tests::full_batch("mixed", 17);
        db.dispatch(path, &h, &copy).unwrap();
        let mut b = Batch {
            series: vec![Series {
                run_id: "mixed".into(),
                location: "location".into(),
                transaction: Some("transaction_name".into()),
                sampler: "sampler_name".into(),
                success: true,
                code: "response_code".into(),
                tag_set: 0,
            }],
            requests: vec![Request {
                time: 17,
                series: 0,
                sent: 17,
                received: 17,
                connect: Some(17),
                latency: 17,
                elapsed: 17,
            }],
            tables: vec![],
            ..Batch::default()
        };
        // Feed identical auxiliary rows, including nullable columns and UUIDs.
        crate::wire::visit(
            &copy,
            "test-boundary",
            "mixed",
            FULL_DECODED,
            FULL_WINDOW_LOG,
            |name, cells| {
                if name != "requests_raw" {
                    b.tables.push((
                        name.into(),
                        vec![cells.iter().map(|c| c.map(<[u8]>::to_vec)).collect()],
                    ));
                }
            },
        );
        h.remove("content-type");
        assert!(
            db.ingest_typed(path, &h, &b)
                .unwrap_err()
                .starts_with("409 conflicting")
        );
        h.insert("x-sequence".into(), "2".into());
        let mut bad = b.clone();
        bad.series[0].run_id = "wrong".into();
        assert!(
            db.ingest_typed(path, &h, &bad)
                .unwrap_err()
                .starts_with("400")
        );
        bad = b.clone();
        bad.tables[0].1[0][0] = Some(vec![0]);
        assert!(
            db.ingest_typed(path, &h, &bad)
                .unwrap_err()
                .starts_with("400")
        );
        bad = b.clone();
        bad.requests[0].series = 1;
        assert!(
            db.ingest_typed(path, &h, &bad)
                .unwrap_err()
                .starts_with("400")
        );
        let mut wrong = h.clone();
        wrong.insert("authorization".into(), "Bearer wrong".into());
        assert!(
            db.ingest_typed(path, &wrong, &b)
                .unwrap_err()
                .starts_with("403")
        );
        h.insert("x-watermark-us".into(), "bad".into());
        assert!(
            db.ingest_typed(path, &h, &b)
                .unwrap_err()
                .starts_with("400")
        );
        h.remove("x-watermark-us");
        assert_eq!(db.ingest_typed(path, &h, &b).unwrap()["duplicate"], false);
        h.insert("content-type".into(), bt_ingest::CONTENT_TYPE.into());
        let body = bt_ingest::encode(&b).unwrap();
        let mut encoder = bt_ingest::Encoder::default();
        let plain = encoder.encode_plain(&b).unwrap();
        assert_eq!(db.dispatch(path, &h, plain).unwrap()["duplicate"], true);
        assert_eq!(db.dispatch(path, &h, &body).unwrap()["duplicate"], true);
        bad = b.clone();
        bad.requests[0].elapsed += 1;
        assert!(
            db.ingest_typed(path, &h, &bad)
                .unwrap_err()
                .starts_with("409 conflicting")
        );
        h.insert("x-sequence".into(), "3".into());
        h.insert("x-watermark-us".into(), "1000000".into());
        assert!(
            db.dispatch(path, &h, &body[..body.len() - 1])
                .unwrap_err()
                .starts_with("400")
        );
        assert_eq!(
            db.dispatch(path, &h, &body).unwrap()["watermark_us"],
            1000000
        );
        db.dispatch("/runs/mixed/finish", &h, b"").unwrap();
        db.admin("/runs/mixed/prepare-finalize", &json!({}))
            .unwrap();
        db.admin("/runs/mixed/finalize", &json!({})).unwrap();
        drop(db);
        let db = crate::Embedded::open(&root, admin, false).unwrap();
        for table in [
            "requests_raw",
            "transactions",
            "virtual_users",
            "runtime_metrics",
            "requests_error",
        ] {
            let r = db
                .admin(
                    "/runs/mixed/query",
                    &json!({"table":table,"start_us":0,"end_us":1000000,"limit":10}),
                )
                .unwrap();
            let rows = r["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 3, "{table}");
            assert!(rows.iter().all(|row| row == &rows[0]), "{table}: {rows:?}");
        }
        let r = db
            .admin(
                "/runs/mixed/query",
                &json!({"table":"requests_aggregated_1s","start_us":0,"end_us":1000000}),
            )
            .unwrap();
        assert_eq!(r["rows"][0][3], 3);
        drop(db);
        fs::remove_dir_all(&root).unwrap();
    }
}

fn empty(run: &str, count: usize) -> Decoded {
    let mut d = Decoded {
        binding: None,
        tables: BTreeMap::new(),
        labels: vec![],
        admission: Admission::default(),
        series: vec![],
        series_hash: vec![],
        packed: Vec::with_capacity(count),
        groups: BTreeMap::new(),
        charts: Default::default(),
        jvm: vec![],
        errors: vec![],
        transactions: Default::default(),
    };
    d.admission.run = run.to_owned();
    d
}
fn receipt(hash: [u8; 32]) -> String {
    hex::encode(
        Sha256::new()
            .chain_update(b"\xffnative-v1")
            .chain_update(hash)
            .finalize(),
    )
}
