//! Gather sparse output one column at a time. The streaming reader handles
//! dense blocks and oversized selections without duplicating large values.
use super::*;
use crate::engine::{codec::adaptive::project, selection::Picks};

pub(super) fn time_mask(data: &[u8], width: usize, range: TimeRange) -> Result<Vec<bool>> {
    let mut hits = vec![];
    project::Decoder::streaming().map_err(storage)?.scan(
        project::Block::Segment(data),
        width,
        1,
        |_, n, bytes| {
            hits = project::times(bytes, n)
                .into_iter()
                .map(|t| range.contains(t))
                .collect();
            Ok(())
        },
    )?;
    Ok(hits)
}

pub(super) fn gather(
    data: &[u8],
    columns: &segments::Schema,
    range: TimeRange,
    hits: &[bool],
) -> Result<Option<Vec<Row>>> {
    if hits.is_empty() || hits.len() > 8192 || columns.len() > 64 {
        return Ok(None);
    }
    let count = hits.iter().filter(|&&b| b).count();
    if count > 256 || count * columns.len() > 4096 || count * 3 > hits.len() {
        return Ok(None);
    }
    gather_columns(data, columns, range, hits, u64::MAX)
}

pub(in crate::engine::datasets) fn gather_columns(
    data: &[u8],
    columns: &segments::Schema,
    range: TimeRange,
    hits: &[bool],
    mask: u64,
) -> Result<Option<Vec<Row>>> {
    let width = (mask.count_ones() as usize).min(columns.len());
    let mut picks = Picks::new(hits.len());
    let mut budget = 256 * 1024usize;
    let mut overflow = false;
    // Keep per-column checksum validation even inside a verified container.
    let mut decoder = project::Decoder::streaming().map_err(storage)?;
    decoder.scan(
        project::Block::Segment(data),
        columns.len(),
        mask,
        |col, n, bytes| {
            if !hits.is_empty() && n != hits.len() {
                return Err(storage("invalid predicate length"));
            }
            if col == 0 {
                if hits.is_empty() {
                    picks = Picks::new(n);
                }
                for (i, time) in project::times(bytes, n).into_iter().enumerate() {
                    if (hits.is_empty() || hits[i]) && range.contains(time) {
                        let mut row = Vec::with_capacity(width);
                        row.push(json!(time));
                        picks.push(i, row);
                    }
                }
                return Ok(());
            }
            let kind = &columns[col].1;
            project::visit_cells(bytes, n, |i, value| {
                if !overflow && let Some(row) = picks.get(i) {
                    let size = value.map_or(0, <[u8]>::len);
                    if size > budget || kind == "json" {
                        overflow = true;
                    } else {
                        budget -= size;
                        row.push(segments::value(value.map(<[u8]>::to_vec), kind));
                    }
                }
                Ok(())
            })
        },
    )?;
    Ok((!overflow).then_some(picks.rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_rows_match_streaming_across_time_edges_and_nulls() {
        let schema = vec![
            ("time".into(), "timestamp with time zone".into()),
            ("sensor".into(), "text".into()),
            ("watts".into(), "double precision".into()),
            ("count".into(), "integer".into()),
            ("uptime".into(), "uint64".into()),
        ];
        let rows: Vec<crate::Row> = (0..513i32)
            .map(|i| {
                vec![
                    Some(i64::from(i / 2).to_be_bytes().to_vec()),
                    (i % 5 != 0).then(|| {
                        if i % 2 == 0 {
                            vec![]
                        } else {
                            b"sensor".to_vec()
                        }
                    }),
                    (i % 3 != 0).then(|| (-0.25 * f64::from(i)).to_be_bytes().to_vec()),
                    Some((i - 256).to_be_bytes().to_vec()),
                    Some((u64::MAX - i as u64).to_be_bytes().to_vec()),
                ]
            })
            .collect();
        let hits: Vec<_> = (0..rows.len()).map(|i| i % 7 == 0).collect();
        for adaptive in [false, true] {
            let mut data = vec![];
            if adaptive {
                codec::adaptive::write_block(&mut data, &rows, &schema, 1, true);
            } else {
                codec::write(&mut data, &rows, &schema, 1);
            }
            let mut expected = vec![];
            let mut i = 0;
            read_rows(&data, &schema, 0, None, |row| {
                if hits[i] && (14..245).contains(&row[0].as_i64().unwrap()) {
                    expected.push(row.clone());
                }
                i += 1;
                Ok(())
            })
            .unwrap();
            let result = gather(&data, &schema, TimeRange::new(14, 245), &hits)
                .unwrap()
                .unwrap();
            assert_eq!(result, expected);
            for mask in [1, 0b10101, 0b11011] {
                let projected =
                    gather_columns(&data, &schema, TimeRange::new(14, 245), &hits, mask)
                        .unwrap()
                        .unwrap();
                for (row, full) in projected.iter().zip(&expected) {
                    let want: Row = full
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| mask & (1 << i) != 0)
                        .map(|(_, v)| v.clone())
                        .collect();
                    assert_eq!(*row, want);
                }
                assert_eq!(projected.len(), expected.len());
                let dense = gather_columns(&data, &schema, TimeRange::new(14, 245), &[], mask)
                    .unwrap()
                    .unwrap();
                assert_eq!(dense.len(), (245 - 14) * 2);
            }
            *data.last_mut().unwrap() ^= 1;
            assert!(gather(&data, &schema, TimeRange::new(14, 245), &hits).is_err());
        }
    }
}

#[test]
fn selection_budgets_fall_back_without_emitting_partial_rows() {
    let schema = vec![
        ("time".into(), "timestamp with time zone".into()),
        ("sensor".into(), "text".into()),
    ];
    let rows: Vec<crate::Row> = (0..12i64)
        .map(|t| vec![Some(t.to_be_bytes().to_vec()), Some(vec![b'x'; 150_000])])
        .collect();
    let mut data = vec![];
    codec::adaptive::write_block(&mut data, &rows, &schema, 1, true);
    let range = TimeRange::new(1, 3);
    let hits = time_mask(&data, schema.len(), range).unwrap();
    assert_eq!(hits.iter().filter(|&&b| b).count(), 2);
    assert!(gather(&data, &schema, range, &hits).unwrap().is_none());
    assert!(
        gather(&data, &schema, range, &[true; 12])
            .unwrap()
            .is_none()
    );
    let mut times = Vec::new();
    read_matching(&data, &schema, 1, Some(3), &hits, |row| {
        times.push(row[0].as_i64().unwrap());
        Ok(())
    })
    .unwrap();
    assert_eq!(times, [1, 2]);
}
