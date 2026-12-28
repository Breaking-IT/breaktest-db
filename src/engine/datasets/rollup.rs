//! Optional format-3 calendar streams for ad hoc aggregates. Each field has
//! one independent BTC4 column. The atomic catalog publishes them with raw rows.
use super::{Result, buffer::Chunk, segments::Schema, time::Time};
mod accumulate;
pub(super) mod endpoints;
pub(super) use accumulate::Accumulator;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    fields: Vec<String>,
    #[serde(default)]
    intervals: Vec<i64>,
    #[serde(default)]
    intervals_us: Vec<i64>,
    #[serde(default)]
    origin: i64,
}

pub(super) struct Levels {
    pub fields: Vec<(usize, Kind)>,
    pub widths: Vec<i64>,
    pub origin: i64,
}

#[derive(Clone, Copy)]
pub(super) enum Kind {
    I16,
    I32,
    I64,
    U32,
    U64,
    F32,
    F64,
}

impl Spec {
    pub fn compile(&self, columns: &Schema, time: Time) -> Result<Levels> {
        // Time and row count occupy the other two BTC4 columns.
        if !(1..=62).contains(&self.fields.len())
            || self.intervals.is_empty() == self.intervals_us.is_empty()
        {
            return Err("400 invalid aggregate rollup fields or units".into());
        }
        let widths = if self.intervals.is_empty() {
            self.intervals_us
                .iter()
                .map(|&v| time.micros(v))
                .collect::<Result<Vec<_>>>()?
        } else {
            self.intervals.clone()
        };
        if !(1..=8).contains(&widths.len())
            || widths[0] <= 0
            || widths.windows(2).any(|p| p[0] >= p[1])
        {
            return Err("400 expected increasing positive aggregate rollup intervals".into());
        }
        let mut fields = vec![];
        for name in &self.fields {
            let col = columns
                .iter()
                .position(|(key, _)| key == name)
                .ok_or("400 unknown rollup field")?;
            if fields.iter().any(|&(c, _)| c == col) {
                return Err("400 duplicate rollup field".into());
            }
            let kind = match columns[col].1.as_str() {
                "smallint" => Kind::I16,
                "integer" => Kind::I32,
                "bigint" => Kind::I64,
                "uint32" => Kind::U32,
                "uint64" => Kind::U64,
                "real" => Kind::F32,
                "double precision" => Kind::F64,
                _ => return Err("400 numeric aggregate rollup field required".into()),
            };
            fields.push((col, kind));
        }
        Ok(Levels {
            fields,
            widths,
            origin: self.origin,
        })
    }
}

#[derive(Default)]
pub(super) struct Stats<T> {
    pub endpoints: endpoints::Pair,
    pub count: u64,
    // Float sums can continue the last committed accumulator. Counts and
    // extrema always describe only this fragment.
    pub prior: u64,
    pub sum: T,
    pub min: T,
    pub max: T,
}

impl<T: Copy + PartialOrd + std::ops::AddAssign> Stats<T> {
    fn push(&mut self, x: T, time: i64, data: &[u8]) {
        self.endpoints.observe(time, data, self.count == 0);
        self.sum += x;
        if self.count == 0 || x < self.min {
            self.min = x;
        }
        if self.count == 0 || x > self.max {
            self.max = x;
        }
        self.count += 1;
    }
}

pub(super) enum Partial {
    Integer(Stats<i128>),
    Float(Stats<f64>),
}

impl Kind {
    pub(super) fn empty(self) -> Partial {
        match self {
            Kind::F32 | Kind::F64 => Partial::Float(Stats::default()),
            _ => Partial::Integer(Stats::default()),
        }
    }

    pub(super) fn push(self, state: &mut Partial, time: i64, data: &[u8]) {
        match state {
            Partial::Integer(s) => s.push(
                match self {
                    Kind::I16 => i16::from_be_bytes(data.try_into().unwrap()) as i128,
                    Kind::I32 => i32::from_be_bytes(data.try_into().unwrap()) as i128,
                    Kind::I64 => i64::from_be_bytes(data.try_into().unwrap()) as i128,
                    Kind::U32 => u32::from_be_bytes(data.try_into().unwrap()) as i128,
                    Kind::U64 => u64::from_be_bytes(data.try_into().unwrap()) as i128,
                    _ => unreachable!(),
                },
                time,
                data,
            ),
            Partial::Float(s) => s.push(
                match self {
                    Kind::F32 => f32::from_be_bytes(data.try_into().unwrap()) as f64,
                    Kind::F64 => f64::from_be_bytes(data.try_into().unwrap()),
                    _ => unreachable!(),
                },
                time,
                data,
            ),
        }
    }

    pub fn decode(self, bytes: &[u8]) -> Result<Partial> {
        // Counts and accumulator components are big endian, including exact
        // integer sums beyond the range of a single signed or unsigned input.
        let mut src = bytes;
        fn take<const N: usize>(src: &mut &[u8]) -> Result<[u8; N]> {
            let (field, rest) = src.split_at_checked(N).ok_or("503 short rollup state")?;
            *src = rest;
            Ok(field.try_into().unwrap())
        }
        let count = u64::from_be_bytes(take(&mut src)?);
        let value = match self {
            Kind::F32 | Kind::F64 => Partial::Float(Stats {
                count,
                endpoints: Default::default(),
                sum: f64::from_be_bytes(take(&mut src)?),
                min: f64::from_be_bytes(take(&mut src)?),
                max: f64::from_be_bytes(take(&mut src)?),
                prior: if src.is_empty() {
                    0
                } else {
                    u64::from_be_bytes(take(&mut src)?)
                },
            }),
            _ => Partial::Integer(Stats {
                count,
                endpoints: Default::default(),
                sum: i128::from_be_bytes(take(&mut src)?),
                min: i128::from_be_bytes(take(&mut src)?),
                max: i128::from_be_bytes(take(&mut src)?),
                prior: 0,
            }),
        };
        if !src.is_empty() {
            return Err("503 invalid rollup state".into());
        }
        Ok(value)
    }
}

impl Partial {
    pub(super) fn encode(self, endpoints: &mut Vec<u8>) -> Vec<u8> {
        match self {
            Self::Float(s) => {
                s.endpoints.write(endpoints);
                let mut out = Vec::with_capacity(if s.prior == 0 { 32 } else { 40 });
                out.extend(s.count.to_be_bytes());
                for value in [s.sum, s.min, s.max] {
                    out.extend(value.to_be_bytes());
                }
                if s.prior != 0 {
                    out.extend(s.prior.to_be_bytes());
                }
                out
            }
            Self::Integer(s) => {
                s.endpoints.write(endpoints);
                let mut out = Vec::with_capacity(56);
                out.extend(s.count.to_be_bytes());
                for value in [s.sum, s.min, s.max] {
                    out.extend(value.to_be_bytes());
                }
                out
            }
        }
    }
}

struct Bucket {
    rows: i64,
    states: Vec<Partial>,
}

// Keep at most one accumulator per configured field and resolution in
// memory. Losing it on restart changes only which buckets need raw replay.
pub(super) type Tails = BTreeMap<String, Arc<Tail>>;
pub(super) struct Tail {
    period: u32,
    tick: i64,
    sums: Vec<(u64, f64)>,
}

impl Tail {
    fn from_bucket(period: u32, tick: i64, bucket: &Bucket) -> Self {
        let sums = bucket
            .states
            .iter()
            .map(|s| match s {
                Partial::Float(s) => (s.prior + s.count, s.sum),
                Partial::Integer(_) => (0, 0.),
            })
            .collect();
        Self { period, tick, sums }
    }
    fn resume(&self, bucket: &mut Bucket) {
        for (s, &(count, sum)) in bucket.states.iter_mut().zip(&self.sums) {
            if let Partial::Float(s) = s {
                s.prior = count;
                s.sum = sum;
            }
        }
    }
}

impl Levels {
    pub fn write(
        &self,
        name: &str,
        chunks: &[Arc<Chunk>],
        max_rows: usize,
        tails: &mut Tails,
        mut emit: impl FnMut(&str, &[crate::Row], &Schema, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let schema = self.schema();
        // Bound memory even for sparse data and a very wide table.
        let limit = max_rows.min((4 << 20) / (128 + 160 * self.fields.len()));
        for &width in &self.widths {
            let stream = format!("@{name}/{width}");
            let period = chunks[0].period;
            let mut tail = tails.remove(&stream);
            let phase = self.origin.rem_euclid(width);
            let mut groups = BTreeMap::new();
            let mut drain = |groups: &mut BTreeMap<i64, Bucket>, tail: &mut Option<Arc<Tail>>| {
                let (&time, bucket) = groups.last_key_value().unwrap();
                *tail = Some(Arc::new(Tail::from_bucket(period, time, bucket)));
                let mut edges = Vec::new();
                let rows: Vec<_> = std::mem::take(groups)
                    .into_iter()
                    .map(|(tick, bucket)| {
                        let mut row = vec![
                            Some(tick.to_be_bytes().to_vec()),
                            Some(bucket.rows.to_be_bytes().to_vec()),
                        ];
                        row.extend(
                            bucket
                                .states
                                .into_iter()
                                .map(|s| Some(s.encode(&mut edges))),
                        );
                        row
                    })
                    .collect();
                emit(&stream, &rows, &schema, &edges)
            };
            for chunk in chunks {
                for (i, &tick) in chunk.times().iter().enumerate() {
                    // A bucket straddling epoch zero can only be a raw edge.
                    let key = (tick - (tick - phase).rem_euclid(width)).max(0);
                    if groups.len() >= limit && !groups.contains_key(&key) {
                        drain(&mut groups, &mut tail)?;
                    }
                    let b = groups.entry(key).or_insert_with(|| {
                        let mut b = Bucket {
                            rows: 0,
                            states: self.fields.iter().map(|(_, kind)| kind.empty()).collect(),
                        };
                        if let Some(t) = &tail
                            && t.period == period
                            && t.tick == key
                        {
                            t.resume(&mut b);
                        }
                        b
                    });
                    b.rows += 1;
                    for (&(col, kind), state) in self.fields.iter().zip(&mut b.states) {
                        if let Some(cell) = chunk.cell(col, i) {
                            kind.push(state, tick, cell);
                        }
                    }
                }
            }
            if !groups.is_empty() {
                drain(&mut groups, &mut tail)?;
            }
            if let Some(t) = tail {
                tails.insert(stream, t);
            }
        }
        Ok(())
    }
}

/// Format 4 keeps dimensioned fragments separate from the global summaries.
/// The two streams may use different measures and resolutions.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GroupedSpec {
    dimensions: Vec<String>,
    #[serde(flatten)]
    measures: Spec,
}

pub(super) struct GroupedLevels {
    pub dimensions: Vec<usize>,
    pub measures: Levels,
    pub(super) schema: Schema,
}

pub(super) fn dimensions(names: &[String], columns: &Schema) -> Result<Vec<usize>> {
    if names.is_empty() || names.len() > 62 {
        return Err("400 expected grouping dimensions".into());
    }
    let mut keys = Vec::new();
    for name in names {
        let i = columns
            .iter()
            .position(|(key, _)| key == name)
            .ok_or("400 unknown dimension")?;
        if keys.contains(&i)
            || !matches!(
                columns[i].1.as_str(),
                "text"
                    | "boolean"
                    | "uuid"
                    | "uuid_v7"
                    | "smallint"
                    | "integer"
                    | "bigint"
                    | "uint32"
                    | "uint64"
            )
        {
            return Err("400 invalid or duplicate dimension".into());
        }
        keys.push(i);
    }
    Ok(keys)
}

impl GroupedSpec {
    pub fn compile(&self, columns: &Schema, time: Time) -> Result<GroupedLevels> {
        let dimensions = dimensions(&self.dimensions, columns)?;
        let measures = self.measures.compile(columns, time)?;
        if 2 + dimensions.len() + measures.fields.len() > 64 {
            return Err("400 grouped rollup exceeds block width".into());
        }
        let mut schema = vec![
            ("time".into(), "timestamp with time zone".into()),
            ("rows".into(), "bigint".into()),
        ];
        schema.extend(dimensions.iter().map(|&i| columns[i].clone()));
        schema.extend(
            measures
                .fields
                .iter()
                .map(|(i, _)| (i.to_string(), "binary".into())),
        );
        Ok(GroupedLevels {
            dimensions,
            measures,
            schema,
        })
    }
}

type Groups<'a> = std::collections::HashMap<(i64, Vec<Option<&'a [u8]>>), Bucket>;

impl GroupedLevels {
    pub fn write(
        &self,
        name: &str,
        chunks: &[Arc<Chunk>],
        max_rows: usize,
        mut emit: impl FnMut(&str, &[crate::Row], &Schema, &[u8]) -> Result<()>,
    ) -> Result<()> {
        for &width in &self.measures.widths {
            let stream = format!("#{name}/{width}");
            let phase = self.measures.origin.rem_euclid(width);
            let mut groups = Groups::new();
            let mut drain = |groups: &mut Groups<'_>| {
                let mut entries: Vec<_> = groups.drain().collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(&b.0));
                let mut edges = Vec::new();
                let rows: Vec<_> = entries
                    .into_iter()
                    .map(|((tick, dims), bucket)| {
                        let mut row = vec![
                            Some(tick.to_be_bytes().to_vec()),
                            Some(bucket.rows.to_be_bytes().to_vec()),
                        ];
                        row.extend(dims.into_iter().map(|v| v.map(<[u8]>::to_vec)));
                        row.extend(
                            bucket
                                .states
                                .into_iter()
                                .map(|s| Some(s.encode(&mut edges))),
                        );
                        row
                    })
                    .collect();
                let stride = self.measures.fields.len() * endpoints::SIZE;
                for (block, data) in rows.chunks(max_rows).zip(edges.chunks(max_rows * stride)) {
                    emit(&stream, block, &self.schema, data)?;
                }
                Ok::<_, String>(())
            };
            // Borrow the dimension bytes from the frozen buffer. Allocate keys
            // and accumulators once per distinct tuple, not once per sample.
            let mut key = (0, Vec::with_capacity(self.dimensions.len()));
            let mut bytes = 0;
            for chunk in chunks {
                for (i, &tick) in chunk.times().iter().enumerate() {
                    key.0 = (tick - (tick - phase).rem_euclid(width)).max(0);
                    key.1.clear();
                    key.1
                        .extend(self.dimensions.iter().map(|&c| chunk.cell(c, i)));
                    let b = if let Some(b) = groups.get_mut(&key) {
                        b
                    } else {
                        bytes += 128
                            + 160 * self.measures.fields.len()
                            + key
                                .1
                                .iter()
                                .map(|d| 32 + d.map_or(0, <[u8]>::len))
                                .sum::<usize>();
                        groups.entry(key.clone()).or_insert_with(|| Bucket {
                            rows: 0,
                            states: self
                                .measures
                                .fields
                                .iter()
                                .map(|(_, kind)| kind.empty())
                                .collect(),
                        })
                    };
                    b.rows += 1;
                    for (&(col, kind), state) in self.measures.fields.iter().zip(&mut b.states) {
                        if let Some(cell) = chunk.cell(col, i) {
                            kind.push(state, tick, cell);
                        }
                    }
                    // A small physical block size should not split one
                    // reduction into independent floating point sums. Keep
                    // borrowing keys until the existing memory bound, then
                    // emit sorted blocks respecting the physical row limit.
                    if bytes >= 4 << 20 {
                        drain(&mut groups)?;
                        bytes = 0;
                    }
                }
            }
            if !groups.is_empty() {
                drain(&mut groups)?;
            }
        }
        Ok(())
    }
}

impl Levels {
    pub(super) fn schema(&self) -> Schema {
        let mut schema = vec![
            ("time".into(), "timestamp with time zone".into()),
            ("rows".into(), "bigint".into()),
        ];
        schema.extend(
            self.fields
                .iter()
                .map(|(i, _)| (i.to_string(), "binary".into())),
        );
        schema
    }
}

/// A suffix of committed raw blocks whose grouped summaries can be built
/// together. Only the watermark and bounds go on disk. The writer can cache
/// either immutable chunks or their reduction. Readers only use committed data.
#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Deferred {
    pub table: String,
    pub period: u32,
    pub first: (usize, u64),
    pub lo: i64,
    pub hi: i64,
    pub rows: usize,
    pub bytes: usize,
    pub blocks: usize,
    #[serde(skip)]
    pub chunks: Vec<Arc<Chunk>>,
    #[serde(skip)]
    pub accumulator: Option<Arc<std::sync::Mutex<Option<Accumulator>>>>,
}

impl Deferred {
    // Writers serialize publication. Consume the previous view's cache before
    // modifying it and install a fresh slot only in the candidate view. On a
    // failed commit the old slot stays empty, forcing recovery from raw frames.
    pub fn take_accumulator(&self) -> Option<Accumulator> {
        self.accumulator.as_ref()?.lock().unwrap().take()
    }
}
