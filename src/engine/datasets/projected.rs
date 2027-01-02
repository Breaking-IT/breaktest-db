//! Evaluate predicates on one compressed column before decoding complete rows.
//! The caller verifies the container frame. Scratch space is bounded by a block.
use super::*;
use crate::engine::codec::adaptive::project;

// Retain at most one typed predicate column within the current frame.
// NaN and i128::MIN cannot occur in stored floats or 64-bit integers.
pub(super) enum Numbers {
    Float(Vec<f64>),
    Int(Vec<i128>),
}

impl Numbers {
    pub fn supports(kind: &str) -> bool {
        matches!(
            kind,
            "double precision" | "real" | "smallint" | "integer" | "bigint" | "uint32" | "uint64"
        )
    }

    pub fn decode(kind: &str, data: &[u8], n: usize) -> Result<Self> {
        match kind {
            "double precision" | "real" => {
                let mut values = Vec::with_capacity(n);
                if kind == "double precision" {
                    project::floats(data, n, &mut values);
                } else {
                    project::visit_bytes(data, n, |_, v| {
                        values.push(v.map_or(f64::NAN, |x| {
                            f32::from_be_bytes(x.try_into().unwrap()) as f64
                        }));
                        Ok(())
                    })?;
                }
                Ok(Self::Float(values))
            }
            _ => {
                let mut values = Vec::with_capacity(n);
                project::visit_integers(data, n, kind, |_, v| values.push(v.unwrap_or(i128::MIN)))?;
                Ok(Self::Int(values))
            }
        }
    }

    pub(super) fn bounds(&self) -> Box<[Value]> {
        fn bounds<T: PartialOrd + Copy + Serialize>(
            mut xs: impl Iterator<Item = T>,
        ) -> Box<[Value]> {
            let Some(first) = xs.next() else {
                return Box::default();
            };
            let (mut lo, mut hi) = (first, first);
            for x in xs {
                if x < lo {
                    lo = x;
                }
                if x > hi {
                    hi = x;
                }
            }
            Box::new([json!(lo), json!(hi)])
        }
        match self {
            Self::Float(xs) => bounds(xs.iter().copied().filter(|x| !x.is_nan())),
            Self::Int(xs) => bounds(xs.iter().copied().filter(|&x| x != i128::MIN)),
        }
    }

    #[cfg(feature = "sql")]
    pub fn nulls(&self, want: bool) -> Vec<bool> {
        match self {
            Self::Float(xs) => xs.iter().map(|x| x.is_nan() == want).collect(),
            Self::Int(xs) => xs.iter().map(|&x| (x == i128::MIN) == want).collect(),
        }
    }
}

pub(super) struct Reader {
    pub decoder: project::Decoder,
    digest: [u8; 32],
    pub decoded: Option<(usize, Numbers)>,
}

impl Reader {
    pub fn new() -> Result<Self> {
        Ok(Self {
            decoder: project::Decoder::streaming().map_err(storage)?,
            decoded: None,
            digest: [0; 32],
        })
    }

    pub fn begin<'a>(&mut self, frame: &'a container::Frame) -> Result<&'a [u8]> {
        self.decoded = None;
        hex::decode_to_slice(frame.digest(), &mut self.digest).map_err(storage)?;
        frame.verified()
    }

    pub fn numbers(&mut self, plan: &Plan, bytes: &[u8], col: usize) -> Result<&Numbers> {
        if self.decoded.as_ref().is_none_or(|(i, _)| *i != col) {
            self.decoder.scan(
                project::Block::VerifiedContainer(bytes),
                plan.columns.len(),
                1 << col,
                |_, n, data| {
                    let values = Numbers::decode(&plan.columns[col].1, data, n)?;
                    text_skip::remember(self.digest, col, &plan.columns[col].1, &values);
                    self.decoded = Some((col, values));
                    Ok(())
                },
            )?;
        }
        Ok(&self.decoded.as_ref().unwrap().1)
    }

    pub fn test(
        &mut self,
        plan: &Plan,
        bytes: &[u8],
        col: usize,
        test: impl Fn(Option<&[u8]>) -> bool,
    ) -> Result<Vec<bool>> {
        let kind = &plan.columns[col].1;
        let mut matches = vec![];
        self.decoder.scan(
            project::Block::VerifiedContainer(bytes),
            plan.columns.len(),
            1 << col,
            |_, n, data| {
                matches.reserve(n);
                match kind.as_str() {
                    "text" => {
                        // One comparison per dictionary entry or run, even for IN and LIKE.
                        let cache = crate::engine::selection::Dictionary::new(n + 1);
                        project::visit_keys(data, n, |_, code, value| {
                            matches.push(cache.matches(code, || test(value)));
                            Ok(())
                        })?;
                    }
                    _ => project::cells(data, n, |_, value| {
                        matches.push(test(value.as_deref()));
                        Ok(())
                    })?,
                }
                Ok(())
            },
        )?;
        Ok(matches)
    }
}

pub(super) fn read_segment(mut source: std::io::Take<File>) -> Result<Vec<u8>> {
    use std::io::Read;
    if source.limit() > 128 << 20 {
        return Err(storage("oversized dataset segment block"));
    }
    let mut data = Vec::new();
    source.read_to_end(&mut data).map_err(storage)?;
    if source.limit() != 0 {
        return Err(storage("truncated dataset segment block"));
    }
    Ok(data)
}
