//! Typed, null-rejecting range predicates shared by raw and aggregate reads.
use super::*;
use projected::Numbers;

use crate::engine::selection::Range;

impl<T: Copy + PartialOrd> Range<T> {
    fn parse(op: &str, rhs: &Value, parse: impl Fn(&Value) -> Result<T>) -> Result<Self> {
        Ok(match op {
            // Degenerate ranges retain the same null/NaN rejection and
            // block pruning as ordinary inclusive and exclusive bounds.
            "eq" | "ne" => {
                let value = parse(rhs)?;
                if op == "eq" {
                    Self::Between(value, value)
                } else {
                    Self::Outside(value, value)
                }
            }
            "lt" => Self::Lt(parse(rhs)?),
            "le" | "lte" => Self::Le(parse(rhs)?),
            "gt" => Self::Gt(parse(rhs)?),
            "ge" | "gte" => Self::Ge(parse(rhs)?),
            "between" | "not_between" => {
                let Some([a, b]) = rhs.as_array().map(Vec::as_slice) else {
                    return Err("400 expected two numeric bounds".into());
                };
                if op == "between" {
                    Self::Between(parse(a)?, parse(b)?)
                } else {
                    Self::Outside(parse(a)?, parse(b)?)
                }
            }
            _ => return Err("400 invalid numeric operator".into()),
        })
    }
}

fn integer(v: &Value) -> Option<i128> {
    v.as_i64()
        .map(i128::from)
        .or_else(|| v.as_u64().map(i128::from))
}

#[derive(Clone)]
enum Comparison {
    Float(Range<f64>),
    Int(Range<i128>),
}

#[derive(Clone)]
pub(super) struct Filter {
    unsigned: bool,
    comparison: Comparison,
}

impl Filter {
    pub fn intersect_signed(&self, xs: &[i32], keep: &mut [bool]) {
        let Comparison::Int(range) = self.comparison else { unreachable!() };
        for (ok, &x) in keep.iter_mut().zip(xs) {
            *ok &= range.matches(i128::from(x));
        }
    }

    pub fn new(kind: &str, op: &str, rhs: &Value) -> Result<Self> {
        let comparison = match kind {
            "double precision" | "real" => Comparison::Float(Range::parse(op, rhs, |v| {
                let mut v = v.clone();
                if !types::normalize(&mut v, kind) {
                    return Err("400 expected finite numeric bound".into());
                }
                Ok(v.as_f64().unwrap())
            })?),
            "smallint" | "integer" | "bigint" | "uint32" | "uint64" => {
                Comparison::Int(Range::parse(op, rhs, |v| {
                    integer(v).ok_or_else(|| "400 expected integer bound".into())
                })?)
            }
            _ => return Err("400 expected numeric filter column".into()),
        };
        Ok(Self {
            unsigned: matches!(kind, "uint32" | "uint64"),
            comparison,
        })
    }

    pub fn matches(&self, v: &Value) -> bool {
        match self.comparison {
            Comparison::Float(r) => v.as_f64().is_some_and(|x| r.matches(x)),
            Comparison::Int(r) => integer(v).is_some_and(|x| r.matches(x)),
        }
    }

    pub fn cell(&self, bytes: &[u8]) -> bool {
        // Group dimensions and summary keys carry big-endian cells.
        match self.comparison {
            Comparison::Int(r) => {
                let negative = !self.unsigned && bytes[0] & 0x80 != 0;
                let mut wide = [if negative { 0xff } else { 0 }; 16];
                wide[16 - bytes.len()..].copy_from_slice(bytes);
                r.matches(i128::from_be_bytes(wide))
            }
            Comparison::Float(r) => match bytes.len() {
                4 => r.matches(f32::from_be_bytes(bytes.try_into().unwrap()) as f64),
                8 => r.matches(f64::from_be_bytes(bytes.try_into().unwrap())),
                _ => false,
            },
        }
    }

    pub fn into_pruner(self, col: usize, kind: &str) -> text_skip::Expr<'_> {
        text_skip::Expr::Range(
            col,
            kind,
            Box::new(move |bounds| {
                let [lo, hi] = bounds else { return false };
                match self.comparison {
                    Comparison::Float(r) => r.possible(lo.as_f64().unwrap(), hi.as_f64().unwrap()),
                    Comparison::Int(r) => r.possible(integer(lo).unwrap(), integer(hi).unwrap()),
                }
            }),
        )
    }

    // NaN compares false in every range. Integers use a separate sentinel
    // below the smallest supported signed 64-bit value.
    pub fn mask(&self, values: &Numbers) -> Vec<bool> {
        match (&self.comparison, values) {
            (Comparison::Float(r), Numbers::Float(xs)) => {
                xs.iter().map(|&x| r.matches(x)).collect()
            }
            (Comparison::Int(r), Numbers::Int(xs)) => {
                xs.iter().map(|&x| x != i128::MIN && r.matches(x)).collect()
            }
            _ => unreachable!("filter and projection use the same schema"),
        }
    }
}
