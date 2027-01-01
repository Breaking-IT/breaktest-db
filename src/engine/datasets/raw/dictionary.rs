//! Build the response one column at a time. Codes are assigned only to
//! selected values, so unselected fields never leak into a dictionary.
use super::*;
use base64::{Engine as _, engine::general_purpose::STANDARD};
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Column {
    values: Vec<Value>,
    ids: HashMap<Value, u8>,
    codes: Vec<u8>,
    plain: bool,
}

impl Column {
    pub(super) fn push(&mut self, value: Value) {
        if !self.plain {
            if let Some(&id) = self.ids.get(&value) {
                self.codes.push(id);
                return;
            }
            if self.values.len() < 256
                && (value.is_string() || value.is_i64() || value.is_u64() || value.is_null())
            {
                let id = self.values.len() as u8;
                self.ids.insert(value.clone(), id);
                self.values.push(value);
                self.codes.push(id);
                return;
            }
            self.expand();
        }
        self.values.push(value)
    }

    fn expand(&mut self) {
        self.plain = true;
        self.ids.clear();
        self.values = self
            .codes
            .drain(..)
            .map(|id| self.values[id as usize].clone())
            .collect();
    }

    pub(super) fn gather(
        &mut self,
        dict: &[Option<&[u8]>],
        ids: &[u8],
        selected: &[usize],
        kind: &str,
    ) -> Result<()> {
        // Translate each local code once. If a column becomes plain halfway
        // through a frame, remaining cells simply use the ordinary projection.
        let mut remap = [None; 128];
        for &i in selected {
            let code = ids[i] as usize;
            if !self.plain
                && let Some(id) = remap[code]
            {
                self.codes.push(id);
            } else {
                self.push(projected_value(dict[code], kind)?);
                remap[code] = self.codes.last().copied();
            }
        }
        Ok(())
    }

    fn finish(mut self, order: Option<&[usize]>) -> (Value, Value) {
        if !self.plain && self.values.len() > self.codes.len() / 2 {
            self.expand();
        }
        let codes = if self.plain {
            if let Some(order) = order {
                self.values = order.iter().map(|&i| self.values[i].take()).collect();
            }
            Value::Null
        } else {
            if let Some(order) = order {
                self.codes = order.iter().map(|&i| self.codes[i]).collect();
            }
            Value::String(STANDARD.encode(self.codes))
        };
        (Value::Array(self.values), codes)
    }
}

pub(super) struct Columns {
    pub times: Vec<i64>,
    pub fields: Vec<Column>,
}

impl Columns {
    pub(super) fn new(width: usize) -> Self {
        Self {
            times: vec![],
            fields: (0..width).map(|_| Column::default()).collect(),
        }
    }
    pub(super) fn push(&mut self, row: Row) {
        for (c, v) in self.fields.iter_mut().zip(row) {
            c.push(v);
        }
    }
    pub(super) fn finish(self, names: Value) -> Value {
        // Stable permutation keeps equal timestamps in physical scan order.
        let order = (!self.times.is_sorted()).then(|| {
            let mut ids: Vec<_> = (0..self.times.len()).collect();
            ids.sort_by_key(|&i| self.times[i]);
            ids
        });
        let (data, codes): (Vec<_>, Vec<_>) = self
            .fields
            .into_iter()
            .map(|c| c.finish(order.as_deref()))
            .unzip();
        let mut result = Value::Object(Default::default());
        result["columns"] = names;
        result["data"] = Value::Array(data);
        result["codes"] = Value::Array(codes);
        result
    }
}
