//! BTI2 appends a tag dictionary and sparse annotations. The request block
//! layout is identical, and a BTI1 batch pays no dictionary allocation cost.
use super::*;

pub type TagSet = Vec<(String, String)>;
pub const MAX_PAIRS: usize = 262_144;
pub const MAX_SET_WIDTH: usize = 64;
pub const MAX_KEY_BYTES: usize = 64;
pub const MAX_VALUE_BYTES: usize = 1024;

pub fn valid_metadata_key(key: &str) -> bool {
    key.len() <= MAX_KEY_BYTES
        && key.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.'))
}

pub fn valid_tag_key(key: &str) -> bool {
    !matches!(
        key,
        "sampler"
            | "transaction"
            | "location"
            | "success"
            | "status"
            | "source"
            | "run_id"
            | "time"
    ) && valid_metadata_key(key)
}

fn set_len(set: &TagSet, pairs_left: &mut usize, metadata: bool) -> Result<usize, String> {
    bounded(set.len(), MAX_SET_WIDTH.min(*pairs_left))?;
    *pairs_left -= set.len();
    if set.is_empty() || set.windows(2).any(|w| w[0].0 >= w[1].0) {
        return Err("400 expected nonempty, strictly key-ordered tag or metadata set".into());
    }
    let mut total = 1;
    for (k, v) in set {
        if !(if metadata {
            valid_metadata_key(k)
        } else {
            valid_tag_key(k)
        }) {
            return Err("400 invalid or reserved tag or metadata key".into());
        }
        bounded(v.len(), MAX_VALUE_BYTES)?;
        total += 8 + k.len() + v.len();
    }
    Ok(total)
}

impl<T> Decoded<T> {
    pub fn content_type(&self) -> &'static str {
        if self.has_annotations() {
            CONTENT_TYPE_V2
        } else {
            CONTENT_TYPE
        }
    }

    pub(crate) fn has_annotations(&self) -> bool {
        !self.tag_sets.is_empty()
            || !self.metadata.is_empty()
            || self
                .tables
                .iter()
                .any(|(name, _)| name == "tagged_transactions")
    }
}
impl Batch {
    // References are checked by the existing series pass.
    pub(crate) fn annotation_len(&self) -> Result<usize, String> {
        if !self.has_annotations() {
            return Ok(0);
        }
        bounded(self.tag_sets.len(), self.series.len())?;
        bounded(self.metadata.len(), self.requests.len())?;
        let mut total = 8 + self.series.len() * 4;
        let mut remaining = MAX_PAIRS;
        for set in &self.tag_sets {
            total += set_len(set, &mut remaining, false)?;
            bounded(total, MAX_PLAIN)?;
        }
        let mut last = None;
        for (request, set) in &self.metadata {
            if *request as usize >= self.requests.len() || last.is_some_and(|id| id >= *request) {
                return Err("400 invalid metadata request index".into());
            }
            last = Some(*request);
            total += 4 + set_len(set, &mut remaining, true)?;
            bounded(total, MAX_PLAIN)?;
        }
        Ok(total)
    }

    pub(crate) fn emit_annotations(&self, mut emit: impl FnMut(&[u8])) {
        if !self.has_annotations() {
            return;
        }
        emit(&(self.tag_sets.len() as u32).to_le_bytes());
        emit(&(self.metadata.len() as u32).to_le_bytes());
        for series in &self.series {
            emit(&series.tag_set.to_le_bytes());
        }
        for set in &self.tag_sets {
            emit_set(set, &mut emit);
        }
        for (request, set) in &self.metadata {
            emit(&request.to_le_bytes());
            emit_set(set, &mut emit);
        }
    }
}

fn emit_set(set: &TagSet, emit: &mut impl FnMut(&[u8])) {
    emit(&[set.len() as u8]);
    for (k, v) in set {
        value(emit, Some(k.as_bytes()));
        value(emit, Some(v.as_bytes()));
    }
}

pub(super) fn owned(set: &[(&str, &str)]) -> TagSet {
    set.iter()
        .map(|&(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
}

impl<'a> Cursor<'a> {
    fn annotation_text(&mut self, max: usize) -> Result<&'a str, String> {
        let data = self.value()?.ok_or(BAD)?;
        bounded(data.len(), max)?;
        std::str::from_utf8(data).map_err(|_| BAD.into())
    }
    fn set<'b>(
        &mut self,
        remaining: &mut usize,
        metadata: bool,
        scratch: &'b mut [(&'a str, &'a str); MAX_SET_WIDTH],
    ) -> Result<&'b [(&'a str, &'a str)], String> {
        let n = self.take(1)?[0] as usize;
        bounded(n, MAX_SET_WIDTH.min(*remaining))?;
        *remaining -= n;
        if n == 0 {
            return Err(BAD.into());
        }
        let mut previous = "";
        for entry in &mut scratch[..n] {
            let k = self.annotation_text(MAX_KEY_BYTES)?;
            let valid = if metadata {
                valid_metadata_key(k)
            } else {
                valid_tag_key(k)
            };
            if !valid || previous >= k {
                return Err(BAD.into());
            }
            previous = k;
            *entry = (k, self.annotation_text(MAX_VALUE_BYTES)?);
        }
        Ok(&scratch[..n])
    }
    pub(crate) fn annotations<T>(
        &mut self,
        batch: &mut Decoded<T>,
        mut project: impl FnMut(&[(&str, &str)]) -> T,
    ) -> Result<(), String> {
        let sets = self.count()?;
        let sparse = self.count()?;
        bounded(sets, batch.series.len())?;
        bounded(sparse, batch.requests.len())?;
        if (sets == 0 && sparse == 0 && !batch.has_annotations())
            || self.0.len() < 4 * batch.series.len() + 10 * sets + 14 * sparse
        {
            return Err(BAD.into());
        }
        for series in &mut batch.series {
            let id = self.count()?;
            if id > sets {
                return Err(BAD.into());
            }
            series.tag_set = id as u32;
        }
        let mut remaining = MAX_PAIRS;
        batch.tag_sets.reserve_exact(sets);
        batch.metadata.reserve_exact(sparse);
        let mut scratch = [("", ""); MAX_SET_WIDTH];
        for _ in 0..sets {
            batch
                .tag_sets
                .push(project(self.set(&mut remaining, false, &mut scratch)?));
        }
        let mut first = 0;
        for _ in 0..sparse {
            let idx = self.count()?;
            if idx < first || idx >= batch.requests.len() {
                return Err(BAD.into());
            }
            first = idx + 1;
            batch.metadata.push((
                idx as u32,
                owned(self.set(&mut remaining, true, &mut scratch)?),
            ));
        }
        Ok(())
    }
}
