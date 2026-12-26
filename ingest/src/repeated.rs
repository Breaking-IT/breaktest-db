//! Request-only BTI2 frames may reorder the same dictionaries between
//! batches. A lookup is valid only for identical series AND tag bytes.
use super::*;
use std::borrow::Cow;

pub struct Frame<'a> {
    bytes: Cow<'a, [u8]>,
    pub digest: [u8; 32],
}
impl<'a> Frame<'a> {
    pub fn new(body: &'a [u8]) -> Result<Self, String> {
        let (bytes, checksum) = if body.starts_with(MAGIC) || body.starts_with(MAGIC_V2) {
            bounded(body.len(), MAX_WIRE)?;
            let (plain, sum) = body.split_at(body.len().checked_sub(32).ok_or(BAD)?);
            (Cow::Borrowed(plain), Some(sum))
        } else {
            (Cow::Owned(decompress(body)?), None)
        };
        let digest: [u8; 32] = Sha256::digest(&bytes).into();
        if checksum.is_some_and(|sum| sum != digest) {
            return Err(BAD.into());
        }
        Ok(Self { bytes, digest })
    }
    pub fn tagged(&self) -> bool {
        self.bytes.starts_with(MAGIC_V2)
    }
    pub fn project<T>(&self, f: impl FnMut(&[(&str, &str)]) -> T) -> Result<Decoded<T>, String> {
        parse_projected(&self.bytes, f)
    }
    /// Slices used only for matching against previously validated frames.
    /// No row can be accepted unless every key matches a trusted key.
    fn parts(&self) -> Option<Parts<'_>> {
        let mut c = Cursor(&self.bytes);
        if c.take(4).ok()? != MAGIC_V2 {
            return None;
        }
        let ns = c.count().ok()?;
        let nr = c.count().ok()?;
        if c.count().ok()? != 0 || !(1..=8192).contains(&ns) || nr > MAX_REQUESTS {
            return None;
        }
        let mut series = Vec::with_capacity(ns);
        for _ in 0..ns {
            let before = c.0;
            for _ in 0..4 {
                c.value().ok()?;
            }
            c.take(1).ok()?;
            c.value().ok()?;
            series.push(&before[..before.len() - c.0.len()]);
        }
        let raw = c.take(nr * STRIDE).ok()?;
        if self.bytes.len() - raw.len() > 512 << 10 {
            return None;
        }
        let sets = c.count().ok()?;
        if sets == 0 || sets > ns || c.count().ok()? != 0 {
            return None;
        }
        let refs = c.take(ns * 4).ok()?;
        let mut tags = Vec::with_capacity(sets + 1);
        tags.push(&[][..]);
        let mut left = MAX_PAIRS;
        for _ in 0..sets {
            let before = c.0;
            let n = c.take(1).ok()?[0] as usize;
            if n == 0 || n > MAX_SET_WIDTH {
                return None;
            }
            left = left.checked_sub(n)?;
            for _ in 0..2 * n {
                c.value().ok()?;
            }
            tags.push(&before[..before.len() - c.0.len()]);
        }
        if !c.0.is_empty() {
            return None;
        }
        Some(Parts {
            series,
            tags,
            refs,
            raw,
        })
    }
    /// Capture only after full validation. Entries are stored independently
    /// so misses never copy request bodies into the cache.
    pub fn dictionary(&self) -> Option<Dictionary> {
        let p = self.parts()?;
        let mut ids =
            std::collections::HashMap::<Vec<u8>, std::collections::HashMap<Vec<u8>, usize>>::new();
        let mut expanded = 0;
        for (i, key) in p.series.iter().enumerate() {
            expanded += p.tag(i)?.len();
            if expanded > 512 << 10 {
                return None;
            }
            ids.entry(key.to_vec())
                .or_default()
                .insert(p.tag(i)?.to_vec(), i);
        }
        Some(Dictionary(ids))
    }
    pub fn repeated(&self, dict: &Dictionary) -> Option<(Vec<usize>, Vec<Request>)> {
        let p = self.parts()?;
        let mut ids = Vec::with_capacity(p.series.len());
        let mut used = vec![false; p.tags.len()];
        let mut expanded = 0;
        for (i, key) in p.series.iter().enumerate() {
            let id = p.id(i);
            let tag = *p.tags.get(id)?;
            used[id] = true;
            expanded += tag.len();
            if expanded > 2 << 20 {
                return None;
            }
            ids.push(*dict.0.get(*key)?.get(tag)?);
        }
        // Unreferenced wire entries need full validation, even on a hit.
        if used[1..].contains(&false) {
            return None;
        }
        let mut c = Cursor(p.raw);
        let mut nr = p.raw.len() / STRIDE;
        let mut rows = Vec::with_capacity(nr);
        while nr > 0 {
            let n = nr.min(BLOCK);
            c.requests(&mut rows, n, ids.len()).ok()?;
            nr -= n;
        }
        Some((ids, rows))
    }
}
pub struct Dictionary(
    std::collections::HashMap<Vec<u8>, std::collections::HashMap<Vec<u8>, usize>>,
);
impl Dictionary {
    /// Number of retained series and tag bytes, excluding hash table overhead.
    /// Call once at capture, never on a request lookup.
    pub fn key_bytes(&self) -> usize {
        self.0
            .iter()
            .map(|(key, tags)| key.len() + tags.keys().map(Vec::len).sum::<usize>())
            .sum()
    }
    /// Combine validated keys and point their indices at the appended
    /// resolution table. Equal keys can use either resolution.
    pub fn append(&mut self, other: Self, offset: usize) {
        for (key, tags) in other.0 {
            self.0
                .entry(key)
                .or_default()
                .extend(tags.into_iter().map(|(tag, id)| (tag, id + offset)));
        }
    }
}
struct Parts<'a> {
    series: Vec<&'a [u8]>,
    tags: Vec<&'a [u8]>,
    refs: &'a [u8],
    raw: &'a [u8],
}
impl<'a> Parts<'a> {
    fn id(&self, i: usize) -> usize {
        u32::from_le_bytes(self.refs[i * 4..i * 4 + 4].try_into().unwrap()) as usize
    }
    fn tag(&self, i: usize) -> Option<&'a [u8]> {
        self.tags.get(self.id(i)).copied()
    }
}

#[test]
fn repeated_matches_only_validated_series_and_checks_the_raw_block() {
    let batch = Batch {
        series: vec![
            Series {
                run_id: "r".into(),
                tag_set: 1,
                ..Series::default()
            },
            Series {
                run_id: "r".into(),
                tag_set: 2,
                ..Series::default()
            },
        ],
        requests: (0..BLOCK + 1)
            .map(|i| Request {
                series: (i % 2) as u32,
                time: i as i64,
                connect: Some(i as i32),
                ..Request::default()
            })
            .collect(),
        tag_sets: vec![
            vec![("region".into(), "a".into())],
            vec![("region".into(), "b".into())],
        ],
        ..Batch::default()
    };
    let wire = encode(&batch).unwrap();
    let frame = Frame::new(&wire).unwrap();
    let dict = frame.dictionary().unwrap();
    let (ids, requests) = frame.repeated(&dict).unwrap();
    assert_eq!(ids, [0, 1]);
    assert_eq!(requests, batch.requests);
    let mut scratch = frame.bytes.to_vec();
    let parts = frame.parts().unwrap();
    let offset = |slice: &[u8]| slice.as_ptr() as usize - frame.bytes.as_ptr() as usize;
    let refs = offset(parts.refs);
    let last = offset(parts.raw) + STRIDE * BLOCK;
    // Every malformed frame has a valid outer checksum. This exercises the
    // reference, nullable column, final short block and tag bounds checks.
    for (pos, value) in [
        (refs, 3),
        (last + 8, 2),
        (last + 11, 0),
        (offset(parts.tags[1]), 255),
    ] {
        let saved = scratch[pos];
        scratch[pos] = value;
        let mut wire = scratch.clone();
        wire.extend_from_slice(&Sha256::digest(&scratch));
        assert!(decode(&wire).is_err());
        assert!(Frame::new(&wire).unwrap().repeated(&dict).is_none());
        scratch[pos] = saved;
    }
    // A valid but unused dictionary entry must go through the full parser.
    scratch[refs] = 2;
    let digest = Sha256::digest(&scratch);
    scratch.extend_from_slice(&digest);
    assert!(decode(&scratch).is_ok());
    assert!(Frame::new(&scratch).unwrap().repeated(&dict).is_none());
}
