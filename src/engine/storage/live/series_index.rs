//! Optional bitmap side index rebuilt from existing request inventories.
//! Unknown summaries always scan. The two vectors are charged to ReadIndex.
use serde_json::Value;

const MAX_WORDS: usize = 64;
const MAX_ENTRIES: usize = 16384;
#[derive(Default)]
pub(super) struct SeriesIndex {
    entries: Vec<Entry>,
    words: Vec<u64>,
}

#[derive(Default)]
struct Entry {
    base: u32,
    start: u16,
    len: u16,
}

fn ids(block: &Value) -> Option<&[Value]> {
    let ids = block["ids"].as_array()?;
    (1..=4096).contains(&ids.len()).then_some(ids)
}

pub(super) fn may_match(block: &Value, accept: &dyn Fn(usize) -> bool) -> bool {
    ids(block).is_none_or(|ids| {
        ids.iter().any(|id| {
            id.as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .is_none_or(accept)
        })
    })
}

impl SeriesIndex {
    pub(super) fn charge(&self) -> usize {
        self.entries.capacity() * size_of::<Entry>() + self.words.capacity() * size_of::<u64>()
    }

    pub(super) fn push(&mut self, ordinal: usize, block: &Value) {
        if ordinal != self.entries.len() || ordinal >= MAX_ENTRIES {
            return;
        }
        let entry = self.encode(block).unwrap_or_default();
        self.entries.push(entry);
    }

    fn encode(&mut self, block: &Value) -> Option<Entry> {
        let ids = ids(block)?;
        let mut lo = u32::MAX;
        let mut hi = 0;
        for id in ids {
            let word = u32::try_from(id.as_u64()?).ok()? >> 6;
            lo = lo.min(word);
            hi = hi.max(word);
        }
        let len = (hi - lo) as usize + 1;
        let start = self.words.len();
        if len > MAX_WORDS || start + len > MAX_ENTRIES {
            return None;
        }
        // Power-of-two capacities keep both arrays within 256 KiB combined.
        if start + len > self.words.capacity() {
            self.words
                .reserve_exact((start + len).next_power_of_two() - start);
        }
        self.words.resize(start + len, 0);
        for id in ids {
            let id = id.as_u64().unwrap() as u32;
            self.words[start + ((id >> 6) - lo) as usize] |= 1 << (id & 63);
        }
        Some(Entry {
            base: lo,
            start: start as u16,
            len: len as u16,
        })
    }

    pub(super) fn may_match(&self, ordinal: usize, accept: &dyn Fn(usize) -> bool) -> bool {
        let Some(entry) = self.entries.get(ordinal) else {
            return true;
        };
        let start = entry.start as usize;
        let len = entry.len as usize;
        if len == 0 {
            return true;
        }
        for (i, &word) in self.words[start..start + len].iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let id = ((entry.base as usize + i) << 6) + bits.trailing_zeros() as usize;
                if accept(id) {
                    return true;
                }
                bits &= bits - 1;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn exact_membership_and_unknown_metadata() {
        let block = json!({"ids":[128,63,0,64,63,4095]});
        let mut index = SeriesIndex::default();
        index.push(0, &block);
        for id in 0..4100 {
            let yes = [128, 63, 0, 64, 4095].contains(&id);
            assert_eq!(index.may_match(0, &|i| i == id), yes);
            assert_eq!(may_match(&block, &|i| i == id), yes);
        }
        for (i, unknown) in [
            json!({}),
            json!({"ids":[]}),
            json!({"ids":[null]}),
            json!({"ids":[0,4096]}),
        ]
        .into_iter()
        .enumerate()
        {
            index.push(i + 1, &unknown);
            assert!(index.may_match(i + 1, &|_| false));
        }
        assert!(index.may_match(99, &|_| false));
    }

    #[test]
    fn capacity_exhaustion_preserves_earlier_summaries() {
        let mut index = SeriesIndex::default();
        let block = json!({"ids":[0,4095]});
        for i in 0..=MAX_ENTRIES {
            index.push(i, &block);
        }
        assert!(index.charge() <= 256 * 1024);
        assert!(!index.may_match(0, &|i| i == 1));
        assert!(index.may_match(MAX_ENTRIES / MAX_WORDS, &|_| false));
        assert!(index.may_match(MAX_ENTRIES, &|_| false));
    }
}
