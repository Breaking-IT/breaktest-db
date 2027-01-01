use super::text_skip;
use crate::engine::selection::{Match as TimeMatch, TimeRange};
// Keep leaf bytes private until their integrity has been checked. The
// parallel reader can move a frame to a worker before paying for SHA-256.
pub(super) struct Frame {
    data: Vec<u8>,
    checked: bool,
    // The full time extent when every row satisfies the text pruner
    // (including the case of no pruner). Check other predicates separately.
    pub match_bounds: Option<(i64, i64)>,
    // Leaf time extent independent of the predicate verdict.
    pub time_bounds: Option<(i64, i64)>,
    pub location: Location,
}

// A latest-by query holds one location per winning block, never its payload.
// Published extents are immutable for the lifetime of the read snapshot.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Visibility {
    original: String,
    deleted: Vec<u8>,
    widths: Vec<u32>,
    schema: Arc<segments::Schema>,
}
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Location {
    visibility: Option<Arc<Visibility>>,
    replacement: Option<String>,
    period: u32,
    shard: usize,
    at: u64,
    pub(super) len: usize,
    pub(super) digest: String,
    header: Option<String>,
    pub(super) totals: Option<String>,
}

impl Location {
    pub(super) fn same_file(&self, other: &Self) -> bool {
        self.period == other.period && self.shard == other.shard && self.replacement == other.replacement
    }

    // Match storage traversal when two observations have the same timestamp.
    // Leaf offsets increase in append order within each shard.
    pub(super) fn storage_rank(&self) -> u128 {
        (u128::from(self.period) << 96) | ((self.shard as u128) << 64) | u128::from(self.at)
    }

    pub fn read(&self, root: &Path) -> Result<Frame> {
        let mut f = File::open(
            root.join(
                self.replacement
                    .clone()
                    .unwrap_or_else(|| file_name(self.period, self.shard)),
            ),
        )
        .map_err(storage)?;
        self.clone().read_from(&mut f)
    }
    pub(super) fn read_from(self, f: &mut File) -> Result<Frame> {
        self.read_into(f, Vec::new())
    }

    // A scan can recycle its last completed frame. All reads are absolute,
    // including index pages, so cloned file handles need no shared cursor.
    pub(super) fn read_into(self, f: &mut File, mut data: Vec<u8>) -> Result<Frame> {
        data.resize(self.len, 0);
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(f, &mut data, self.at).map_err(storage)?;
        #[cfg(not(unix))]
        {
            f.seek(SeekFrom::Start(self.at)).map_err(storage)?;
            f.read_exact(&mut data).map_err(storage)?;
        }
        // Authenticate before padding or decoding. Never reuse statistics
        // or predicate cache entries from the unmasked physical block.
        if let Some(view) = &self.visibility {
            if hex::encode(Sha256::digest(&data)) != view.original {
                return Err(storage("container checksum mismatch"));
            }
            if !view.widths.is_empty()
                && let Some(wider) = Index::extend_widths(&view.widths, &data)?
            {
                data = wider;
            }
            if !view.deleted.is_empty() {
                let mut i = 0;
                let mut rows = Vec::new();
                codec::read_stream(data.as_slice(), |row| {
                    if !Deleted(&view.deleted).has(i) {
                        rows.push(row);
                    }
                    i += 1;
                });
                if rows.is_empty() || rows.iter().any(|r| r.len() != view.schema.len()) {
                    return Err(storage("invalid masked leaf"));
                }
                data = Transaction::encode_block(&rows, &view.schema).2;
            }
        }
        Ok(Frame {
            data,
            checked: self.visibility.is_some(),
            match_bounds: None,
            time_bounds: None,
            location: self,
        })
    }
}

// Sharing decoded pages avoids parsing the same upper levels on every
// worker. Charge owned strings to the same bounded budget as span sums.
pub(super) struct IndexPage(Box<[Node]>);

impl IndexPage {
    pub(super) fn cost(&self) -> usize {
        std::mem::size_of_val(&*self.0) + self.0.iter().map(|n| {
            let cost = |text: &String| text.capacity() + 32;
            cost(&n.digest)
                + n.header.as_ref().map_or(0, cost)
                + n.totals.as_ref().map_or(0, cost)
                + n.endpoints.as_ref().map_or(0, |(_, text)| cost(text))
        }).sum::<usize>()
    }
}

impl Frame {
    fn children(&self, parallel: bool) -> Result<Vec<Node>> {
        use super::scan_stats::{self, Stats};
        // Check the actual bytes on every visit, even after warming a page.
        // We still validate each child's parent-relative bounds at the call site.
        let data = self.verified()?;
        if !parallel {
            return serde_json::from_slice(data).map_err(storage);
        }
        let mut key = [0; 32];
        hex::decode_to_slice(self.digest(), &mut key).map_err(storage)?;
        if let Some(stats) = scan_stats::get(key)
            && let Stats::Page(page) = stats.as_ref()
        {
            return Ok(page.0.to_vec());
        }
        let children: Vec<Node> = serde_json::from_slice(data).map_err(storage)?;
        if children.len() == FANOUT {
            scan_stats::insert(key, Stats::Page(IndexPage(children.clone().into_boxed_slice())));
        }
        Ok(children)
    }

    pub(super) fn into_buffer(self) -> Vec<u8> {
        self.data
    }

    pub(super) fn digest(&self) -> &str {
        &self.location.digest
    }

    pub(super) fn len(&self) -> usize {
        self.data.len()
    }

    // Segment mode verifies every decoded column. The header hash binds
    // column order, lengths and those checksums to the immutable index.
    pub(super) fn projected(&self) -> Result<codec::adaptive::project::Block<'_>> {
        use codec::adaptive::project::Block;
        if !self.checked
            && let Some(expected) = &self.location.header
        {
            if header_digest(&self.data).as_ref() != Some(expected) {
                return Err(storage("container header checksum mismatch"));
            }
            return Ok(Block::Segment(&self.data));
        }
        Ok(Block::VerifiedContainer(self.verified()?))
    }

    pub(super) fn verified(&self) -> Result<&[u8]> {
        if !self.checked && hex::encode(Sha256::digest(&self.data)) != self.location.digest {
            return Err(storage("container checksum mismatch"));
        }
        Ok(&self.data)
    }
}

pub(super) fn read_rows(
    data: &[u8],
    columns: &segments::Schema,
    start: i64,
    end: Option<i64>,
    mut visit: impl FnMut(&Row) -> Result<()>,
) -> Result<()> {
    read_matching(data, columns, start, end, &[], |row| visit(&row))
}

// An empty mask means no predicate. For filtered frames, only construct
// JSON values for qualifying rows, retaining the original storage order.
pub(super) fn read_matching(
    data: &[u8],
    columns: &segments::Schema,
    start: i64,
    end: Option<i64>,
    hits: &[bool],
    mut visit: impl FnMut(Row) -> Result<()>,
) -> Result<()> {
    if !hits.is_empty() && !hits.contains(&true) {
        return Ok(());
    }
    if let Some(rows) = late::gather(data, columns, TimeRange::new(start, end), hits)? {
        for row in rows {
            visit(row)?;
        }
        return Ok(());
    }
    let mut ordinal = 0;
    let mut result = Ok(());
    let keep = || {
        let i = ordinal;
        ordinal += 1;
        hits.is_empty() || hits[i]
    };
    codec::read_selected(data, keep, |raw| {
        if result.is_err() {
            return;
        }
        if raw.len() != columns.len() {
            result = Err(storage("invalid block schema"));
            return;
        }
        let time = crate::i64v(raw[0].as_ref().unwrap());
        if !TimeRange::new(start, end).contains(time) {
            return;
        }
        let r = raw
            .into_iter()
            .zip(columns)
            .map(|(v, (_, k))| segments::value(v, k))
            .collect();
        result = visit(r);
    });
    result
}

impl Index {
    pub(super) fn scan_lanes(&self, table: &str, start: i64, end: i64) -> usize {
        let key = format!("{table}/0");
        let mut pages = 0;
        for part in self.partitions.values().flatten() {
            if let Some(nodes) = part.trees.get(&key) {
                for node in nodes.iter().filter(|n| n.overlaps(start, Some(end))) {
                    if node.depth >= 2 && node.lo >= start && node.hi < end {
                        return 8;
                    }
                    pages += usize::from(node.depth == 1);
                    if pages >= 16 {
                        return 8;
                    }
                }
            }
        }
        (pages / 2).max(1)
    }

    pub(super) fn parallel_candidate(&self, table: &str, start: i64, end: i64) -> bool {
        let key = format!("{table}/0");
        let mut frames = 0;
        for part in self.partitions.values().flatten() {
            if let Some(nodes) = part.trees.get(&key) {
                for node in nodes.iter().filter(|n| n.overlaps(start, Some(end))) {
                    frames += 1;
                    if frames >= 8 || (node.depth > 0 && node.lo >= start && node.hi < end) {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Traverse the same time-pruned, checksummed frames for row and column readers.
    pub(super) fn analytic_blocks(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: i64,
        mut visit: impl FnMut(&[u8]) -> Result<()>,
    ) -> Result<()> {
        self.frames(root, table, width, start, end, |frame| {
            visit(frame.verified()?)
        })
    }

    pub(super) fn frames(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: impl Into<Option<i64>>,
        mut visit: impl FnMut(Frame) -> Result<()>,
    ) -> Result<()> {
        self.filtered_frames(root, table, width, start, end.into(), None, &mut visit)
    }

    pub(super) fn filtered_frames(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        pruner: Option<&mut text_skip::Pruner<'_>>,
        mut visit: impl FnMut(Frame) -> Result<()>,
    ) -> Result<()> {
        self.walk_frames(
            root,
            table,
            width,
            start,
            end,
            FrameOrder::Storage,
            pruner,
            |frame, _, _| {
                visit(frame)?;
                Ok(None)
            },
        )
    }

    // Only a filled SQL top-N heap can tighten the range. Recheck every
    // pending subtree because late writes can overlap earlier blocks.
    pub(super) fn walk_frames(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        order: FrameOrder,
        mut pruner: Option<&mut text_skip::Pruner<'_>>,
        mut visit: impl FnMut(Frame, i64, Option<i64>) -> Result<Option<i64>>,
    ) -> Result<()> {
        self.walk_leaves(
            root,
            table,
            width,
            start,
            end,
            order,
            |location, f, bounds, start, end| {
                let mut frame = if let Some(filter) = pruner.as_deref_mut() {
                    let loaded = std::cell::OnceCell::new();
                    let verdict = filter.check(&location.digest, || {
                        if loaded.get().is_none() {
                            let mut frame = location.clone().read_from(f)?;
                            frame.verified()?;
                            frame.checked = true;
                            let _ = loaded.set(frame);
                        }
                        Ok(&loaded.get().unwrap().data)
                    })?;
                    if verdict == text_skip::Match::None {
                        return Ok(None);
                    }
                    let mut frame = match loaded.into_inner() {
                        Some(frame) => frame,
                        None => location.read_from(f)?,
                    };
                    frame.match_bounds = (verdict == text_skip::Match::All).then_some(bounds);
                    frame
                } else {
                    let mut frame = location.read_from(f)?;
                    frame.match_bounds = Some(bounds);
                    frame
                };
                frame.time_bounds = Some(bounds);
                visit(frame, start, end)
            },
        )
    }

    // A cached dictionary answers a whole-block lookup without opening the
    // leaf. The caller only invokes load on a miss.
    #[cfg(feature = "sql")]
    pub(super) fn raw_leaves(
        &self,
        root: &Path,
        table: &str,
        mut visit: impl FnMut(&str, &mut dyn FnMut() -> Result<Frame>) -> Result<()>,
    ) -> Result<()> {
        self.walk_leaves(
            root,
            table,
            0,
            0,
            None,
            FrameOrder::Storage,
            |location, f, _, _, _| {
                visit(&location.digest, &mut || location.clone().read_from(f))?;
                Ok(None)
            },
        )
    }

    pub(super) fn walk_leaves(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        order: FrameOrder,
        visit: impl FnMut(Location, &mut File, (i64, i64), i64, Option<i64>) -> Result<Option<i64>>,
    ) -> Result<()> {
        self.walk_lane(root, table, width, start, end, order, 0, 1, visit)
    }

    // Only independent, unordered reductions may use more than one lane.
    // Share upper pages by immutable snapshot, assign each leaf page to
    // exactly one reader, and stripe any unpaged roots individually.
    pub(super) fn walk_lane(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        start: i64,
        end: Option<i64>,
        order: FrameOrder,
        lane: usize,
        lanes: usize,
        mut visit: impl FnMut(Location, &mut File, (i64, i64), i64, Option<i64>) -> Result<Option<i64>>,
    ) -> Result<()> {
        debug_assert!(lane < lanes && (lanes == 1 || matches!(order, FrameOrder::Storage)));
        let mut page = 0usize;
        let mut leaf = 0usize;
        // None means a whole-table snapshot, including the final i64 tick.
        let mut plan = ScanPlan::new(start, end, order);
        let key = format!("{table}/{width}");
        for (&period, parts) in order.iter(self.partitions.iter()) {
            for (shard, part) in order.iter(parts.iter().enumerate()) {
                let Some(trees) = part.trees.get(&key) else {
                    continue;
                };
                if !trees.iter().any(|n| n.overlaps(plan.start, plan.end)) {
                    continue;
                }
                let mut f = File::open(root.join(part.name(period, shard))).map_err(storage)?;
                let mut stack = trees.to_vec();
                if lanes > 1 {
                    stack.retain(|node| {
                        if node.depth != 0 {
                            return true;
                        }
                        let take = leaf % lanes == lane;
                        leaf += 1;
                        take
                    });
                }
                order.stack(&mut stack);
                let more = plan.execute(
                    &mut stack,
                    Vec::pop,
                    |node| Some((node.lo, node.hi)),
                    |stack, node, _, scan| {
                        if node.depth == 1 && lanes > 1 {
                            let take = page % lanes == lane;
                            page += 1;
                            if !take {
                                return Ok(Flow::Next);
                            }
                        }
                        if node.at < HEADER
                            || node.len > MAX_FRAME
                            || node.at.checked_add(node.len).is_none_or(|x| x > part.len)
                        {
                            return Err(storage("invalid container extent"));
                        }
                        let mut digest = node.digest;
                        let mut header = node.header;
                        let mut totals = node.totals;
                        let mut visibility = None;
                        if node.depth == 0 {
                            let deleted = part.deleted.get(&node.at);
                            if deleted.is_some_and(Vec::is_empty) {
                                return Ok(Flow::Next);
                            }
                            let widths = self.widths.get(&key);
                            if deleted.is_some() || widths.is_some() {
                                if width != 0 {
                                    return Err(storage("invalid masked summary"));
                                }
                                let view = Visibility {
                                    original: digest,
                                    deleted: deleted.cloned().unwrap_or_default(),
                                    widths: widths.cloned().unwrap_or_default(),
                                    schema: self
                                        .analytic_schemas
                                        .get(table)
                                        .ok_or("503 missing scan schema")?
                                        .clone(),
                                };
                                let mut hash = Sha256::new();
                                hash.update(view.original.as_bytes());
                                hash.update((view.schema.len() as u64).to_le_bytes());
                                hash.update(&view.deleted);
                                digest = hex::encode(hash.finalize());
                                header = None;
                                totals = None;
                                visibility = Some(Arc::new(view));
                            }
                        }
                        let location = Location {
                            visibility,
                            replacement: part.replacement.clone(),
                            period,
                            shard,
                            at: node.at,
                            len: node.len as usize,
                            digest,
                            header,
                            totals,
                        };
                        if node.depth > 0 {
                            let frame = location.read_from(&mut f)?;
                            let mut children = frame.children(lanes > 1)?;
                            if children.len() != FANOUT
                                || children
                                    .iter()
                                    .any(|n| n.depth != node.depth - 1 || n.at >= node.at)
                            {
                                return Err(storage("invalid container index page"));
                            }
                            order.stack(&mut children);
                            stack.extend(children);
                        } else if let Some(cutoff) =
                            visit(location, &mut f, (node.lo, node.hi), scan.start, scan.end)?
                        {
                            return Ok(Flow::Cutoff(cutoff));
                        }
                        Ok(Flow::Next)
                    },
                )?;
                if !more {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

pub(super) use crate::engine::scan::Order as FrameOrder;
use crate::engine::scan::{Flow, Plan as ScanPlan};

impl FrameOrder {
    fn iter<T>(self, mut it: impl DoubleEndedIterator<Item = T>) -> impl Iterator<Item = T> {
        std::iter::from_fn(move || match self {
            Self::Descending => it.next_back(),
            _ => it.next(),
        })
    }

    // The stack is popped from the end. Prefer the most promising bounds
    // within each small index page, without collecting the entire index.
    fn stack(self, nodes: &mut [Node]) {
        match self {
            Self::Storage => nodes.reverse(),
            Self::Ascending => nodes.sort_unstable_by_key(|n| std::cmp::Reverse(n.lo)),
            Self::Descending => nodes.sort_unstable_by_key(|n| n.hi),
        }
    }
}

impl Node {
    fn overlaps(&self, start: i64, end: Option<i64>) -> bool {
        TimeRange::new(start, end).classify(self.lo, self.hi) != TimeMatch::None
    }
}

impl Index {
    pub fn analytical_scan(
        &self,
        root: &Path,
        table: &str,
        width: i64,
        plan: &Plan,
        start: i64,
        end: Option<i64>,
        mut visit: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        let summary = summary_columns();
        let columns = if width == 0 { &plan.columns } else { &summary };
        self.frames(root, table, width, start, end, |frame| {
            let bytes = frame.verified()?;
            if width == 0
                && frame.time_bounds.is_some_and(|(lo, hi)| {
                    TimeRange::new(start, end).classify(lo, hi) == TimeMatch::Some
                })
            {
                let hits = late::time_mask(bytes, columns.len(), TimeRange::new(start, end))?;
                return read_matching(bytes, columns, start, end, &hits, |row| visit(&row));
            }
            read_rows(bytes, columns, start, end, &mut visit)
        })
    }
}

impl Index {
    pub(super) fn bind_analytic_schemas(&mut self, plans: &BTreeMap<String, Plan>) {
        self.analytic_schemas = Arc::new(
            plans
                .iter()
                .map(|(name, plan)| (name.clone(), Arc::new(plan.columns.clone())))
                .collect(),
        );
    }
}
