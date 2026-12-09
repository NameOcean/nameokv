//! Streams: an append-only log of entries ordered by ID, each a list of
//! field/value pairs, with consumer groups that remember what they were
//! given and what was acknowledged.
//!
//! Entries live in a `BTreeMap` keyed by ID. The reference server packs
//! them into listpack nodes (up to 100 entries, or 4 KB), and what trimming
//! removes depends on them: `MAXLEN ~` / `MINID ~` only ever remove whole
//! nodes. So the node boundaries are kept here too ([`Node`]), with each
//! node's listpack size computed as the reference server's would be, and
//! trimming follows its algorithm: `XLEN` after a trim gives the same
//! answer.

use std::collections::{BTreeMap, BTreeSet};

use crate::db::Bytes;

/// Entries per listpack node in the reference server
/// (`stream-node-max-entries`): approximate trimming removes this many at a
/// time.
pub const NODE_ENTRIES: usize = 100;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub const MIN: StreamId = StreamId { ms: 0, seq: 0 };
    pub const MAX: StreamId = StreamId {
        ms: u64::MAX,
        seq: u64::MAX,
    };

    pub const fn new(ms: u64, seq: u64) -> Self {
        StreamId { ms, seq }
    }

    /// The next ID, `None` past the last possible one.
    pub fn next(self) -> Option<StreamId> {
        match self.seq.checked_add(1) {
            Some(seq) => Some(StreamId { ms: self.ms, seq }),
            None => self.ms.checked_add(1).map(|ms| StreamId { ms, seq: 0 }),
        }
    }

    /// The previous ID, `None` before 0-0.
    pub fn prev(self) -> Option<StreamId> {
        match self.seq.checked_sub(1) {
            Some(seq) => Some(StreamId { ms: self.ms, seq }),
            None => self
                .ms
                .checked_sub(1)
                .map(|ms| StreamId { ms, seq: u64::MAX }),
        }
    }

    pub fn to_bytes(self) -> Bytes {
        format!("{}-{}", self.ms, self.seq).into_bytes()
    }
}

/// An entry handed to a consumer of a group and not acknowledged yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pending {
    pub consumer: Bytes,
    /// Unix milliseconds of the last delivery.
    pub delivered_ms: u64,
    pub deliveries: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Consumer {
    /// Unix milliseconds of the last interaction (a read, a claim).
    pub seen_ms: u64,
    /// Unix milliseconds of the last successful read or claim; `None` if
    /// never.
    pub active_ms: Option<u64>,
    /// IDs of its entries in the group's pending list.
    pub pending: BTreeSet<StreamId>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Group {
    /// The last ID delivered to any consumer.
    pub last_id: StreamId,
    /// How many entries the group has read (for its lag); `None` when it
    /// can't be known (the reference server's -1).
    pub entries_read: Option<u64>,
    pub pending: BTreeMap<StreamId, Pending>,
    pub consumers: BTreeMap<Bytes, Consumer>,
}

impl Group {
    /// The consumer called `name`, created (seen now, never active) if it
    /// isn't there; true if it was created.
    pub fn consumer(&mut self, name: &[u8], now_ms: u64) -> (&mut Consumer, bool) {
        let created = !self.consumers.contains_key(name);
        let c = self
            .consumers
            .entry(name.to_vec())
            .or_insert_with(|| Consumer {
                seen_ms: now_ms,
                ..Consumer::default()
            });
        (c, created)
    }

    /// Removes `id` from the pending lists; false if it wasn't pending.
    pub fn ack(&mut self, id: StreamId) -> bool {
        let Some(p) = self.pending.remove(&id) else {
            return false;
        };
        if let Some(c) = self.consumers.get_mut(&p.consumer) {
            c.pending.remove(&id);
        }
        true
    }

    /// Makes `id` pending for `consumer` (which must exist), moving it from
    /// whoever had it, with the given delivery time and count.
    pub fn assign(&mut self, id: StreamId, consumer: &[u8], delivered_ms: u64, deliveries: u64) {
        let p = self.pending.entry(id).or_insert_with(|| Pending {
            consumer: Vec::new(),
            delivered_ms,
            deliveries,
        });
        if p.consumer != consumer {
            if let Some(old) = self.consumers.get_mut(&p.consumer) {
                old.pending.remove(&id);
            }
            p.consumer = consumer.to_vec();
        }
        p.delivered_ms = delivered_ms;
        p.deliveries = deliveries;
        if let Some(c) = self.consumers.get_mut(consumer) {
            c.pending.insert(id);
        }
    }

    /// Removes a consumer and its pending entries; how many it had.
    pub fn remove_consumer(&mut self, name: &[u8]) -> Option<usize> {
        let c = self.consumers.remove(name)?;
        for id in &c.pending {
            self.pending.remove(id);
        }
        Some(c.pending.len())
    }
}

/// What [`Stream::trim`] keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Threshold {
    /// At most this many entries.
    MaxLen(u64),
    /// No entry below this ID.
    MinId(StreamId),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Trim {
    pub threshold: Threshold,
    /// `~`: only whole nodes go (see the module docs).
    pub approx: bool,
    /// At most this many entries are removed; 0 means no limit.
    pub limit: u64,
}

/// `stream-node-max-bytes`: a node takes no new entry once this full.
pub const NODE_MAX_BYTES: usize = 4096;

/// One listpack node of the reference server, as far as trimming and
/// appending need it: its entries are the IDs from `master` up to the next
/// node's master.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// The first ID ever added to the node (its radix tree key).
    pub master: StreamId,
    /// The fields of that first entry (entries with the same fields store
    /// only their values).
    pub fields: Box<[Bytes]>,
    /// Entries in the node that are still there.
    pub live: u64,
    /// Entries marked deleted inside it (they keep their space).
    pub deleted: u64,
    /// The listpack's size in bytes.
    pub bytes: usize,
    /// The last ID added to it (deleted or not).
    pub last: StreamId,
}

/// Size of one listpack element holding `n` (the reference server stores
/// integers in the smallest integer encoding), back-length included.
fn lp_int_size(n: i64) -> usize {
    let enc = match n {
        0..=127 => 1,
        -4096..=4095 => 2,
        _ if i16::try_from(n).is_ok() => 3,
        _ if (-(1 << 23)..1 << 23).contains(&n) => 4,
        _ if i32::try_from(n).is_ok() => 5,
        _ => 9,
    };
    enc + 1
}

/// Size of one listpack element holding `s`: as an integer when it is one
/// in canonical form, else as a string.
fn lp_str_size(s: &[u8]) -> usize {
    let canonical = (1..=20).contains(&s.len())
        && std::str::from_utf8(s)
            .ok()
            .and_then(|t| t.parse::<i64>().ok())
            .is_some_and(|n| n.to_string().as_bytes() == s);
    if canonical {
        let n: i64 = std::str::from_utf8(s).unwrap().parse().unwrap();
        return lp_int_size(n);
    }
    let enc = match s.len() {
        0..=63 => 1 + s.len(),
        64..=4095 => 2 + s.len(),
        _ => 5 + s.len(),
    };
    let back = match enc {
        0..=127 => 1,
        128..=16383 => 2,
        16384..=2097151 => 3,
        2097152..=268435455 => 4,
        _ => 5,
    };
    enc + back
}

/// Bytes an entry adds to a node with master `m` and master fields
/// `mfields`: flags, ID deltas, (field count and fields, unless they are
/// the master's), values, and the element count.
fn entry_size(m: StreamId, mfields: &[Bytes], id: StreamId, fields: &[Bytes]) -> usize {
    let names: Vec<&Bytes> = fields.iter().step_by(2).collect();
    let same = names.len() == mfields.len() && names.iter().zip(mfields).all(|(a, b)| *a == b);
    let n = names.len() as i64;
    let mut size = lp_int_size(if same { 2 } else { 0 })
        + lp_int_size(id.ms.wrapping_sub(m.ms) as i64)
        + lp_int_size(id.seq.wrapping_sub(m.seq) as i64);
    if same {
        size += fields
            .iter()
            .skip(1)
            .step_by(2)
            .map(|v| lp_str_size(v))
            .sum::<usize>();
    } else {
        size += lp_int_size(n) + fields.iter().map(|f| lp_str_size(f)).sum::<usize>();
    }
    size + lp_int_size(if same { n + 3 } else { 2 * n + 4 })
}

/// Bytes of an empty node with these master fields: the listpack header
/// and end byte, and the master entry (count, deleted, the fields, 0).
fn empty_node_size(names: &[Bytes]) -> usize {
    6 + lp_int_size(1)
        + lp_int_size(0)
        + lp_int_size(names.len() as i64)
        + names.iter().map(|f| lp_str_size(f)).sum::<usize>()
        + lp_int_size(0)
        + 1
}

impl Node {
    /// A node started by the entry `id`: header, master entry, the entry.
    fn new(id: StreamId, fields: &[Bytes]) -> Node {
        let names: Box<[Bytes]> = fields.iter().step_by(2).cloned().collect();
        let bytes = empty_node_size(&names) + entry_size(id, &names, id, fields);
        Node {
            master: id,
            fields: names,
            live: 1,
            deleted: 0,
            bytes,
            last: id,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stream {
    /// Field/value pairs of each entry, flattened.
    pub entries: BTreeMap<StreamId, Box<[Bytes]>>,
    /// The listpack nodes the entries would be in, oldest first.
    pub nodes: std::collections::VecDeque<Node>,
    /// The highest ID ever added (it stays when that entry is deleted).
    pub last_id: StreamId,
    /// The highest ID deleted so far (XDEL or trimming).
    pub max_deleted: StreamId,
    /// Every entry ever added, deleted ones included.
    pub entries_added: u64,
    pub groups: BTreeMap<Bytes, Group>,
}

impl Stream {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn first_id(&self) -> Option<StreamId> {
        self.entries.keys().next().copied()
    }

    /// The ID `XADD *` would give an entry added at `now_ms`; `None` when
    /// the last possible ID has been used.
    pub fn auto_id(&self, now_ms: u64) -> Option<StreamId> {
        if now_ms > self.last_id.ms {
            Some(StreamId::new(now_ms, 0))
        } else {
            self.last_id.next()
        }
    }

    /// The ID `XADD ms-*` gives: `None` if no ID with that time part is
    /// above the last one.
    pub fn seq_id(&self, ms: u64) -> Option<StreamId> {
        if ms > self.last_id.ms {
            Some(StreamId::new(ms, 0))
        } else if ms == self.last_id.ms {
            // 0-* on a new stream is 0-1: 0-0 is never valid.
            self.last_id
                .seq
                .checked_add(1)
                .map(|seq| StreamId::new(ms, seq))
        } else {
            None
        }
    }

    /// Appends an entry; `id` must be above `last_id`. It goes into the
    /// last node unless that one is full (`streamAppendItem`).
    pub fn push(&mut self, id: StreamId, fields: Box<[Bytes]>) {
        debug_assert!(id > self.last_id);
        let total: usize = fields.iter().map(Vec::len).sum();
        let fits = self.nodes.back().is_some_and(|n| {
            n.bytes + total < NODE_MAX_BYTES && ((n.live + n.deleted) as usize) < NODE_ENTRIES
        });
        if fits {
            let n = self.nodes.back_mut().expect("checked");
            n.bytes += entry_size(n.master, &n.fields, id, &fields);
            n.live += 1;
            n.last = id;
        } else {
            self.nodes.push_back(Node::new(id, &fields));
        }
        self.entries.insert(id, fields);
        self.last_id = id;
        self.entries_added += 1;
    }

    /// Adds a node read from a file: its entries that are still there (in
    /// order, after every entry here), how many deleted ones it held, and
    /// the last ID written to it. A node with no entry left is dropped.
    pub fn load_node(
        &mut self,
        master: StreamId,
        fields: Box<[Bytes]>,
        entries: Vec<(StreamId, Box<[Bytes]>)>,
        deleted: u64,
        last: StreamId,
    ) {
        if entries.is_empty() {
            return;
        }
        let bytes = empty_node_size(&fields)
            + entries
                .iter()
                .map(|(id, f)| entry_size(master, &fields, *id, f))
                .sum::<usize>();
        self.nodes.push_back(Node {
            master,
            fields,
            live: entries.len() as u64,
            deleted,
            bytes,
            last,
        });
        self.entries.extend(entries);
    }

    /// The entries of node `i`, as (ID, fields).
    pub fn node_entries(&self, i: usize) -> impl Iterator<Item = (StreamId, &[Bytes])> {
        let start = self.nodes[i].master;
        let end = self.nodes.get(i + 1).map(|n| n.master);
        self.entries
            .range(start..)
            .take_while(move |(id, _)| end.is_none_or(|e| **id < e))
            .map(|(id, f)| (*id, &f[..]))
    }

    /// The index of the node holding `id`.
    fn node_of(&self, id: StreamId) -> Option<usize> {
        self.nodes
            .partition_point(|n| n.master <= id)
            .checked_sub(1)
    }

    /// Removes one entry (XDEL); false if there was none with that ID. A
    /// node whose last entry goes is dropped.
    pub fn delete(&mut self, id: StreamId) -> bool {
        if self.entries.remove(&id).is_none() {
            return false;
        }
        if let Some(i) = self.node_of(id) {
            let n = &mut self.nodes[i];
            if n.live <= 1 {
                self.nodes.remove(i);
            } else {
                n.live -= 1;
                n.deleted += 1;
            }
        }
        self.max_deleted = self.max_deleted.max(id);
        true
    }

    /// Removes the oldest entries `trim` asks for, the way the reference
    /// server's `streamTrim` does: whole nodes first; then, unless `~`,
    /// entries from the first node left. Returns how many went. (Trimming
    /// leaves `max_deleted` alone, as upstream.)
    pub fn trim(&mut self, trim: &Trim) -> u64 {
        let mut deleted = 0u64;
        while let Some(node) = self.nodes.front() {
            if let Threshold::MaxLen(max) = trim.threshold {
                if self.len() as u64 <= max {
                    break;
                }
            }
            if trim.limit > 0 && deleted + node.live > trim.limit {
                break;
            }
            let whole = match trim.threshold {
                Threshold::MaxLen(max) => self.len() as u64 - node.live >= max,
                Threshold::MinId(min) => node.last < min,
            };
            let next_master = self.nodes.get(1).map(|n| n.master);
            if whole {
                let node = self.nodes.pop_front().expect("checked");
                let ids: Vec<StreamId> = match next_master {
                    Some(end) => self
                        .entries
                        .range(node.master..end)
                        .map(|(id, _)| *id)
                        .collect(),
                    None => self
                        .entries
                        .range(node.master..)
                        .map(|(id, _)| *id)
                        .collect(),
                };
                for id in ids {
                    self.entries.remove(&id);
                }
                deleted += node.live;
                continue;
            }
            if trim.approx {
                break;
            }
            // Mark entries of this node deleted until the condition holds.
            let ids: Vec<StreamId> = match next_master {
                Some(end) => self
                    .entries
                    .range(node.master..end)
                    .map(|(id, _)| *id)
                    .collect(),
                None => self
                    .entries
                    .range(node.master..)
                    .map(|(id, _)| *id)
                    .collect(),
            };
            let mut here = 0;
            for id in ids {
                let stop = match trim.threshold {
                    Threshold::MaxLen(max) => self.len() as u64 <= max,
                    Threshold::MinId(min) => id >= min,
                };
                if stop {
                    break;
                }
                self.entries.remove(&id);
                here += 1;
            }
            let node = self.nodes.front_mut().expect("checked");
            node.live -= here;
            node.deleted += here;
            if node.live == 0 {
                self.nodes.pop_front();
            }
            deleted += here;
            break;
        }
        deleted
    }

    /// Entries from `start` to `end` (both included), at most `count`
    /// (0: all); newest first if `rev`.
    pub fn range(
        &self,
        start: StreamId,
        end: StreamId,
        rev: bool,
        count: usize,
    ) -> Vec<(StreamId, &[Bytes])> {
        if start > end {
            return Vec::new();
        }
        let take = if count == 0 { usize::MAX } else { count };
        let iter = self.entries.range(start..=end).map(|(id, f)| (*id, &f[..]));
        if rev {
            iter.rev().take(take).collect()
        } else {
            iter.take(take).collect()
        }
    }

    /// The first ID, 0-0 when empty (the reference server's `first_id`).
    pub fn first_or_zero(&self) -> StreamId {
        self.first_id().unwrap_or(StreamId::MIN)
    }

    /// Whether an entry between `start` and the end was ever deleted (as
    /// far as `max_deleted` tells).
    pub fn has_tombstones_after(&self, start: StreamId) -> bool {
        !self.is_empty() && self.max_deleted != StreamId::MIN && start <= self.max_deleted
    }

    /// How many entries were added up to and including `id`, if that can be
    /// known (`streamEstimateDistanceFromFirstEverEntry` upstream).
    pub fn estimate_read(&self, id: StreamId) -> Option<u64> {
        if self.entries_added == 0 {
            return Some(0);
        }
        if self.is_empty() && id <= self.last_id {
            return Some(self.entries_added);
        }
        if id != StreamId::MIN && id < self.max_deleted {
            return None;
        }
        match id.cmp(&self.last_id) {
            std::cmp::Ordering::Equal => return Some(self.entries_added),
            std::cmp::Ordering::Greater => return None,
            std::cmp::Ordering::Less => {}
        }
        let first = self.first_or_zero();
        if self.max_deleted == StreamId::MIN || self.max_deleted < first {
            let before_first = self.entries_added - self.len() as u64;
            match id.cmp(&first) {
                std::cmp::Ordering::Less => return Some(before_first),
                std::cmp::Ordering::Equal => return Some(before_first + 1),
                std::cmp::Ordering::Greater => {}
            }
        }
        None
    }

    /// A group's lag: entries added and not yet delivered to it; `None`
    /// when unknown (`streamReplyWithCGLag` upstream).
    pub fn lag(&self, group: &Group) -> Option<i64> {
        if self.entries_added == 0 || self.is_empty() {
            return Some(0);
        }
        let first = self.first_or_zero();
        if group.last_id < first && self.max_deleted < first {
            return Some(self.len() as i64);
        }
        let read = match group.entries_read {
            Some(read) if !self.has_tombstones_after(group.last_id) => Some(read),
            _ => self.estimate_read(group.last_id),
        };
        read.map(|r| self.entries_added as i64 - r as i64)
    }

    /// Moves a group past `id` after delivering it, keeping its read count
    /// (the reference server's bookkeeping in XREADGROUP).
    pub fn advance_group(&self, group: &mut Group, id: StreamId) {
        if id <= group.last_id {
            return;
        }
        match group.entries_read {
            Some(read)
                if group.last_id >= self.first_or_zero()
                    && !self.has_tombstones_after(group.last_id) =>
            {
                group.entries_read = Some(read + 1)
            }
            _ if self.entries_added > 0 => group.entries_read = self.estimate_read(id),
            _ => {}
        }
        group.last_id = id;
    }

    /// Nodes of the reference server's radix tree over the listpack nodes'
    /// keys (`XINFO STREAM`'s `radix-tree-nodes`), as a tree built from
    /// these keys would have.
    pub fn radix_nodes(&self) -> usize {
        fn key(id: StreamId) -> [u8; 16] {
            let mut k = [0; 16];
            k[..8].copy_from_slice(&id.ms.to_be_bytes());
            k[8..].copy_from_slice(&id.seq.to_be_bytes());
            k
        }
        // Keys are sorted, distinct and equally long: a node either holds
        // a run every key below it shares, or branches.
        fn count(keys: &[[u8; 16]], depth: usize) -> usize {
            if depth == 16 {
                return 1;
            }
            let (first, last) = (&keys[0], &keys[keys.len() - 1]);
            let shared = (depth..16).take_while(|&i| first[i] == last[i]).count();
            if shared > 0 {
                return 1 + count(keys, depth + shared);
            }
            let mut n = 1;
            let mut at = 0;
            while at < keys.len() {
                let b = keys[at][depth];
                let end = at + keys[at..].partition_point(|k| k[depth] == b);
                n += count(&keys[at..end], depth + 1);
                at = end;
            }
            n
        }
        let keys: Vec<[u8; 16]> = self.nodes.iter().map(|n| key(n.master)).collect();
        if keys.is_empty() { 1 } else { count(&keys, 0) }
    }

    /// Bytes this stream holds, roughly, for `MEMORY USAGE`.
    pub fn bytes(&self) -> usize {
        let entries: usize = self
            .entries
            .values()
            .map(|f| 16 + 24 + f.iter().map(|b| 24 + b.len()).sum::<usize>())
            .sum();
        let groups: usize = self
            .groups
            .iter()
            .map(|(name, g)| {
                64 + name.len()
                    + g.pending
                        .values()
                        .map(|p| 64 + p.consumer.len())
                        .sum::<usize>()
                    + g.consumers
                        .iter()
                        .map(|(n, c)| 64 + n.len() + c.pending.len() * 16)
                        .sum::<usize>()
            })
            .sum();
        64 + entries + groups
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(n: u64) -> Stream {
        let mut st = Stream::default();
        for i in 1..=n {
            st.push(
                StreamId::new(i, 0),
                vec![b"f".to_vec(), b"v".to_vec()].into(),
            );
        }
        st
    }

    #[test]
    fn ids_step_and_carry() {
        assert_eq!(StreamId::new(1, u64::MAX).next(), Some(StreamId::new(2, 0)));
        assert_eq!(StreamId::MAX.next(), None);
        assert_eq!(StreamId::new(2, 0).prev(), Some(StreamId::new(1, u64::MAX)));
        assert_eq!(StreamId::MIN.prev(), None);
        assert_eq!(StreamId::new(5, 7).to_bytes(), b"5-7");
    }

    #[test]
    fn auto_ids_follow_the_clock_or_the_last_id() {
        let mut st = Stream::default();
        assert_eq!(st.auto_id(10), Some(StreamId::new(10, 0)));
        st.push(StreamId::new(10, 0), Box::new([]));
        assert_eq!(st.auto_id(9), Some(StreamId::new(10, 1)));
        assert_eq!(st.seq_id(10), Some(StreamId::new(10, 1)));
        assert_eq!(st.seq_id(9), None);
        assert_eq!(Stream::default().seq_id(0), Some(StreamId::new(0, 1)));
        st.last_id = StreamId::MAX;
        assert_eq!(st.auto_id(1), None);
    }

    #[test]
    fn exact_and_approximate_trimming() {
        let mut st = s(250);
        let exact = Trim {
            threshold: Threshold::MaxLen(240),
            approx: false,
            limit: 0,
        };
        assert_eq!(st.trim(&exact), 10);
        assert_eq!(st.first_id(), Some(StreamId::new(11, 0)));
        // Trimming doesn't move max_deleted (as upstream: XINFO shows 0-0).
        assert_eq!(st.max_deleted, StreamId::MIN);
        // ~ removes whole nodes of 100 only.
        let mut st = s(250);
        let approx = Trim {
            threshold: Threshold::MaxLen(100),
            approx: true,
            limit: 0,
        };
        assert_eq!(st.trim(&approx), 100);
        assert_eq!(st.len(), 150);
        let mut st = s(250);
        let min = Trim {
            threshold: Threshold::MinId(StreamId::new(201, 0)),
            approx: true,
            limit: 10_000,
        };
        assert_eq!(st.trim(&min), 200);
        // A LIMIT below a node's size stops before it.
        let mut st = s(250);
        assert_eq!(st.trim(&Trim { limit: 50, ..min }), 0);
        assert_eq!(s(50).trim(&approx), 0);
    }

    #[test]
    fn ranges_in_both_directions() {
        let st = s(5);
        let ids =
            |v: Vec<(StreamId, &[Bytes])>| v.into_iter().map(|(id, _)| id.ms).collect::<Vec<_>>();
        assert_eq!(
            ids(st.range(StreamId::new(2, 0), StreamId::new(4, 0), false, 0)),
            [2, 3, 4]
        );
        assert_eq!(ids(st.range(StreamId::MIN, StreamId::MAX, true, 2)), [5, 4]);
        assert!(
            st.range(StreamId::new(4, 0), StreamId::new(2, 0), false, 0)
                .is_empty()
        );
    }

    #[test]
    fn group_pending_moves_between_consumers() {
        let mut g = Group::default();
        let id = StreamId::new(1, 0);
        g.consumer(b"a", 5);
        let (c, created) = g.consumer(b"b", 6);
        assert!(created);
        assert_eq!(c.seen_ms, 6);
        assert!(!g.consumer(b"b", 7).1);
        g.assign(id, b"a", 10, 1);
        g.assign(id, b"b", 20, 2);
        assert!(g.consumers[&b"a"[..]].pending.is_empty());
        assert!(g.consumers[&b"b"[..]].pending.contains(&id));
        assert_eq!(g.pending[&id].delivered_ms, 20);
        assert_eq!(g.remove_consumer(b"b"), Some(1));
        assert!(g.pending.is_empty());
        g.assign(id, b"a", 30, 1);
        assert!(g.ack(id));
        assert!(!g.ack(id));
        assert!(g.consumers[&b"a"[..]].pending.is_empty());
    }

    #[test]
    fn radix_tree_nodes() {
        assert_eq!(Stream::default().radix_nodes(), 1);
        // One key: a compressed node and its leaf.
        assert_eq!(s(1).radix_nodes(), 2);
        // 1-0 and 101-0 split on the last byte of the time part.
        let mut st = s(101);
        assert_eq!(st.nodes.len(), 2);
        assert_eq!(st.radix_nodes(), 6);
        st.trim(&Trim {
            threshold: Threshold::MaxLen(1),
            approx: false,
            limit: 0,
        });
        assert_eq!(st.radix_nodes(), 2);
    }

    #[test]
    fn lag_and_reads_follow_deletions() {
        let mut st = s(4);
        let mut g = Group {
            entries_read: Some(0),
            ..Group::default()
        };
        assert_eq!(st.lag(&g), Some(4));
        st.advance_group(&mut g, StreamId::new(1, 0));
        assert_eq!((g.entries_read, st.lag(&g)), (Some(1), Some(3)));
        // A tombstone after the group's position: the count can't be
        // trusted, and an ID before the tombstone can't be placed.
        st.delete(StreamId::new(3, 0));
        assert_eq!(st.lag(&g), None);
        st.advance_group(&mut g, StreamId::new(2, 0));
        assert_eq!(g.entries_read, None);
        st.advance_group(&mut g, StreamId::new(4, 0));
        assert_eq!((g.entries_read, st.lag(&g)), (Some(4), Some(0)));
    }
}
