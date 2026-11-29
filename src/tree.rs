//! Topic tree stored as an arena.
//!
//! Hot path (a message for a known topic): one hash lookup of the full topic,
//! then a walk up the parent ids to bump counters. No allocation except the
//! history entry itself. Nodes are only created for new topics.
//!
//! Memory is bounded twice: per topic (`limit` entries) and globally (`budget`
//! bytes, counting payloads, entries and nodes). Over budget, the oldest
//! history entries across all topics go first; once only last values are
//! left, the topics that have been quiet longest are removed entirely, so
//! churning topic names (UUIDs, session ids) cannot grow memory without bound.
//! Removed node slots are reused; `serial` tells a reused slot apart.

use std::collections::VecDeque;
use std::time::Instant;

use ahash::AHashMap;

use crate::mqtt::Props;

pub type NodeId = u32;
pub const ROOT: NodeId = 0;

pub struct Entry {
    pub payload: Box<[u8]>,
    /// Unix time in milliseconds.
    pub time_ms: i64,
    /// Unique, increasing per tree.
    pub seq: u64,
    pub qos: u8,
    pub retain: bool,
    /// MQTT 5 properties, boxed so 3.1.1 messages pay only a pointer.
    pub props: Option<Box<Props>>,
}

impl Entry {
    fn cost(&self) -> usize {
        self.payload.len() + std::mem::size_of::<Entry>() + self.props.as_ref().map_or(0, |p| p.cost())
    }
}

pub struct Node {
    pub name: Box<str>,
    pub path: Box<str>,
    pub parent: NodeId,
    /// 0 for the root, 1 for first-level topics.
    pub depth: u16,
    /// Sorted by name in natural order (dev2 before dev10).
    pub children: Vec<NodeId>,
    /// Messages for exactly this topic, oldest first.
    pub history: VecDeque<Entry>,
    /// Messages received on this topic.
    pub count: u64,
    /// Messages received on this topic and below.
    pub total: u64,
    pub touched: Option<Instant>,
    pub expanded: bool,
    /// Changes when the slot is freed, so stale ids can be detected.
    pub serial: u32,
    alive: bool,
    preview: Option<String>,
}

impl Node {
    fn new(name: &str, path: &str, parent: NodeId, depth: u16) -> Self {
        Self {
            name: name.into(),
            path: path.into(),
            parent,
            depth,
            children: Vec::new(),
            history: VecDeque::new(),
            count: 0,
            total: 0,
            touched: None,
            expanded: false,
            serial: 0,
            alive: true,
            preview: None,
        }
    }

    /// Approximate heap and index cost of a node, counted against the budget.
    fn cost(name: &str, path: &str) -> usize {
        std::mem::size_of::<Node>() + name.len() + 2 * path.len() + 32
    }

    pub fn last(&self) -> Option<&Entry> {
        self.history.back()
    }

    /// Entry by sequence number (history is sorted by seq).
    pub fn entry(&self, seq: u64) -> Option<&Entry> {
        self.history.binary_search_by_key(&seq, |e| e.seq).ok().map(|i| &self.history[i])
    }
}

pub struct TopicTree {
    nodes: Vec<Node>,
    /// Full path -> node, for every node.
    index: AHashMap<Box<str>, NodeId>,
    /// (node, seq) of stored entries in arrival order, for global eviction.
    /// May hold stale pairs (evicted by the per-topic limit); compacted lazily.
    order: VecDeque<(NodeId, u64)>,
    /// Entries that were a topic's last value when eviction reached them,
    /// oldest first. Removing one removes its topic.
    lasts: VecDeque<(NodeId, u64)>,
    free: Vec<NodeId>,
    stored: usize,
    pub budget: usize,
    pub bytes: usize,
    pub topics: usize,
    pub messages: u64,
    /// Changes whenever the set of visible rows may have changed.
    pub structure: u64,
}

impl TopicTree {
    pub fn new(budget: usize) -> Self {
        let mut root = Node::new("", "", ROOT, 0);
        root.expanded = true;
        Self {
            nodes: vec![root],
            index: AHashMap::new(),
            order: VecDeque::new(),
            lasts: VecDeque::new(),
            free: Vec::new(),
            stored: 0,
            budget,
            bytes: 0,
            topics: 0,
            messages: 0,
            structure: 0,
        }
    }

    pub fn clear(&mut self) {
        let budget = self.budget;
        let structure = self.structure + 1;
        *self = Self::new(budget);
        self.structure = structure;
    }

    pub fn node(&self, id: NodeId) -> &Node {
        &self.nodes[id as usize]
    }

    pub fn get(&self, topic: &str) -> Option<NodeId> {
        self.index.get(topic).copied()
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len() - 1 - self.free.len()
    }

    /// True if `id` still refers to the node it referred to when `serial` was read.
    pub fn valid(&self, id: NodeId, serial: u32) -> bool {
        self.nodes.get(id as usize).is_some_and(|n| n.alive && n.serial == serial)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        &mut self,
        topic: &str,
        payload: Box<[u8]>,
        qos: u8,
        retain: bool,
        props: Option<Box<Props>>,
        time_ms: i64,
        now: Instant,
        limit: usize,
    ) {
        let id = match self.index.get(topic) {
            Some(&id) => id,
            None => self.create(topic),
        };
        self.messages += 1;
        let entry = Entry { payload, time_ms, seq: self.messages, qos, retain, props };

        let mut cur = id;
        loop {
            let n = &mut self.nodes[cur as usize];
            n.total += 1;
            n.touched = Some(now);
            if cur == ROOT {
                break;
            }
            cur = n.parent;
        }

        let n = &mut self.nodes[id as usize];
        if n.count == 0 {
            self.topics += 1;
        }
        n.count += 1;
        n.preview = None;
        self.bytes += entry.cost();
        self.order.push_back((id, entry.seq));
        n.history.push_back(entry);
        self.stored += 1;
        while n.history.len() > limit.max(1) {
            let old = n.history.pop_front().expect("non-empty");
            self.bytes -= old.cost();
            self.stored -= 1;
        }

        if self.bytes > self.budget {
            self.evict();
        }
        if self.order.len() > 2 * self.stored + 4096 {
            compact(&mut self.order, &self.nodes);
        }
        if self.lasts.len() > 2 * self.topics + 4096 {
            compact(&mut self.lasts, &self.nodes);
        }
    }

    fn evict(&mut self) {
        while self.bytes > self.budget {
            if let Some((id, seq)) = self.order.pop_front() {
                let n = &self.nodes[id as usize];
                if !n.history.front().is_some_and(|e| e.seq == seq) {
                    continue; // already gone (per-topic limit or topic removed)
                }
                if n.history.len() > 1 {
                    self.pop_entry(id);
                } else {
                    // Keep last values as long as older history can go instead.
                    self.lasts.push_back((id, seq));
                }
            } else if let Some((id, seq)) = self.lasts.pop_front() {
                let n = &self.nodes[id as usize];
                if !n.history.front().is_some_and(|e| e.seq == seq) {
                    continue;
                }
                if n.history.len() > 1 {
                    self.pop_entry(id);
                } else {
                    self.remove_topic(id);
                }
            } else {
                break;
            }
        }
    }

    fn pop_entry(&mut self, id: NodeId) {
        let old = self.nodes[id as usize].history.pop_front().expect("non-empty");
        self.bytes -= old.cost();
        self.stored -= 1;
    }

    /// Drops a topic's messages; the node and now-empty ancestors are freed.
    fn remove_topic(&mut self, id: NodeId) {
        let n = &mut self.nodes[id as usize];
        let history = std::mem::take(&mut n.history);
        n.preview = None;
        if n.count > 0 {
            n.count = 0;
            self.topics -= 1;
        }
        for e in &history {
            self.bytes -= e.cost();
            self.stored -= 1;
        }
        let mut cur = id;
        while cur != ROOT {
            let n = &self.nodes[cur as usize];
            if !n.children.is_empty() || n.count > 0 {
                break;
            }
            let parent = n.parent;
            self.unlink(cur);
            cur = parent;
        }
        self.structure += 1;
    }

    fn unlink(&mut self, id: NodeId) {
        let parent = self.nodes[id as usize].parent;
        let pos = {
            let nodes = &self.nodes;
            let name = &*nodes[id as usize].name;
            nodes[parent as usize].children.binary_search_by(|&c| natural_cmp(&nodes[c as usize].name, name))
        };
        if let Ok(pos) = pos {
            self.nodes[parent as usize].children.remove(pos);
        }
        let n = &mut self.nodes[id as usize];
        self.index.remove(&*n.path);
        self.bytes -= Node::cost(&n.name, &n.path);
        let serial = n.serial.wrapping_add(1);
        *n = Node::new("", "", ROOT, 0);
        n.serial = serial;
        n.alive = false;
        self.free.push(id);
    }

    fn create(&mut self, topic: &str) -> NodeId {
        let mut parent = ROOT;
        let mut start = 0;
        for seg in topic.split('/') {
            let end = start + seg.len();
            let path = &topic[..end];
            parent = match self.index.get(path) {
                Some(&id) => id,
                None => self.add_child(parent, seg, path),
            };
            start = end + 1;
        }
        parent
    }

    fn add_child(&mut self, parent: NodeId, name: &str, path: &str) -> NodeId {
        let depth = self.nodes[parent as usize].depth + 1;
        let mut node = Node::new(name, path, parent, depth);
        let id = match self.free.pop() {
            Some(id) => {
                node.serial = self.nodes[id as usize].serial;
                self.nodes[id as usize] = node;
                id
            }
            None => {
                self.nodes.push(node);
                (self.nodes.len() - 1) as NodeId
            }
        };
        self.bytes += Node::cost(name, path);
        let nodes = &self.nodes;
        let siblings = &nodes[parent as usize].children;
        let pos = siblings.binary_search_by(|&c| natural_cmp(&nodes[c as usize].name, name)).unwrap_or_else(|p| p);
        self.nodes[parent as usize].children.insert(pos, id);
        self.index.insert(path.into(), id);
        self.structure += 1;
        id
    }

    pub fn toggle(&mut self, id: NodeId) {
        let n = &mut self.nodes[id as usize];
        n.expanded = !n.expanded;
        self.structure += 1;
    }

    pub fn set_expanded_all(&mut self, expanded: bool) {
        for n in self.nodes.iter_mut().skip(1) {
            n.expanded = expanded;
        }
        self.structure += 1;
    }

    /// Opens all ancestors so the node becomes visible in the tree.
    pub fn reveal(&mut self, id: NodeId) {
        let mut cur = self.nodes[id as usize].parent;
        while cur != ROOT {
            self.nodes[cur as usize].expanded = true;
            cur = self.nodes[cur as usize].parent;
        }
        self.structure += 1;
    }

    /// Rows of the expanded tree in display order.
    pub fn visible_rows(&self, out: &mut Vec<NodeId>) {
        out.clear();
        let mut stack: Vec<NodeId> = self.nodes[0].children.iter().rev().copied().collect();
        while let Some(id) = stack.pop() {
            out.push(id);
            let n = &self.nodes[id as usize];
            if n.expanded {
                stack.extend(n.children.iter().rev());
            }
        }
    }

    /// Topics with messages whose path contains `needle` (ASCII case-insensitive), in tree order.
    pub fn matching(&self, needle: &str, out: &mut Vec<NodeId>) {
        out.clear();
        let mut stack: Vec<NodeId> = self.nodes[0].children.iter().rev().copied().collect();
        while let Some(id) = stack.pop() {
            let n = &self.nodes[id as usize];
            if n.count > 0 && contains_ignore_case(&n.path, needle) {
                out.push(id);
            }
            stack.extend(n.children.iter().rev());
        }
    }

    /// Topics whose last value contains `needle` (ASCII case-insensitive), in
    /// tree order. Only the first 64 KiB of each payload are searched.
    pub fn matching_payload(&self, needle: &str, out: &mut Vec<NodeId>) {
        out.clear();
        let n = needle.as_bytes();
        let mut stack: Vec<NodeId> = self.nodes[0].children.iter().rev().copied().collect();
        while let Some(id) = stack.pop() {
            let node = &self.nodes[id as usize];
            if let Some(e) = node.history.back() {
                let hay = &e.payload[..e.payload.len().min(64 * 1024)];
                if !n.is_empty() && hay.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n)) {
                    out.push(id);
                }
            }
            stack.extend(node.children.iter().rev());
        }
    }

    /// `id` and, with `subtree`, all nodes below it that have messages.
    pub fn topics_under(&self, id: NodeId, subtree: bool) -> Vec<NodeId> {
        let mut out = Vec::new();
        if self.nodes[id as usize].count > 0 {
            out.push(id);
        }
        if subtree {
            let mut stack: Vec<NodeId> = self.nodes[id as usize].children.iter().rev().copied().collect();
            while let Some(c) = stack.pop() {
                let node = &self.nodes[c as usize];
                if node.count > 0 {
                    out.push(c);
                }
                stack.extend(node.children.iter().rev());
            }
        }
        out
    }

    /// All topics with messages, in tree order.
    pub fn topics_with_messages(&self) -> Vec<NodeId> {
        let mut out = Vec::new();
        self.matching("", &mut out);
        out
    }

    /// One-line preview of the last value, cached until the next message.
    pub fn preview(&mut self, id: NodeId, max: usize) -> &str {
        let n = &mut self.nodes[id as usize];
        if n.preview.is_none() {
            n.preview = Some(n.history.back().map(|e| crate::payload::preview(&e.payload, max)).unwrap_or_default());
        }
        n.preview.as_deref().unwrap_or_default()
    }
}

/// Drops stale (node, seq) pairs and gives back memory after bursts.
fn compact(queue: &mut VecDeque<(NodeId, u64)>, nodes: &[Node]) {
    queue.retain(|&(id, seq)| {
        let n = &nodes[id as usize];
        n.alive && n.history.front().is_some_and(|e| e.seq <= seq) && n.history.back().is_some_and(|e| e.seq >= seq)
    });
    if queue.capacity() > 4 * queue.len() + 1024 {
        queue.shrink_to(2 * queue.len() + 1024);
    }
}

/// Natural order: digit runs compare by value, so `dev2 < dev10`. Ties in value
/// (`01` vs `1`) and equal names fall back to plain byte order, keeping it total.
fn natural_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (x, y) = (a.as_bytes(), b.as_bytes());
    let (mut i, mut j) = (0, 0);
    while i < x.len() && j < y.len() {
        if x[i].is_ascii_digit() && y[j].is_ascii_digit() {
            let (si, sj) = (i, j);
            while i < x.len() && x[i].is_ascii_digit() {
                i += 1;
            }
            while j < y.len() && y[j].is_ascii_digit() {
                j += 1;
            }
            let (na, nb) = (trim_zeros(&x[si..i]), trim_zeros(&y[sj..j]));
            let ord = na.len().cmp(&nb.len()).then_with(|| na.cmp(nb));
            if ord != Ordering::Equal {
                return ord;
            }
        } else {
            if x[i] != y[j] {
                return x[i].cmp(&y[j]);
            }
            i += 1;
            j += 1;
        }
    }
    (x.len() - i).cmp(&(y.len() - j)).then_with(|| a.cmp(b))
}

fn trim_zeros(d: &[u8]) -> &[u8] {
    let n = d.iter().take_while(|&&c| c == b'0').count();
    &d[n.min(d.len().saturating_sub(1))..]
}

fn contains_ignore_case(hay: &str, needle: &str) -> bool {
    let (h, n) = (hay.as_bytes(), needle.as_bytes());
    n.is_empty() || h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(t: &mut TopicTree, topic: &str, payload: &str, limit: usize) {
        t.insert(topic, payload.as_bytes().into(), 0, false, None, 0, Instant::now(), limit);
    }

    fn paths(t: &TopicTree, ids: &[NodeId]) -> Vec<String> {
        ids.iter().map(|&id| t.node(id).path.to_string()).collect()
    }

    #[test]
    fn insert_and_count() {
        let mut t = TopicTree::new(usize::MAX);
        put(&mut t, "a/b/c", "1", 10);
        put(&mut t, "a/b/c", "2", 10);
        put(&mut t, "a/b", "x", 10);
        put(&mut t, "a/d", "y", 10);
        assert_eq!(t.topics, 3);
        assert_eq!(t.messages, 4);
        assert_eq!(t.node_count(), 4);
        let a = t.node(t.get("a").unwrap());
        assert_eq!((a.total, a.count), (4, 0));
        let c = t.node(t.get("a/b/c").unwrap());
        assert_eq!(c.count, 2);
        assert_eq!(&*c.last().unwrap().payload, b"2");
        assert_eq!(c.entry(1).map(|e| &*e.payload), Some(&b"1"[..]));
        assert!(t.get("a/x").is_none());
    }

    #[test]
    fn rows_and_filter() {
        let mut t = TopicTree::new(usize::MAX);
        for topic in ["b/x", "a/z", "a/y", "c"] {
            put(&mut t, topic, "1", 10);
        }
        let mut rows = Vec::new();
        t.visible_rows(&mut rows);
        assert_eq!(paths(&t, &rows), ["a", "b", "c"]);
        t.toggle(t.get("a").unwrap());
        t.visible_rows(&mut rows);
        assert_eq!(paths(&t, &rows), ["a", "a/y", "a/z", "b", "c"]);
        t.matching("Y", &mut rows);
        assert_eq!(paths(&t, &rows), ["a/y"]);
        t.reveal(t.get("b/x").unwrap());
        t.visible_rows(&mut rows);
        assert_eq!(paths(&t, &rows), ["a", "a/y", "a/z", "b", "b/x", "c"]);
    }

    #[test]
    fn natural_order() {
        let mut names = vec!["dev10", "dev2", "dev1", "Dev3", "a", "dev02", "dev", "x9y10", "x9y9", "10", "9"];
        names.sort_by(|a, b| natural_cmp(a, b));
        assert_eq!(names, ["9", "10", "Dev3", "a", "dev", "dev1", "dev02", "dev2", "dev10", "x9y9", "x9y10"]);
        let mut t = TopicTree::new(usize::MAX);
        for i in [10, 2, 1, 33, 3] {
            put(&mut t, &format!("s/dev{i}"), "1", 10);
        }
        t.toggle(t.get("s").unwrap());
        let mut rows = Vec::new();
        t.visible_rows(&mut rows);
        assert_eq!(paths(&t, &rows), ["s", "s/dev1", "s/dev2", "s/dev3", "s/dev10", "s/dev33"]);
        // Removal finds nodes with the same comparator.
        let per = Node::cost("s/devNN", "s/devNN") + std::mem::size_of::<Entry>() + 1;
        let mut t = TopicTree::new(per * 4);
        for i in [10, 2, 1, 33, 3, 7, 8] {
            put(&mut t, &format!("s/dev{i}"), "1", 10);
        }
        assert_eq!(t.index.len(), t.node_count());
    }

    #[test]
    fn per_topic_limit() {
        let mut t = TopicTree::new(usize::MAX);
        for i in 0..25 {
            put(&mut t, "x", &i.to_string(), 10);
        }
        let x = t.node(t.get("x").unwrap());
        assert_eq!(x.history.len(), 10);
        assert_eq!(&*x.history.front().unwrap().payload, b"15");
        assert_eq!(x.count, 25);
        assert_eq!(t.bytes, real_bytes(&t));
    }

    /// Recomputes the accounted bytes from scratch.
    fn real_bytes(t: &TopicTree) -> usize {
        t.nodes
            .iter()
            .skip(1)
            .filter(|n| n.alive)
            .map(|n| Node::cost(&n.name, &n.path) + n.history.iter().map(Entry::cost).sum::<usize>())
            .sum()
    }

    #[test]
    fn global_budget_keeps_last_values() {
        let per = 1000 + std::mem::size_of::<Entry>();
        let budget = per * 50 + 30 * Node::cost("t/xx", "t/xx");
        let mut t = TopicTree::new(budget);
        let big = "x".repeat(1000);
        for i in 0..200 {
            put(&mut t, &format!("t/{}", i % 20), &big, 1000);
        }
        assert!(t.bytes <= budget);
        for i in 0..20 {
            assert!(!t.node(t.get(&format!("t/{i}")).unwrap()).history.is_empty());
        }
        assert_eq!(t.bytes, real_bytes(&t));
    }

    /// Long run with ever new topic names: memory and node count stay bounded,
    /// node slots get reused, the accounting stays exact.
    #[test]
    fn churning_topics_stay_bounded() {
        let budget = 2 << 20;
        let mut t = TopicTree::new(budget);
        for i in 0..300_000u64 {
            put(&mut t, &format!("sessions/{:x}/state", i.wrapping_mul(0x9E37_79B9_7F4A_7C15)), "online", 100);
            put(&mut t, "fixed/heartbeat", &i.to_string(), 100);
        }
        assert!(t.bytes <= budget, "{} > {budget}", t.bytes);
        assert_eq!(t.bytes, real_bytes(&t));
        assert!(t.nodes.len() < 40_000, "{} slots", t.nodes.len());
        assert!(t.order.len() <= 2 * t.stored + 4096);
        assert!(t.lasts.len() <= 2 * t.topics + 4096);
        // The busy topic survives, the index matches the live nodes.
        assert!(t.get("fixed/heartbeat").is_some());
        assert_eq!(t.index.len(), t.node_count());
        let mut rows = Vec::new();
        t.set_expanded_all(true);
        t.visible_rows(&mut rows);
        assert_eq!(rows.len(), t.node_count());
    }

    #[test]
    fn stale_ids_are_detected() {
        let per = Node::cost("a", "a") + std::mem::size_of::<Entry>() + 1;
        let mut t = TopicTree::new(per * 3);
        put(&mut t, "a", "1", 10);
        let a = t.get("a").unwrap();
        let serial = t.node(a).serial;
        for i in 0..10 {
            put(&mut t, &format!("n{i}"), "1", 10);
        }
        assert!(t.get("a").is_none());
        assert!(!t.valid(a, serial));
    }

    #[test]
    fn leading_slash_and_empty_levels() {
        let mut t = TopicTree::new(usize::MAX);
        put(&mut t, "/x", "1", 10);
        put(&mut t, "a//b", "1", 10);
        assert!(t.get("/x").is_some());
        assert!(t.get("a//b").is_some());
        assert_eq!(t.node(t.get("/x").unwrap()).depth, 2);
    }

    #[test]
    fn order_is_compacted() {
        let mut t = TopicTree::new(usize::MAX);
        for i in 0..100_000 {
            put(&mut t, "x", &i.to_string(), 5);
        }
        assert!(t.order.len() <= 2 * t.stored + 4096);
    }

    /// cargo test --release -- --ignored --nocapture bench
    #[test]
    #[ignore]
    fn bench_insert() {
        let topics: Vec<String> = (0..10_000).map(|i| format!("site/dev{}/sensor{}/value", i / 10, i % 10)).collect();
        let mut t = TopicTree::new(256 << 20);
        let now = Instant::now();
        let start = Instant::now();
        let n = 2_000_000;
        for i in 0..n {
            let p = format!("{{\"v\":{i}}}").into_bytes().into_boxed_slice();
            t.insert(&topics[i % topics.len()], p, 0, false, None, 0, now, 1000);
        }
        let dt = start.elapsed();
        println!("{n} inserts in {dt:?} = {:.0} msg/s, {} MB", n as f64 / dt.as_secs_f64(), t.bytes >> 20);
    }
}
