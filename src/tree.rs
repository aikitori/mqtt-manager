//! Topic tree stored as an arena.
//!
//! Hot path (a message for a known topic): one hash lookup of the full topic,
//! then a walk up the parent ids to bump counters. No allocation except the
//! history entry itself. Nodes are only created for new topics.
//!
//! Memory is bounded twice: per topic (`limit` entries) and globally (`budget`
//! bytes, oldest entries across all topics are dropped first; the newest
//! message of each topic is always kept).

use std::collections::VecDeque;
use std::time::Instant;

use ahash::AHashMap;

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
}

impl Entry {
    fn cost(&self) -> usize {
        self.payload.len() + std::mem::size_of::<Entry>()
    }
}

pub struct Node {
    pub name: Box<str>,
    pub path: Box<str>,
    pub parent: NodeId,
    /// 0 for the root, 1 for first-level topics.
    pub depth: u16,
    /// Sorted by name.
    pub children: Vec<NodeId>,
    /// Messages for exactly this topic, oldest first.
    pub history: VecDeque<Entry>,
    /// Messages received on this topic.
    pub count: u64,
    /// Messages received on this topic and below.
    pub total: u64,
    pub touched: Option<Instant>,
    pub expanded: bool,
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
            preview: None,
        }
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
        self.nodes.len() - 1
    }

    #[allow(clippy::too_many_arguments)]
    pub fn insert(
        &mut self,
        topic: &str,
        payload: Box<[u8]>,
        qos: u8,
        retain: bool,
        time_ms: i64,
        now: Instant,
        limit: usize,
    ) {
        let id = match self.index.get(topic) {
            Some(&id) => id,
            None => self.create(topic),
        };
        self.messages += 1;
        let entry = Entry { payload, time_ms, seq: self.messages, qos, retain };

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
            let nodes = &self.nodes;
            self.order.retain(|&(id, seq)| nodes[id as usize].history.front().is_some_and(|e| e.seq <= seq));
        }
    }

    fn evict(&mut self) {
        while self.bytes > self.budget {
            let Some((id, seq)) = self.order.pop_front() else { break };
            let n = &mut self.nodes[id as usize];
            // Keep the newest value of every topic.
            if n.history.len() > 1 && n.history.front().is_some_and(|e| e.seq == seq) {
                let old = n.history.pop_front().expect("non-empty");
                self.bytes -= old.cost();
                self.stored -= 1;
            }
        }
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
        let id = self.nodes.len() as NodeId;
        let depth = self.nodes[parent as usize].depth + 1;
        self.nodes.push(Node::new(name, path, parent, depth));
        let nodes = &self.nodes;
        let siblings = &nodes[parent as usize].children;
        let pos = siblings.binary_search_by(|&c| (*nodes[c as usize].name).cmp(name)).unwrap_or_else(|p| p);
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

    /// One-line preview of the last value, cached until the next message.
    pub fn preview(&mut self, id: NodeId, max: usize) -> &str {
        let n = &mut self.nodes[id as usize];
        if n.preview.is_none() {
            n.preview = Some(n.history.back().map(|e| crate::payload::preview(&e.payload, max)).unwrap_or_default());
        }
        n.preview.as_deref().unwrap_or_default()
    }
}

fn contains_ignore_case(hay: &str, needle: &str) -> bool {
    let (h, n) = (hay.as_bytes(), needle.as_bytes());
    n.is_empty() || h.windows(n.len()).any(|w| w.eq_ignore_ascii_case(n))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(t: &mut TopicTree, topic: &str, payload: &str, limit: usize) {
        t.insert(topic, payload.as_bytes().into(), 0, false, 0, Instant::now(), limit);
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
    fn per_topic_limit() {
        let mut t = TopicTree::new(usize::MAX);
        for i in 0..25 {
            put(&mut t, "x", &i.to_string(), 10);
        }
        let x = t.node(t.get("x").unwrap());
        assert_eq!(x.history.len(), 10);
        assert_eq!(&*x.history.front().unwrap().payload, b"15");
        assert_eq!(x.count, 25);
        assert_eq!(t.bytes, x.history.iter().map(Entry::cost).sum::<usize>());
    }

    #[test]
    fn global_budget_keeps_last_values() {
        let per = 1000 + std::mem::size_of::<Entry>();
        let mut t = TopicTree::new(per * 50);
        let big = "x".repeat(1000);
        for i in 0..200 {
            put(&mut t, &format!("t/{}", i % 20), &big, 1000);
        }
        assert!(t.bytes <= per * 50);
        for i in 0..20 {
            assert!(!t.node(t.get(&format!("t/{i}")).unwrap()).history.is_empty());
        }
        assert_eq!(t.bytes, t.stored * per);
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
            t.insert(&topics[i % topics.len()], p, 0, false, 0, now, 1000);
        }
        let dt = start.elapsed();
        println!("{n} inserts in {dt:?} = {:.0} msg/s, {} MB", n as f64 / dt.as_secs_f64(), t.bytes >> 20);
    }
}
