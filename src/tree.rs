//! Topic tree: one node per topic level, each with its own bounded history.

use std::collections::{BTreeMap, VecDeque};
use std::time::Instant;

use crate::mqtt::Message;

#[derive(Default)]
pub struct Node {
    pub children: BTreeMap<String, Node>,
    /// Messages published to exactly this topic, oldest first.
    pub history: VecDeque<Message>,
    /// Messages received on this topic.
    pub count: u64,
    /// Messages received on this topic and all below it.
    pub total: u64,
    pub touched: Option<Instant>,
}

impl Node {
    pub fn last(&self) -> Option<&Message> {
        self.history.back()
    }
}

#[derive(Default)]
pub struct TopicTree {
    pub root: Node,
    /// Distinct topics that received at least one message.
    pub topics: usize,
    pub messages: u64,
}

impl TopicTree {
    pub fn insert(&mut self, mut msg: Message, limit: usize) {
        self.messages += 1;
        msg.seq = self.messages;
        let now = Instant::now();
        let mut node = &mut self.root;
        node.total += 1;
        node.touched = Some(now);
        for seg in msg.topic.split('/') {
            node = node.children.entry(seg.to_owned()).or_default();
            node.total += 1;
            node.touched = Some(now);
        }
        if node.count == 0 {
            self.topics += 1;
        }
        node.count += 1;
        node.history.push_back(msg);
        while node.history.len() > limit.max(1) {
            node.history.pop_front();
        }
    }

    pub fn get(&self, topic: &str) -> Option<&Node> {
        let mut node = &self.root;
        for seg in topic.split('/') {
            node = node.children.get(seg)?;
        }
        Some(node)
    }

    /// All topics with messages, in tree order.
    pub fn topics(&self) -> Vec<(String, &Node)> {
        fn collect<'a>(node: &'a Node, path: Option<&str>, out: &mut Vec<(String, &'a Node)>) {
            for (seg, child) in &node.children {
                let full = match path {
                    Some(p) => format!("{p}/{seg}"),
                    None => seg.clone(),
                };
                if child.count > 0 {
                    out.push((full.clone(), child));
                }
                collect(child, Some(&full), out);
            }
        }
        let mut out = Vec::new();
        collect(&self.root, None, &mut out);
        out
    }

    pub fn clear(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(topic: &str, payload: &str) -> Message {
        Message::new(topic, payload.as_bytes().to_vec(), 0, false)
    }

    #[test]
    fn insert_and_count() {
        let mut t = TopicTree::default();
        t.insert(msg("a/b/c", "1"), 10);
        t.insert(msg("a/b/c", "2"), 10);
        t.insert(msg("a/b", "x"), 10);
        t.insert(msg("a/d", "y"), 10);
        assert_eq!(t.topics, 3);
        assert_eq!(t.messages, 4);
        let a = t.get("a").unwrap();
        assert_eq!(a.total, 4);
        assert_eq!(a.count, 0);
        let c = t.get("a/b/c").unwrap();
        assert_eq!(c.count, 2);
        assert_eq!(c.last().unwrap().payload, b"2");
        assert_eq!(c.last().unwrap().seq, 2);
        assert!(t.get("a/x").is_none());
        let names: Vec<String> = t.topics().into_iter().map(|(p, _)| p).collect();
        assert_eq!(names, ["a/b", "a/b/c", "a/d"]);
    }

    #[test]
    fn history_is_bounded() {
        let mut t = TopicTree::default();
        for i in 0..25 {
            t.insert(msg("x", &i.to_string()), 10);
        }
        let x = t.get("x").unwrap();
        assert_eq!(x.history.len(), 10);
        assert_eq!(x.history.front().unwrap().payload, b"15");
        assert_eq!(x.count, 25);
    }

    #[test]
    fn leading_slash() {
        let mut t = TopicTree::default();
        t.insert(msg("/x", "1"), 10);
        assert!(t.get("/x").is_some());
        assert_eq!(t.topics()[0].0, "/x");
    }
}
