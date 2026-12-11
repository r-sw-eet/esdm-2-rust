//! The divergence registry (`registry.yaml`) and its fnmatch globs.

use anyhow::{Context, Result};
use serde_json::Value;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    pub endpoint: String,
    pub field: String,
    pub reason: String,
    /// `None` applies to every target.
    pub targets: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default)]
pub struct Registry {
    pub entries: Vec<Entry>,
}

impl Registry {
    pub fn load(path: &Path) -> Result<Self> {
        let source = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&source).with_context(|| format!("parsing {}", path.display()))
    }

    pub fn parse(source: &str) -> Result<Self> {
        let doc = crate::yaml::parse(source)?;
        let mut entries = Vec::new();
        for raw in doc.get("divergences").and_then(Value::as_array).into_iter().flatten() {
            let text = |key: &str, default: &str| raw.get(key).and_then(Value::as_str).unwrap_or(default).to_owned();
            let targets = raw.get("targets").and_then(Value::as_array).map(|list| {
                list.iter().filter_map(Value::as_str).map(str::to_owned).collect()
            });
            entries.push(Entry {
                endpoint: text("endpoint", "*"),
                field: text("field", "*"),
                reason: text("reason", ""),
                targets,
            });
        }
        Ok(Self { entries })
    }

    /// The entry that accepts a divergence at `(record key, field)` for `target`, if any.
    pub fn find(&self, key: &str, field: &str, target: &str) -> Option<&Entry> {
        self.entries.iter().find(|entry| {
            entry.targets.as_ref().is_none_or(|t| t.iter().any(|x| x == target))
                && fnmatch(&entry.endpoint, key)
                && fnmatch(&entry.field, field)
        })
    }
}

/// POSIX `fnmatch` with no flags: `*` also crosses `/`, `?` is one character, `[...]` a set
/// (`!` or `^` negates, ranges allowed), and a backslash makes the next character literal.
pub fn fnmatch(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    matches(&p, &t)
}

fn matches(p: &[char], t: &[char]) -> bool {
    match p.first() {
        None => t.is_empty(),
        Some('*') => {
            let rest = &p[1..];
            (0..=t.len()).any(|skip| matches(rest, &t[skip..]))
        }
        Some('?') => !t.is_empty() && matches(&p[1..], &t[1..]),
        Some('[') => match (t.first(), bracket(&p[1..])) {
            (Some(&c), Some((set, consumed))) => set.contains(c) && matches(&p[1 + consumed..], &t[1..]),
            // An unterminated `[` is an ordinary character.
            (Some('['), None) => matches(&p[1..], &t[1..]),
            _ => false,
        },
        Some('\\') if p.len() > 1 => t.first() == Some(&p[1]) && matches(&p[2..], &t[1..]),
        Some(&c) => t.first() == Some(&c) && matches(&p[1..], &t[1..]),
    }
}

struct CharSet {
    negated: bool,
    ranges: Vec<(char, char)>,
}

impl CharSet {
    fn contains(&self, c: char) -> bool {
        self.ranges.iter().any(|&(lo, hi)| lo <= c && c <= hi) != self.negated
    }
}

/// Parses the set after a `[`; returns it and the pattern length consumed, including the `]`.
fn bracket(p: &[char]) -> Option<(CharSet, usize)> {
    let mut i = 0;
    let negated = matches!(p.first(), Some('!' | '^'));
    if negated {
        i += 1;
    }
    let mut ranges = Vec::new();
    let mut first = true;
    loop {
        let mut c = *p.get(i)?;
        if c == ']' && !first {
            return Some((CharSet { negated, ranges }, i + 1));
        }
        first = false;
        if c == '\\' {
            i += 1;
            c = *p.get(i)?;
        }
        i += 1;
        if p.get(i) == Some(&'-') && p.get(i + 1).is_some_and(|&n| n != ']') {
            let mut hi = p[i + 1];
            i += 2;
            if hi == '\\' {
                hi = *p.get(i)?;
                i += 1;
            }
            ranges.push((c, hi));
        } else {
            ranges.push((c, c));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn star_crosses_slashes_and_hashes() {
        // A path-style glob (star stops at `/`) would reject the first one.
        assert!(fnmatch("GET _dev/*", "GET _dev/events#events"));
        assert!(fnmatch("GET _dev/events#*", "GET _dev/events#events"));
        assert!(fnmatch("*playhead", "body[3].playhead"));
        assert!(fnmatch("*", ""));
        assert!(!fnmatch("*playhead", "body[3].playheadX"));
        assert!(!fnmatch("GET _dev/events#*", "GET tasks/list#events"));
    }

    #[test]
    fn globs_are_anchored_and_case_sensitive() {
        assert!(!fnmatch("playhead", "body[0].playhead"));
        assert!(!fnmatch("body.id", "body.id.x"));
        assert!(!fnmatch("Body.id", "body.id"));
    }

    #[test]
    fn an_unescaped_bracket_in_a_field_glob_is_a_set() {
        // `body[0].id` as a glob means "body0.id"; registry authors must write `body\[0\].id`.
        assert!(fnmatch("body[0].id", "body0.id"));
        assert!(!fnmatch("body[0].id", "body[0].id"));
    }

    #[test]
    fn sets_negation_ranges_and_escapes() {
        assert!(fnmatch("body\\[[0-9]\\].id", "body[7].id"));
        assert!(!fnmatch("body\\[[0-9]\\].id", "body[x].id"));
        assert!(fnmatch("[!a]x", "bx"));
        assert!(!fnmatch("[!a]x", "ax"));
        assert!(fnmatch("[]]", "]"));
        assert!(fnmatch("a?c", "abc"));
        assert!(!fnmatch("a?c", "ac"));
        assert!(fnmatch("a[", "a["), "an unterminated set is a literal bracket");
    }

    const REGISTRY: &str = r#"
divergences:
  - endpoint: "GET _dev/events#*"
    field: "*playhead"
    targets: [symfony-esdb, nimbus]
    reason: ESDB has no playhead
  - endpoint: "POST orders/*"
    field: "body.message"
    reason: everyone
"#;

    #[test]
    fn target_scoped_entries_apply_only_to_listed_targets() {
        let registry = Registry::parse(REGISTRY).unwrap();
        assert!(registry.find("GET _dev/events#events", "body[0].playhead", "nimbus").is_some());
        // The Rust target computes a real playhead and is deliberately not listed.
        assert!(registry.find("GET _dev/events#events", "body[0].playhead", "rust-esdb").is_none());
        // `nimbus-postgres` must not match `nimbus` by prefix.
        assert!(registry.find("GET _dev/events#events", "body[0].playhead", "nimbus-postgres").is_none());
        assert!(registry.find("GET _dev/events#events", "body[0].payload.id", "nimbus").is_none());
    }

    #[test]
    fn unscoped_entries_apply_to_every_target() {
        let registry = Registry::parse(REGISTRY).unwrap();
        let hit = registry.find("POST orders/ship-order#ship-placed", "body.message", "rust-esdb").unwrap();
        assert_eq!(hit.reason, "everyone");
        assert!(registry.find("POST orders/ship-order#ship-placed", "status", "rust-esdb").is_none());
    }

    #[test]
    fn the_real_registry_masks_the_playhead_of_eventsourcingdb_only() {
        let path = crate::default_extensions_dir().join("conformance/registry.yaml");
        if !path.is_file() {
            return;
        }
        let registry = Registry::load(&path).unwrap();
        assert!(!registry.entries.is_empty());
        assert!(registry.find("GET _dev/events#events", "body[0].playhead", "rust-postgres").is_none());
        assert!(registry.find("GET _dev/events#events", "body[0].playhead", "rust-esdb").is_some());
    }
}
