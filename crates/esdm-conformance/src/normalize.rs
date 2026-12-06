//! Normalization (conformance README, step 6). The golden files were recorded by the oracle runner
//! with exactly these rules, so every rule must agree with it to the byte.

use serde_json::{Map, Value};

/// Captured ids in capture order. A later capture of the same name replaces the earlier value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Captures(Vec<(String, String)>);

impl Captures {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, name: &str, value: &str) {
        match self.0.iter_mut().find(|(n, _)| n == name) {
            Some(slot) => slot.1 = value.to_owned(),
            None => self.0.push((name.to_owned(), value.to_owned())),
        }
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    pub fn contains_value(&self, value: &str) -> bool {
        self.0.iter().any(|(_, v)| v == value)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(n, v)| (n.as_str(), v.as_str()))
    }

    /// Substitutes `$NAME` references. Longer names go first so `$A2` is not read as `$A` + `2`.
    pub fn resolve(&self, text: &str) -> String {
        let mut names: Vec<&(String, String)> = self.0.iter().collect();
        names.sort_by_key(|(name, _)| std::cmp::Reverse(name.len()));
        let mut out = text.to_owned();
        for (name, value) in names {
            out = out.replace(&format!("${name}"), value);
        }
        out
    }

    pub fn resolve_value(&self, value: &Value) -> Value {
        match value {
            Value::String(s) => Value::String(self.resolve(s)),
            Value::Array(items) => Value::Array(items.iter().map(|v| self.resolve_value(v)).collect()),
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), self.resolve_value(v)))
                    .collect(),
            ),
            other => other.clone(),
        }
    }

    /// The placeholder for a string that equals a captured value; the last capture wins on ties.
    fn placeholder(&self, value: &str) -> Option<String> {
        self.0
            .iter()
            .rev()
            .find(|(_, v)| v == value)
            .map(|(name, _)| format!("\u{ab}{name}\u{bb}"))
    }
}

/// Replaces every string equal to a captured value with `«NAME»`, at any depth. Keys are untouched.
pub fn mask(value: &Value, captures: &Captures) -> Value {
    match value {
        Value::String(s) => Value::String(captures.placeholder(s).unwrap_or_else(|| s.clone())),
        Value::Array(items) => Value::Array(items.iter().map(|v| mask(v, captures)).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.clone(), mask(v, captures)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// `_x` becomes `X` for a lowercase letter or digit `x`; any other underscore stays.
pub fn camelize(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut chars = key.chars().peekable();
    while let Some(c) = chars.next() {
        match (c, chars.peek()) {
            ('_', Some(&next)) if next.is_ascii_lowercase() || next.is_ascii_digit() => {
                out.push(next.to_ascii_uppercase());
                chars.next();
            }
            _ => out.push(c),
        }
    }
    out
}

pub fn camelize_keys(value: &Value) -> Value {
    match value {
        Value::Array(items) => Value::Array(items.iter().map(camelize_keys).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (camelize(k), camelize_keys(v)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Canonical JSON: object keys sorted, no whitespace.
pub fn canonical(value: &Value) -> String {
    let mut out = String::new();
    write_canonical(value, &mut out);
    out
}

fn write_canonical(value: &Value, out: &mut String) {
    match value {
        Value::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_canonical(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push('{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                write_canonical(&map[key], out);
            }
            out.push('}');
        }
        scalar => out.push_str(&scalar.to_string()),
    }
}

/// A list sorted by the canonical JSON of its items; anything else unchanged. Top level only.
pub fn sort_if_list(value: Value) -> Value {
    match value {
        Value::Array(items) => {
            let mut keyed: Vec<(String, Value)> = items.into_iter().map(|v| (canonical(&v), v)).collect();
            keyed.sort_by(|a, b| a.0.cmp(&b.0));
            Value::Array(keyed.into_iter().map(|(_, v)| v).collect())
        }
        other => other,
    }
}

/// The event identifier's last dot-segment, underscores to dashes, lowercased.
pub fn event_label(event: &str) -> String {
    event.rsplit('.').next().unwrap_or_default().replace('_', "-").to_lowercase()
}

/// The `events` checkpoint: each `/_dev/events` row reduced to the stack-independent fields.
/// The store event id and `recorded_on` are dropped and window order is kept.
pub fn normalize_event_rows(body: &Value, captures: &Captures) -> Value {
    let rows = body.as_array().map(Vec::as_slice).unwrap_or_default();
    let empty = Map::new();
    Value::Array(
        rows.iter()
            .map(|raw| {
                let row = raw.as_object().unwrap_or(&empty);
                let text = |key: &str| row.get(key).and_then(Value::as_str).unwrap_or_default();
                let field = |key: &str| row.get(key).cloned().unwrap_or(Value::Null);
                let mut out = Map::new();
                out.insert("aggregate".into(), Value::String(text("aggregate").to_lowercase()));
                out.insert("aggregateId".into(), mask(&field("aggregate_id"), captures));
                out.insert("event".into(), Value::String(event_label(text("event"))));
                out.insert("playhead".into(), field("playhead"));
                out.insert("payload".into(), camelize_keys(&mask(&field("payload"), captures)));
                Value::Object(out)
            })
            .collect(),
    )
}

/// A record body after normalization; `checkpoint` names the checkpoint, `None` for a step.
/// `ordered` keeps the order of a `{ items, total }` answer: its query declares `sort` (0008 section 7).
pub fn normalize_body(checkpoint: Option<&str>, body: &Value, captures: &Captures, ordered: bool) -> Value {
    if checkpoint == Some("events") {
        return normalize_event_rows(body, captures);
    }
    let body = sort_if_list(camelize_keys(&mask(body, captures)));
    if ordered { body } else { sort_items(body) }
}

/// The `items` of a `{ items, total }` answer sorted as a set, like a list body.
pub fn sort_items(value: Value) -> Value {
    match value {
        Value::Object(mut map) => {
            if let Some(items) = map.remove("items") {
                map.insert("items".to_owned(), sort_if_list(items));
            }
            Value::Object(map)
        }
        other => other,
    }
}

/// Flattens `{status, body}` to leaf field paths (`status`, `body.id`, `body[0].title`), each with
/// its canonical JSON. Empty containers are leaves, so `[]` and `{}` stay distinguishable.
pub fn flatten(status: &Value, body: &Value) -> Vec<(String, String)> {
    let mut out = vec![("status".to_owned(), canonical(status))];
    flatten_into("body", body, &mut out);
    out
}

fn flatten_into(prefix: &str, value: &Value, out: &mut Vec<(String, String)>) {
    match value {
        Value::Object(map) if !map.is_empty() => {
            for (key, child) in map {
                flatten_into(&format!("{prefix}.{key}"), child, out);
            }
        }
        Value::Array(items) if !items.is_empty() => {
            for (i, child) in items.iter().enumerate() {
                flatten_into(&format!("{prefix}[{i}]"), child, out);
            }
        }
        leaf => out.push((prefix.to_owned(), canonical(leaf))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn caps(pairs: &[(&str, &str)]) -> Captures {
        let mut c = Captures::new();
        for (n, v) in pairs {
            c.insert(n, v);
        }
        c
    }

    #[test]
    fn camelize_follows_the_underscore_lowercase_rule() {
        assert_eq!(camelize("aggregate_id"), "aggregateId");
        assert_eq!(camelize("paid_amount_2"), "paidAmount2");
        assert_eq!(camelize("customerName"), "customerName");
        // A wrong "drop every underscore" rule would turn these into "aB", "X" and "a".
        assert_eq!(camelize("a_B"), "a_B");
        assert_eq!(camelize("__x"), "_X");
        assert_eq!(camelize("a_"), "a_");
        assert_eq!(camelize("_id"), "Id");
    }

    #[test]
    fn camelize_keys_is_recursive_and_leaves_values_alone() {
        let got = camelize_keys(&json!({"order_id": "snake_value", "items": [{"line_no": 1}], "meta": {"created_at": null}}));
        assert_eq!(got, json!({"orderId": "snake_value", "items": [{"lineNo": 1}], "meta": {"createdAt": null}}));
    }

    #[test]
    fn canonical_sorts_keys_at_every_depth_and_keeps_list_order() {
        let value = json!({"b": [3, {"z": 1, "a": "x"}], "a": true});
        assert_eq!(canonical(&value), r#"{"a":true,"b":[3,{"a":"x","z":1}]}"#);
    }

    #[test]
    fn canonical_escapes_strings_as_json() {
        assert_eq!(canonical(&json!("a\"b\n")), r#""a\"b\n""#);
    }

    #[test]
    fn sort_orders_top_level_rows_by_canonical_json_only() {
        // Rows differ only in key order versus sort order: a sort on raw serialization would
        // order {"title":"a","id":"2"} before {"id":"1",...} and fail here.
        let rows = json!([
            {"title": "a", "id": "2"},
            {"id": "1", "title": "b", "tags": ["z", "a"]},
        ]);
        let sorted = sort_if_list(rows);
        assert_eq!(sorted[0]["id"], "1");
        assert_eq!(sorted[1]["id"], "2");
        assert_eq!(sorted[0]["tags"], json!(["z", "a"]), "nested lists keep their order");
        assert_eq!(sort_if_list(json!({"b": 1})), json!({"b": 1}));
    }

    #[test]
    fn mask_replaces_whole_string_matches_at_any_depth() {
        let c = caps(&[("T1", "abc"), ("T2", "def")]);
        let got = mask(&json!({"id": "abc", "rows": [{"ref": "def"}], "abc": "xabcx", "n": 1}), &c);
        assert_eq!(got["id"], "\u{ab}T1\u{bb}");
        assert_eq!(got["rows"][0]["ref"], "\u{ab}T2\u{bb}");
        // Substrings and keys are not values: a substring replace would mangle these.
        assert_eq!(got["abc"], "xabcx");
        assert_eq!(got["n"], 1);
    }

    #[test]
    fn mask_prefers_the_latest_capture_of_a_shared_value() {
        let c = caps(&[("A", "same"), ("B", "same")]);
        assert_eq!(mask(&json!("same"), &c), json!("\u{ab}B\u{bb}"));
    }

    #[test]
    fn resolve_substitutes_longer_names_first() {
        let c = caps(&[("A", "id-a"), ("A2", "id-a2")]);
        assert_eq!(c.resolve("x?id=$A2&other=$A"), "x?id=id-a2&other=id-a");
        assert_eq!(c.resolve("$UNKNOWN stays"), "$UNKNOWN stays");
        assert_eq!(
            c.resolve_value(&json!({"id": "$A", "list": ["$A2"], "n": 3})),
            json!({"id": "id-a", "list": ["id-a2"], "n": 3})
        );
    }

    #[test]
    fn event_label_takes_the_last_segment() {
        assert_eq!(event_label("todo.task.task-completion-changed"), "task-completion-changed");
        assert_eq!(event_label("App\\Task\\TASK_RENAMED"), "app\\task\\task-renamed");
        assert_eq!(event_label("Todo.Task.Task_Deleted"), "task-deleted");
        assert_eq!(event_label(""), "");
    }

    #[test]
    fn events_rows_map_to_the_contract_shape_in_window_order() {
        let c = caps(&[("T1", "id-1"), ("T2", "id-2")]);
        let body = json!([
            {"id": "evt-9", "aggregate": "Task", "aggregate_id": "id-2", "event": "todo.task.task_deleted",
             "playhead": 2, "recorded_on": "2026-01-01T00:00:00Z", "payload": {"task_id": "id-2", "title": "x"}},
            {"id": "evt-1", "aggregate": "task", "aggregate_id": "id-1", "event": "todo.task.task-added",
             "playhead": null, "recorded_on": "2026-01-01T00:00:00Z", "payload": {"id": "id-1"}},
        ]);
        let got = normalize_event_rows(&body, &c);
        let expected = json!([
            {"aggregate": "task", "aggregateId": "\u{ab}T2\u{bb}", "event": "task-deleted", "playhead": 2,
             "payload": {"taskId": "\u{ab}T2\u{bb}", "title": "x"}},
            {"aggregate": "task", "aggregateId": "\u{ab}T1\u{bb}", "event": "task-added", "playhead": null,
             "payload": {"id": "\u{ab}T1\u{bb}"}},
        ]);
        assert_eq!(got, expected);
        // Field order is part of the recorded shape.
        let keys: Vec<_> = got[0].as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["aggregate", "aggregateId", "event", "playhead", "payload"]);
    }

    #[test]
    fn events_rows_are_not_sorted_and_missing_fields_become_defaults() {
        let body = json!([{"aggregate": "b", "event": "x.z"}, {"aggregate": "a", "event": "x.y"}]);
        let got = normalize_event_rows(&body, &Captures::new());
        assert_eq!(got[0]["aggregate"], "b");
        assert_eq!(got[0]["aggregateId"], Value::Null);
        assert_eq!(got[0]["playhead"], Value::Null);
        assert_eq!(got[0]["payload"], Value::Null);
        assert_eq!(normalize_event_rows(&json!({"error": "x"}), &Captures::new()), json!([]));
    }

    #[test]
    fn normalize_body_sorts_lists_except_for_the_events_checkpoint() {
        let rows = json!([{"aggregate": "b"}, {"aggregate": "a"}]);
        assert_eq!(normalize_body(Some("list"), &rows, &Captures::new(), false)[0]["aggregate"], "a");
        assert_eq!(normalize_body(Some("events"), &rows, &Captures::new(), false)[0]["aggregate"], "b");
        assert_eq!(normalize_body(None, &rows, &Captures::new(), false)[0]["aggregate"], "a");
    }

    #[test]
    fn items_keep_their_order_only_for_a_sorted_query() {
        let body = json!({"items": [{"n": "b"}, {"n": "a"}], "total": 2});
        // A runner that sorted every envelope would erase the order the golden pins.
        assert_eq!(normalize_body(Some("by-name"), &body, &Captures::new(), true)["items"][0]["n"], "b");
        assert_eq!(normalize_body(Some("map-all"), &body, &Captures::new(), false)["items"][0]["n"], "a");
        assert_eq!(normalize_body(Some("map-all"), &body, &Captures::new(), false)["total"], 2);
    }

    #[test]
    fn normalize_sorts_after_masking() {
        // Ids that sort one way raw and the other way masked: sorting before masking gets it wrong.
        let c = caps(&[("A", "zzz"), ("B", "aaa")]);
        let got = normalize_body(None, &json!([{"id": "aaa"}, {"id": "zzz"}]), &c, false);
        assert_eq!(got, json!([{"id": "\u{ab}A\u{bb}"}, {"id": "\u{ab}B\u{bb}"}]));
    }

    #[test]
    fn flatten_yields_leaf_paths_and_keeps_empty_containers() {
        let got = flatten(&json!(200), &json!({"id": "x", "rows": [{"t": 1}], "none": [], "obj": {}, "n": null}));
        let expected: Vec<(String, String)> = [
            ("status", "200"),
            ("body.id", "\"x\""),
            ("body.rows[0].t", "1"),
            ("body.none", "[]"),
            ("body.obj", "{}"),
            ("body.n", "null"),
        ]
        .iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect();
        assert_eq!(got, expected);
        assert_eq!(flatten(&json!(404), &json!("plain")), vec![("status".into(), "404".into()), ("body".into(), "\"plain\"".into())]);
    }
}
