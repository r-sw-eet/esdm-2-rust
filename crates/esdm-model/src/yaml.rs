use serde_json::{Map, Number, Value};
use yaml_rust2::{Yaml, YamlLoader};

/// Parses a YAML 1.2 stream (core schema, so `on:` stays a string) into one JSON value per document.
pub fn parse_documents(source: &str) -> Result<Vec<Value>, String> {
    let documents = YamlLoader::load_from_str(source).map_err(|e| e.to_string())?;

    Ok(documents.iter().map(to_json).collect())
}

fn to_json(node: &Yaml) -> Value {
    match node {
        Yaml::Null | Yaml::BadValue | Yaml::Alias(_) => Value::Null,
        Yaml::Boolean(b) => Value::Bool(*b),
        Yaml::Integer(i) => Value::Number((*i).into()),
        Yaml::Real(_) => real(node),
        Yaml::String(s) => Value::String(s.clone()),
        Yaml::Array(items) => Value::Array(items.iter().map(to_json).collect()),
        Yaml::Hash(hash) => {
            let mut map = Map::new();
            for (key, value) in hash {
                map.insert(key_string(key), to_json(value));
            }
            Value::Object(map)
        }
    }
}

// JSON cannot hold the non-finite floats, so they keep the spelling JavaScript's String() gives them.
fn real(node: &Yaml) -> Value {
    match node.as_f64() {
        Some(f) if f.is_nan() => Value::String("NaN".to_string()),
        Some(f) if f.is_infinite() => {
            Value::String(if f > 0.0 { "Infinity" } else { "-Infinity" }.to_string())
        }
        Some(f) => Number::from_f64(f).map_or(Value::Null, Value::Number),
        None => Value::Null,
    }
}

fn key_string(key: &Yaml) -> String {
    match key {
        Yaml::String(s) | Yaml::Real(s) => s.clone(),
        Yaml::Integer(i) => i.to_string(),
        Yaml::Boolean(b) => b.to_string(),
        Yaml::Null => "null".to_string(),
        Yaml::Array(_) | Yaml::Hash(_) | Yaml::Alias(_) | Yaml::BadValue => format!("{key:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_stays_a_string_key() {
        let docs = parse_documents(
            "transitions:\n  - { on: task-added, to: open }\n  - on: x\n    to: y\n",
        )
        .unwrap();
        let transitions = docs[0]["transitions"].as_array().unwrap();
        assert_eq!(transitions[0]["on"], "task-added");
        assert_eq!(transitions[1]["on"], "x");
        assert!(transitions[0].get("true").is_none());
    }

    #[test]
    fn yes_no_off_stay_strings() {
        let docs = parse_documents("a: yes\nb: no\nc: off\nd: true\ne: ~\n").unwrap();
        assert_eq!(docs[0]["a"], "yes");
        assert_eq!(docs[0]["b"], "no");
        assert_eq!(docs[0]["c"], "off");
        assert_eq!(docs[0]["d"], true);
        assert_eq!(docs[0]["e"], Value::Null);
    }

    #[test]
    fn keeps_numbers_and_key_order() {
        let docs = parse_documents("z: 1\na: 2.5\nm: 1e3\n").unwrap();
        let keys: Vec<_> = docs[0].as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["z", "a", "m"]);
        assert_eq!(docs[0]["z"], 1);
        assert_eq!(docs[0]["a"], 2.5);
    }

    #[test]
    fn splits_multi_document_streams() {
        let docs: Vec<_> = parse_documents("kind: a\n---\nkind: b\n---\n")
            .unwrap()
            .into_iter()
            .filter(Value::is_object)
            .collect();
        assert_eq!(docs.len(), 2);
        assert_eq!(docs[1]["kind"], "b");
    }
}
