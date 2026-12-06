//! YAML 1.2 documents (scenarios, registry, compose files) as JSON values.

use anyhow::{Context, Result};
use serde_json::{Map, Number, Value};
use yaml_rust2::{Yaml, YamlLoader};

/// Parses the first document of `source`; an empty source is `null`.
pub fn parse(source: &str) -> Result<Value> {
    let docs = YamlLoader::load_from_str(source).context("invalid YAML")?;
    Ok(docs.first().map(to_json).unwrap_or(Value::Null))
}

/// Every document of `source`.
pub fn parse_all(source: &str) -> Result<Vec<Value>> {
    let docs = YamlLoader::load_from_str(source).context("invalid YAML")?;
    Ok(docs.iter().map(to_json).collect())
}

fn to_json(node: &Yaml) -> Value {
    match node {
        Yaml::Null | Yaml::BadValue | Yaml::Alias(_) => Value::Null,
        Yaml::Boolean(b) => Value::Bool(*b),
        Yaml::Integer(i) => Value::Number((*i).into()),
        Yaml::Real(raw) => raw
            .parse::<f64>()
            .ok()
            .and_then(Number::from_f64)
            .map_or_else(|| Value::String(raw.clone()), Value::Number),
        Yaml::String(s) => Value::String(s.clone()),
        Yaml::Array(items) => Value::Array(items.iter().map(to_json).collect()),
        Yaml::Hash(hash) => {
            let mut out = Map::new();
            for (key, value) in hash {
                out.insert(key_string(key), to_json(value));
            }
            Value::Object(out)
        }
    }
}

fn key_string(key: &Yaml) -> String {
    match key {
        Yaml::String(s) | Yaml::Real(s) => s.clone(),
        Yaml::Integer(i) => i.to_string(),
        Yaml::Boolean(b) => b.to_string(),
        _ => "null".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn yaml_1_2_keeps_on_and_yes_as_strings() {
        // A YAML 1.1 parser would turn these into booleans.
        let value = parse("on: yes\nlist: [1, 2.5, ~]\n").unwrap();
        assert_eq!(value, json!({"on": "yes", "list": [1, 2.5, null]}));
    }

    #[test]
    fn mapping_order_is_preserved() {
        let value = parse("b: 1\na: 2\n").unwrap();
        let keys: Vec<_> = value.as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["b", "a"]);
    }
}
