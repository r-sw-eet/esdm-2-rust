//! Differential test against the TypeScript sibling: every corpus entry must parse to the same
//! AST, or fail with the same message, and bind with the same errors. `fixtures/oracle.ts` records it.

use esdm_feel::{Mapping, Node, parse, parse_mapping, validate_mapping, validation_errors};
use serde_json::{Value, json};

fn num(v: f64) -> Value {
    if v.fract() == 0.0 {
        json!(v as i64)
    } else {
        json!(v)
    }
}

/// The sibling's AST shape: `{ t: ..., ... }`.
fn shape(node: &Node) -> Value {
    match node {
        Node::Or(l, r) => json!({ "t": "or", "l": shape(l), "r": shape(r) }),
        Node::And(l, r) => json!({ "t": "and", "l": shape(l), "r": shape(r) }),
        Node::Not(e) => json!({ "t": "not", "e": shape(e) }),
        Node::Bin { op, l, r } => {
            json!({ "t": "bin", "op": op.as_str(), "l": shape(l), "r": shape(r) })
        }
        Node::In { e, list } => {
            json!({ "t": "in", "e": shape(e), "list": list.iter().map(shape).collect::<Vec<_>>() })
        }
        Node::Id(name) => json!({ "t": "id", "name": name }),
        Node::Str(v) => json!({ "t": "str", "v": v }),
        Node::Num(v) => json!({ "t": "num", "v": num(*v) }),
        Node::Bool(v) => json!({ "t": "bool", "v": v }),
        Node::Null => json!({ "t": "null" }),
        Node::Neg(e) => json!({ "t": "neg", "e": shape(e) }),
        Node::Cond { c, a, b } => {
            json!({ "t": "cond", "c": shape(c), "a": shape(a), "b": shape(b) })
        }
        Node::Path { target, property } => {
            json!({ "t": "path", "target": shape(target), "property": property })
        }
        Node::Quant {
            every,
            variable,
            collection,
            predicate,
        } => json!({
            "t": "quant", "every": every, "variable": variable,
            "collection": shape(collection), "predicate": shape(predicate)
        }),
        Node::Call { func, args } => {
            json!({ "t": "call", "fn": func, "args": args.iter().map(shape).collect::<Vec<_>>() })
        }
        Node::Filter { list, predicate } => {
            json!({ "t": "filter", "list": shape(list), "predicate": shape(predicate) })
        }
        Node::Context(entries) => {
            json!({ "t": "context", "entries": entries.iter().map(|(k, v)| json!([k, shape(v)])).collect::<Vec<_>>() })
        }
    }
}

fn mapping_shape(mapping: &Mapping) -> Value {
    Value::Array(
        mapping
            .entries
            .iter()
            .map(|(k, v)| json!([k, shape(v)]))
            .collect(),
    )
}

struct Corpus {
    allowed: Vec<String>,
    types: Vec<(String, String)>,
    oracle: Value,
}

fn load() -> Corpus {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    let corpus: Value =
        serde_json::from_str(&std::fs::read_to_string(format!("{dir}/corpus.json")).unwrap())
            .unwrap();
    let oracle: Value =
        serde_json::from_str(&std::fs::read_to_string(format!("{dir}/oracle.json")).unwrap())
            .unwrap();
    let allowed = corpus["allowed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect();
    let types = corpus["types"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| (k.clone(), v.as_str().unwrap().to_owned()))
        .collect();
    Corpus {
        allowed,
        types,
        oracle,
    }
}

fn check(expected: &Value, actual: Result<Value, String>, errors: impl FnOnce() -> Vec<String>) {
    let source = &expected["source"];
    match actual {
        Ok(ast) => {
            assert_eq!(Some(&ast), expected.get("ok"), "AST differs for {source}");
            assert_eq!(
                json!(errors()),
                expected["errors"],
                "binding differs for {source}"
            );
        }
        Err(message) => assert_eq!(
            Some(&json!(message)),
            expected.get("error"),
            "error differs for {source}"
        ),
    }
}

#[test]
fn expressions_match_the_typescript_sibling() {
    let corpus = load();
    let allowed: Vec<&str> = corpus.allowed.iter().map(String::as_str).collect();
    let types: Vec<(&str, &str)> = corpus
        .types
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    let cases = corpus.oracle["expressions"].as_array().unwrap();
    assert!(cases.len() > 80, "the oracle lost its corpus");

    for expected in cases {
        let parsed = parse(expected["source"].as_str().unwrap());
        let errors = || validation_errors(parsed.as_ref().unwrap(), &allowed, &types);
        check(
            expected,
            parsed.as_ref().map(shape).map_err(|e| e.message.clone()),
            errors,
        );
    }
}

#[test]
fn mappings_match_the_typescript_sibling() {
    let corpus = load();
    let allowed: Vec<&str> = corpus.allowed.iter().map(String::as_str).collect();

    for expected in corpus.oracle["mappings"].as_array().unwrap() {
        let parsed = parse_mapping(expected["source"].as_str().unwrap());
        let errors = || {
            validate_mapping(parsed.as_ref().unwrap(), &allowed, &[])
                .err()
                .map(|e| e.errors)
                .unwrap_or_default()
        };
        check(
            expected,
            parsed
                .as_ref()
                .map(mapping_shape)
                .map_err(|e| e.message.clone()),
            errors,
        );
    }
}
