use crate::ast::Node;
use crate::error::{ParseError, ValidationError};
use crate::parser::parse;
use crate::validate::validation_errors;

/// A FEEL context literal, `{ requestId: id, name: customerName }`, as proposal 0005 uses it to say
/// what a reaction's emitted command carries. Entries keep the author's order.
#[derive(Debug, Clone, PartialEq)]
pub struct Mapping {
    pub entries: Vec<(String, Node)>,
}

impl Mapping {
    pub fn get(&self, key: &str) -> Option<&Node> {
        self.entries.iter().find(|(k, _)| k == key).map(|(_, v)| v)
    }

    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.entries.iter().map(|(k, _)| k.as_str())
    }
}

/// Splits the context literal into entries; each value is an ordinary FEEL expression.
pub fn parse_mapping(source: &str) -> Result<Mapping, ParseError> {
    let body = source.trim();
    if !body.starts_with('{') || !body.ends_with('}') {
        return Err(ParseError::new(
            "A mapping must be a FEEL context literal: { key: expression, ... }",
        ));
    }

    let mut entries: Vec<(String, Node)> = Vec::new();
    let inner = if body.len() >= 2 {
        &body[1..body.len() - 1]
    } else {
        ""
    };
    for entry in split_top_level(inner) {
        if entry.trim().is_empty() {
            continue;
        }
        let Some(colon) = colon_at(entry) else {
            return Err(ParseError::new(format!(
                "Mapping entry is not \"key: expression\": \"{}\"",
                entry.trim()
            )));
        };
        let key = entry[..colon].trim();
        if !is_field_name(key) {
            return Err(ParseError::new(format!(
                "Mapping key is not a field name: \"{key}\""
            )));
        }
        if entries.iter().any(|(k, _)| k == key) {
            return Err(ParseError::new(format!("Mapping assigns \"{key}\" twice")));
        }
        let value = parse(&entry[colon + 1..])?;
        if value.has_context() {
            return Err(ParseError::context());
        }
        entries.push((key.to_owned(), value));
    }

    if entries.is_empty() {
        return Err(ParseError::new("A mapping must assign at least one field"));
    }

    Ok(Mapping { entries })
}

/// Binding and arithmetic errors for every value, prefixed with the key they came from.
pub fn validate_mapping(mapping: &Mapping, allowed: &[&str], types: &[(&str, &str)]) -> Result<(), ValidationError> {
    let errors: Vec<String> = mapping
        .entries
        .iter()
        .flat_map(|(key, value)| {
            validation_errors(value, allowed, types)
                .into_iter()
                .map(move |e| format!("{key}: {e}"))
        })
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationError { errors })
    }
}

fn is_field_name(key: &str) -> bool {
    let mut chars = key.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Walks the delimiters a context literal nests, calling `at_top` for each top-level byte outside strings.
fn scan(text: &str, mut at_top: impl FnMut(usize, u8) -> bool) {
    let mut depth = 0i32;
    let mut in_string = false;
    for (i, c) in text.bytes().enumerate() {
        match c {
            b'"' => in_string = !in_string,
            b'(' | b'[' | b'{' if !in_string => depth += 1,
            b')' | b']' | b'}' if !in_string => depth -= 1,
            _ if !in_string && depth == 0 && at_top(i, c) => return,
            _ => {}
        }
    }
}

fn split_top_level(body: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    scan(body, |i, c| {
        if c == b',' {
            parts.push(&body[start..i]);
            start = i + 1;
        }
        false
    });
    parts.push(&body[start..]);
    parts
}

fn colon_at(entry: &str) -> Option<usize> {
    let mut found = None;
    scan(entry, |i, c| {
        if c == b':' {
            found = Some(i);
            return true;
        }
        false
    });
    found
}
