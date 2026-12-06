//! Naming helpers. ESDM identifiers are kebab-case (`^[a-z][a-z0-9-]*$`); generated code needs
//! StudlyCase types, camelCase members and snake_case table names. These define wire strings.

/// `order-item` -> `OrderItem`; splits on runs of `-`, `_` and space.
pub fn studly(value: &str) -> String {
    value
        .split(['-', '_', ' '])
        .filter(|part| !part.is_empty())
        .map(upper_first)
        .collect()
}

/// `order-item` -> `orderItem`.
pub fn camel(value: &str) -> String {
    lower_first(&studly(value))
}

/// `order-item` and `orderItem` -> `order_item`.
pub fn snake(value: &str) -> String {
    let replaced = value.replace('-', "_");
    let mut out = String::with_capacity(replaced.len() + 4);
    let mut previous: Option<char> = None;
    for c in replaced.chars() {
        if c.is_ascii_uppercase()
            && previous.is_some_and(|p| p.is_ascii_lowercase() || p.is_ascii_digit())
        {
            out.push('_');
        }
        out.push(c);
        previous = Some(c);
    }

    out.to_lowercase()
}

fn upper_first(part: &str) -> String {
    let mut chars = part.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().chain(chars).collect(),
        None => String::new(),
    }
}

fn lower_first(part: &str) -> String {
    let mut chars = part.chars();
    match chars.next() {
        Some(first) => first.to_lowercase().chain(chars).collect(),
        None => String::new(),
    }
}
