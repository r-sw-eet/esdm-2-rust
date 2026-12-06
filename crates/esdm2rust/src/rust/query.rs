//! Query parameters (proposal 0008) and the search index (proposal 0009): what a FEEL query
//! compiles to. A constraint becomes a Mongo filter built from the request, a `sort` value a
//! sort document (or, on a search index, sort keys for the in-memory order).

use esdm_feel::{Node, Op};
use esdm_model::{Field, Query, ReadModel};
use serde_json::{Map, Value, json};

use super::types::{key, rust_string};

pub const RESERVED: [&str; 5] = ["page", "pageSize", "sort", "q", "near"];
const DEFAULT_PAGE_SIZE: u64 = 50;
const DEFAULT_MAX_PAGE_SIZE: u64 = 200;

/// One compiled constraint: the parameters it needs, the row fields it names, the filter code.
#[derive(Debug, Clone, PartialEq)]
pub struct Constraint {
    pub name: String,
    pub params: Vec<String>,
    pub fields: Vec<String>,
    /// A Rust expression of type `serde_json::Value`, the filter document, over `p`.
    pub filter: String,
}

/// One `sort` enum value: its fields in order, each `(field, descending)`.
#[derive(Debug, Clone, PartialEq)]
pub struct SortValue {
    pub value: String,
    pub fields: Vec<(String, bool)>,
}

/// Whether the query goes through the 0009 search path.
pub fn is_search(read_model: &ReadModel) -> bool {
    read_model.is_search_index() && read_model.annotation("esdm-extensions.io/search-fields").is_some()
}

/// The parameter schema the runtime checks a request against; a list query always pages.
pub fn params_schema(query: &Query) -> Value {
    let mut properties = Map::new();
    for field in &query.parameters.fields {
        properties.insert(field.name.clone(), Value::Object(field.schema.clone()));
    }
    if query.is_list {
        properties.entry("page").or_insert_with(|| json!({ "type": "integer", "minimum": 1, "default": 1 }));
        properties.entry("pageSize").or_insert_with(|| {
            json!({ "type": "integer", "minimum": 1, "maximum": DEFAULT_MAX_PAGE_SIZE, "default": DEFAULT_PAGE_SIZE })
        });
        if let Some(size) = properties.get_mut("pageSize").and_then(Value::as_object_mut) {
            size.entry("default").or_insert(json!(DEFAULT_PAGE_SIZE));
        }
    }
    let required: Vec<&str> = query.parameters.fields.iter().filter(|f| f.required).map(|f| f.name.as_str()).collect();
    json!({ "properties": properties, "required": required })
}

pub fn sort_values(query: &Query) -> Vec<SortValue> {
    let Some(sort) = query.parameters.field("sort") else {
        return Vec::new();
    };
    sort.schema
        .get("enum")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(|value| SortValue {
            value: value.to_owned(),
            fields: value
                .split(',')
                .map(str::trim)
                .map(|f| match f.strip_prefix('-') {
                    Some(name) => (name.to_owned(), true),
                    None => (f.to_owned(), false),
                })
                .collect(),
        })
        .collect()
}

/// A string column that sorts by its sort copy: not a `date` or `date-time`.
pub fn is_text(field: &Field) -> bool {
    field.json_type == "string" && !matches!(field.format.as_deref(), Some("date" | "date-time"))
}

/// The text fields some FEEL query sorts a read model by, which the projector keeps a copy of.
pub fn sorted_text_fields<'a>(read_model: &'a ReadModel, queries: &[&Query]) -> Vec<&'a Field> {
    let mut out: Vec<&Field> = Vec::new();
    for query in queries.iter().filter(|q| q.read_model == read_model.name) {
        for value in sort_values(query) {
            for (name, _) in value.fields {
                if let Some(field) = read_model.columns.field(&name)
                    && is_text(field)
                    && !out.iter().any(|f| f.name == field.name)
                {
                    out.push(field);
                }
            }
        }
    }
    out
}

/// Compiles every constraint of a FEEL query (0008 section 2), checking E1, E2 and E5.
pub fn constraints(query: &Query, read_model: &ReadModel) -> Result<Vec<Constraint>, String> {
    let mut out = Vec::new();
    for constraint in &query.constraints {
        let node = esdm_feel::parse(&constraint.rule).map_err(|e| format!("{} constraint {}: {e}", query.name, constraint.name))?;
        let mut compiled = Constraint { name: constraint.name.clone(), params: Vec::new(), fields: Vec::new(), filter: String::new() };
        compiled.filter = selector(&node, query, read_model, &mut compiled)
            .map_err(|e| format!("{} constraint {} (E1/E2): {e}", query.name, constraint.name))?;
        out.push(compiled);
    }
    if !out.is_empty() {
        for field in &query.parameters.fields {
            if !RESERVED.contains(&field.name.as_str()) && !out.iter().any(|c| c.params.contains(&field.name)) {
                return Err(format!("{} (E5): parameter {} is named by no constraint", query.name, field.name));
            }
        }
    }
    Ok(out)
}

fn row_field(node: &Node, read_model: &ReadModel) -> Result<Option<String>, String> {
    let Node::Path { target, property } = node else { return Ok(None) };
    let Node::Id(root) = &**target else { return Ok(None) };
    if root != "row" {
        return Ok(None);
    }
    if !read_model.columns.has(property) {
        return Err(format!("row.{property} is not a field of read model {}", read_model.name));
    }
    Ok(Some(property.clone()))
}

fn param<'a>(node: &'a Node, query: &Query) -> Result<Option<&'a str>, String> {
    let Node::Id(name) = node else { return Ok(None) };
    if !query.parameters.has(name) {
        return Err(format!("{name} is neither row nor a parameter"));
    }
    Ok(Some(name))
}

fn literal(node: &Node) -> Option<Value> {
    match node {
        Node::Str(s) => Some(Value::from(s.clone())),
        Node::Num(n) => serde_json::Number::from_f64(*n).map(|n| {
            if n.as_f64().is_some_and(|f| f.fract() == 0.0) { json!(n.as_f64().unwrap_or(0.0) as i64) } else { Value::Number(n) }
        }),
        Node::Bool(b) => Some(Value::Bool(*b)),
        Node::Null => Some(Value::Null),
        _ => None,
    }
}

/// A parameter (`p["name"].clone()`) or a literal, as code inside `json!`.
fn operand(node: &Node, query: &Query, c: &mut Constraint) -> Result<String, String> {
    if let Some(name) = param(node, query)? {
        if !c.params.iter().any(|p| p == name) {
            c.params.push(name.to_owned());
        }
        return Ok(format!("p[{}].clone()", rust_string(name)));
    }
    literal(node).map(|v| v.to_string()).ok_or_else(|| "a comparison needs a parameter or a literal".to_owned())
}

fn note_field(c: &mut Constraint, field: &str) {
    if !c.fields.iter().any(|f| f == field) {
        c.fields.push(field.to_owned());
    }
}

fn mongo_op(op: Op) -> Option<&'static str> {
    Some(match op {
        Op::Eq => "$eq",
        Op::Ne => "$ne",
        Op::Lt => "$lt",
        Op::Le => "$lte",
        Op::Gt => "$gt",
        Op::Ge => "$gte",
        _ => return None,
    })
}

fn flipped(op: Op) -> Op {
    match op {
        Op::Lt => Op::Gt,
        Op::Le => Op::Ge,
        Op::Gt => Op::Lt,
        Op::Ge => Op::Le,
        other => other,
    }
}

/// The filter document of a selector, as a `json!` expression.
fn selector(node: &Node, query: &Query, rm: &ReadModel, c: &mut Constraint) -> Result<String, String> {
    match node {
        Node::And(l, r) => Ok(format!("serde_json::json!({{ \"$and\": [{}, {}] }})", selector(l, query, rm, c)?, selector(r, query, rm, c)?)),
        Node::Or(l, r) => Ok(format!("serde_json::json!({{ \"$or\": [{}, {}] }})", selector(l, query, rm, c)?, selector(r, query, rm, c)?)),
        Node::Not(e) => Ok(format!("serde_json::json!({{ \"$nor\": [{}] }})", selector(e, query, rm, c)?)),
        Node::Bin { op, l, r } => {
            let mongo = mongo_op(*op).ok_or("arithmetic is not part of a selector")?;
            let (field, value, op) = match (row_field(l, rm)?, row_field(r, rm)?) {
                (Some(f), None) => (f, &**r, *op),
                (None, Some(f)) => (f, &**l, flipped(*op)),
                _ => return Err("a comparison needs exactly one row.<field>".to_owned()),
            };
            let mongo = mongo_op(op).unwrap_or(mongo);
            note_field(c, &field);
            let value = operand(value, query, c)?;
            Ok(format!("serde_json::json!({{ {}: {{ {}: {value} }} }})", rust_string(&key(&field)), rust_string(mongo)))
        }
        Node::Call { func, args } if func == "list contains" && args.len() == 2 => {
            if let Some(field) = row_field(&args[1], rm)? {
                let value = operand(&args[0], query, c)?;
                note_field(c, &field);
                return Ok(format!("serde_json::json!({{ {}: {{ \"$in\": {value} }} }})", rust_string(&key(&field))));
            }
            if let Some(field) = row_field(&args[0], rm)? {
                let value = operand(&args[1], query, c)?;
                note_field(c, &field);
                return Ok(format!("serde_json::json!({{ {}: {value} }})", rust_string(&key(&field))));
            }
            Err("list contains needs row.<field> as one argument".to_owned())
        }
        Node::Quant { every: false, variable, collection, predicate } => {
            let field = row_field(collection, rm)?.ok_or("some ... in needs row.<list field>")?;
            let Node::Call { func, args } = &**predicate else {
                return Err("some ... satisfies needs list contains(<list parameter>, x)".to_owned());
            };
            if func != "list contains" || args.len() != 2 || args[1] != Node::Id(variable.clone()) {
                return Err("some ... satisfies needs list contains(<list parameter>, x)".to_owned());
            }
            let value = operand(&args[0], query, c)?;
            note_field(c, &field);
            Ok(format!("serde_json::json!({{ {}: {{ \"$in\": {value} }} }})", rust_string(&key(&field))))
        }
        other => Err(format!("{other:?} is not a selector")),
    }
}

/// E3, E4 and E6 of 0008, and E2 to E9 of 0009, for one FEEL query.
pub fn validate(query: &Query, read_model: &ReadModel) -> Result<(), String> {
    let fail = |code: &str, why: String| Err(format!("query {} ({code}): {why}", query.name));
    let search = is_search(read_model);
    for name in ["page", "pageSize"] {
        if let Some(field) = query.parameters.field(name) {
            if !query.is_list {
                return fail("0008 E6", format!("a one-row query declares {name}"));
            }
            if field.json_type != "integer" {
                return fail("0008 E6", format!("{name} must be an integer"));
            }
        }
    }
    if let Some(size) = query.parameters.field("pageSize") {
        let Some(max) = size.schema.get("maximum").and_then(Value::as_f64) else {
            return fail("0008 E4", "pageSize needs a maximum".to_owned());
        };
        if size.schema.get("default").and_then(Value::as_f64).is_some_and(|d| d > max) {
            return fail("0008 E4", "the pageSize default is above its maximum".to_owned());
        }
    }
    if let Some(sort) = query.parameters.field("sort") {
        if !query.is_list {
            return fail("0008 E6", "a one-row query declares sort".to_owned());
        }
        if sort.json_type != "string" || !sort.schema.contains_key("enum") {
            return fail("0008 E6", "sort must be a string with an enum".to_owned());
        }
    }
    for value in sort_values(query) {
        for (name, descending) in &value.fields {
            match name.as_str() {
                "relevance" | "distance" if search => {
                    if *descending {
                        return fail("0009 E5/E6", format!("-{name} is not allowed"));
                    }
                    if name == "relevance" && !query.parameters.has("q") {
                        return fail("0009 E5", "relevance needs q".to_owned());
                    }
                    if name == "distance"
                        && (!query.parameters.has("near") || read_model.annotation("esdm-extensions.io/geo-point").is_none())
                    {
                        return fail("0009 E6", "distance needs near and a geo-point".to_owned());
                    }
                }
                _ => {
                    let required = read_model.columns.field(name).is_some_and(|f| f.required);
                    if !required {
                        return fail("0008 E3", format!("sort field {name} is not a required field of {}", read_model.name));
                    }
                }
            }
        }
    }
    let has_search_params = query.parameters.has("q") || query.parameters.has("near") || query.annotation("esdm-extensions.io/facets").is_some();
    if !query.is_list && has_search_params {
        return fail("0009 E8", "a one-row query takes no q, near or facets".to_owned());
    }
    if let Some(q) = query.parameters.field("q") {
        if !search {
            return fail("0009 E3", format!("q needs search fields on {}", read_model.name));
        }
        if q.json_type != "string" || !q.schema.contains_key("maxLength") {
            return fail("0009 E3", "q must be a string with a maxLength".to_owned());
        }
    }
    for facet in facets(query) {
        let ok = read_model.columns.field(&facet).is_some_and(is_strings);
        if !ok {
            return fail("0009 E4", format!("facet {facet} is not a string or string list of {}", read_model.name));
        }
    }
    Ok(())
}

fn is_strings(field: &Field) -> bool {
    field.json_type == "string" || (field.json_type == "array" && field.element.as_ref().is_some_and(|e| e.json_type == "string"))
}

pub fn facets(query: &Query) -> Vec<String> {
    list_annotation(query.annotation("esdm-extensions.io/facets"))
}

fn list_annotation(value: Option<&str>) -> Vec<String> {
    value.map(|v| v.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_owned).collect()).unwrap_or_default()
}

/// The settings of a search index (0009 section 1), checked against E1, E2, E7 and E9.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchSpec {
    pub fields: Vec<(String, f64)>,
    pub prefix: Option<usize>,
    pub typos: Option<(usize, usize)>,
    pub second_spelling: bool,
    pub synonyms: Vec<(String, Vec<String>)>,
    pub stemming: bool,
    pub branch_fields: Option<Vec<String>>,
    pub geo: Option<(String, String)>,
}

pub fn search_spec(read_model: &ReadModel) -> Result<Option<SearchSpec>, String> {
    let name = &read_model.name;
    let ann = |k: &str| read_model.annotation(&format!("esdm-extensions.io/{k}"));
    if !read_model.is_search_index() {
        if ann("search-fields").is_some() || ann("geo-point").is_some() {
            return Err(format!("read model {name} (0009 E1): search-fields or geo-point without paradigm: search-index"));
        }
        return Ok(None);
    }
    let Some(raw_fields) = ann("search-fields") else {
        for setting in ["search-prefix", "search-typos", "search-second-spelling", "search-synonyms", "search-stemming", "search-prefixes"] {
            if ann(setting).is_some() {
                return Err(format!("read model {name} (0009 E9): {setting} without search-fields"));
            }
        }
        return Ok(None);
    };
    let mut fields = Vec::new();
    for entry in list_annotation(Some(raw_fields)) {
        let (field, weight) = match entry.split_once('^') {
            Some((f, w)) => (f.trim().to_owned(), w.trim().parse::<f64>().map_err(|_| format!("read model {name} (0009 E2): weight {w}"))?),
            None => (entry.clone(), 1.0),
        };
        if weight <= 0.0 || (weight * 2.0).fract() != 0.0 {
            return Err(format!("read model {name} (0009 E2): weight {weight} is not a positive multiple of 0.5"));
        }
        if !read_model.columns.field(&field).is_some_and(is_strings) {
            return Err(format!("read model {name} (0009 E2): search field {field} is not a string or string list"));
        }
        fields.push((field, weight));
    }
    let e9 = |setting: &str, value: &str| format!("read model {name} (0009 E9): {setting} {value:?}");
    let prefix = match ann("search-prefix").unwrap_or("3") {
        "off" => None,
        n => Some(n.trim().parse::<usize>().ok().filter(|n| *n >= 1).ok_or_else(|| e9("search-prefix", n))?),
    };
    let typos = match ann("search-typos").unwrap_or("5, 9") {
        "off" => None,
        text => {
            let parts: Vec<Option<usize>> = text.split(',').map(|p| p.trim().parse().ok()).collect();
            match parts.as_slice() {
                [Some(a), Some(b)] if *a >= 1 && a <= b => Some((*a, *b)),
                _ => return Err(e9("search-typos", text)),
            }
        }
    };
    let second_spelling = match ann("search-second-spelling").unwrap_or("on") {
        "on" => true,
        "off" => false,
        other => return Err(e9("search-second-spelling", other)),
    };
    let stemming = match ann("search-stemming").unwrap_or("off") {
        "off" => false,
        "light" => true,
        other => return Err(e9("search-stemming", other)),
    };
    let mut synonyms = Vec::new();
    for line in ann("search-synonyms").unwrap_or("").lines().map(str::trim).filter(|l| !l.is_empty()) {
        let (a, rest) = line.split_once('=').ok_or_else(|| e9("search-synonyms", line))?;
        synonyms.push((a.trim().to_owned(), list_annotation(Some(rest))));
    }
    let branch_fields = match ann("search-prefixes").unwrap_or("").trim() {
        "" => None,
        "branches" => Some(vec!["branchTitles".to_owned()]),
        other => {
            let listed = other.strip_prefix("branches:").ok_or_else(|| e9("search-prefixes", other))?;
            Some(list_annotation(Some(listed)))
        }
    };
    if let Some(branches) = &branch_fields
        && !branches.iter().any(|b| read_model.columns.has(b))
    {
        return Err(format!("read model {name} (0009 E9): search-prefixes names no field of the schema"));
    }
    let geo = match ann("geo-point") {
        None => None,
        Some(text) => {
            let parts = list_annotation(Some(text));
            let [lat, lng] = parts.as_slice() else {
                return Err(format!("read model {name} (0009 E7): geo-point needs two fields"));
            };
            for f in [lat, lng] {
                if !read_model.columns.field(f).is_some_and(|c| c.json_type == "number" && c.required) {
                    return Err(format!("read model {name} (0009 E7): geo-point field {f} is not a required number"));
                }
            }
            Some((lat.clone(), lng.clone()))
        }
    };
    Ok(Some(SearchSpec { fields, prefix, typos, second_spelling, synonyms, stemming, branch_fields, geo }))
}

fn option<T>(value: Option<T>, f: impl Fn(T) -> String) -> String {
    value.map_or_else(|| "None".to_owned(), |v| format!("Some({})", f(v)))
}

fn f64_literal(v: f64) -> String {
    super::types::float_literal(v)
}

/// The `search::Spec` static of a read model.
pub fn spec_static(name: &str, spec: &SearchSpec) -> String {
    let fields: Vec<String> = spec.fields.iter().map(|(f, w)| format!("({}, {})", rust_string(&key(f)), f64_literal(*w))).collect();
    let synonyms: Vec<String> = spec
        .synonyms
        .iter()
        .map(|(a, bs)| format!("({}, &[{}])", rust_string(a), bs.iter().map(|b| rust_string(b)).collect::<Vec<_>>().join(", ")))
        .collect();
    let mut out = Vec::new();
    out.push(format!("pub static {name}: search::Spec = search::Spec {{"));
    out.push(format!("    fields: &[{}],", fields.join(", ")));
    out.push(format!("    prefix: {},", option(spec.prefix, |p| p.to_string())));
    out.push(format!("    typos: {},", option(spec.typos, |(a, b)| format!("({a}, {b})"))));
    out.push(format!("    second_spelling: {},", spec.second_spelling));
    out.push(format!("    synonyms: &[{}],", synonyms.join(", ")));
    out.push(format!("    stemming: {},", spec.stemming));
    out.push(format!(
        "    branch_fields: {},",
        option(spec.branch_fields.as_ref(), |b| format!("&[{}]", b.iter().map(|f| rust_string(&key(f))).collect::<Vec<_>>().join(", ")))
    ));
    out.push(format!("    geo: {},", option(spec.geo.as_ref(), |(a, b)| format!("({}, {})", rust_string(&key(a)), rust_string(&key(b))))));
    out.push("};".to_owned());
    out.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use esdm_model::{NamedRule, Schema};

    fn read_model(raw: Value, annotations: Value) -> ReadModel {
        ReadModel {
            name: "companies".into(),
            domain: "d".into(),
            bounded_context: "c".into(),
            paradigm: annotations.get("paradigm").and_then(Value::as_str).map(str::to_owned),
            columns: Schema::from_raw(raw.as_object().unwrap()),
            projections: Vec::new(),
            annotations: annotations.as_object().unwrap().clone(),
        }
    }

    fn companies() -> ReadModel {
        read_model(
            json!({ "properties": { "id": {"type": "string"}, "name": {"type": "string"}, "district": {"type": "string"},
                    "branchCodes": {"type": "array", "items": {"type": "string"}}, "listedOn": {"type": "string", "format": "date"},
                    "note": {"type": "string"} },
                    "required": ["id", "name", "district", "branchCodes", "listedOn"] }),
            json!({}),
        )
    }

    fn query(params: Value, constraints: &[(&str, &str)], is_list: bool) -> Query {
        Query {
            name: "find".into(),
            domain: "d".into(),
            bounded_context: "c".into(),
            read_model: "companies".into(),
            parameters: Schema::from_raw(params.as_object().unwrap()),
            annotations: json!({ "esdm-extensions.io/lang": "feel" }).as_object().unwrap().clone(),
            paradigm: None,
            constraints: constraints.iter().map(|(n, r)| NamedRule { name: (*n).into(), rule: (*r).into() }).collect(),
            is_list,
        }
    }

    fn compiled(rule: &str, params: Value) -> Result<Constraint, String> {
        constraints(&query(params, &[("c", rule)], true), &companies()).map(|mut c| c.remove(0))
    }

    #[test]
    fn each_selector_form_becomes_its_own_mongo_operator() {
        let p = |name: &str| json!({ "properties": { name: {"type": "array"} } });
        // "One of": $in on the scalar field; a wrong compile to equality would match only a list value.
        let c = compiled("list contains(districts, row.district)", p("districts")).unwrap();
        assert_eq!(c.filter, r#"serde_json::json!({ "district": { "$in": p["districts"].clone() } })"#);
        assert_eq!((c.params, c.fields), (vec!["districts".to_owned()], vec!["district".to_owned()]));
        // "Holds the value": plain equality, which Mongo applies to each array element.
        let c = compiled("list contains(row.branchCodes, branch)", p("branch")).unwrap();
        assert_eq!(c.filter, r#"serde_json::json!({ "branchCodes": p["branch"].clone() })"#);
        let c = compiled("some code in row.branchCodes satisfies list contains(branches, code)", p("branches")).unwrap();
        assert_eq!(c.filter, r#"serde_json::json!({ "branchCodes": { "$in": p["branches"].clone() } })"#);
    }

    #[test]
    fn a_comparison_with_the_value_first_flips_its_operator() {
        let p = json!({ "properties": { "since": {"type": "string"} } });
        let c = compiled("since < row.listedOn", p.clone()).unwrap();
        // since < listedOn means listedOn > since; keeping $lt would return the older rows.
        assert_eq!(c.filter, r#"serde_json::json!({ "listedOn": { "$gt": p["since"].clone() } })"#);
        let c = compiled("row.listedOn >= since and not(row.district = \"ML\")", p).unwrap();
        assert!(c.filter.contains("\"$and\"") && c.filter.contains("\"$nor\"") && c.filter.contains("\"$gte\""), "{}", c.filter);
    }

    #[test]
    fn selectors_outside_section_2_are_refused() {
        let p = json!({ "properties": { "branch": {"type": "string"} } });
        assert!(compiled("row.nope = branch", p.clone()).unwrap_err().contains("not a field"));
        assert!(compiled("row.district = other", p.clone()).unwrap_err().contains("neither row nor a parameter"));
        assert!(compiled("count(row.branchCodes) > branch", p.clone()).is_err());
        assert!(compiled("row.district = row.name", p).is_err());
    }

    #[test]
    fn a_parameter_no_constraint_reads_is_e5() {
        let p = json!({ "properties": { "branch": {"type": "string"}, "unused": {"type": "string"}, "page": {"type": "integer"} } });
        let err = constraints(&query(p, &[("c", "row.district = branch")], true), &companies()).unwrap_err();
        assert!(err.contains("E5") && err.contains("unused"), "{err}");
    }

    #[test]
    fn a_list_query_always_pages_and_keeps_declared_limits() {
        let q = query(json!({ "properties": {} }), &[], true);
        let schema = params_schema(&q);
        assert_eq!(schema["properties"]["pageSize"]["maximum"], json!(200));
        assert_eq!(schema["properties"]["pageSize"]["default"], json!(50));
        assert_eq!(schema["properties"]["page"]["default"], json!(1));
        let declared = query(json!({ "properties": { "pageSize": {"type": "integer", "maximum": 5000, "default": 5000} } }), &[], true);
        assert_eq!(params_schema(&declared)["properties"]["pageSize"]["maximum"], json!(5000));
        // A one-row query takes no reserved parameter.
        assert!(params_schema(&query(json!({ "properties": {} }), &[], false))["properties"].get("page").is_none());
    }

    #[test]
    fn sort_rules_e3_e4_e6() {
        let sorted = |e: &str| query(json!({ "properties": { "sort": {"type": "string", "enum": [e]} } }), &[], true);
        assert!(validate(&sorted("name"), &companies()).is_ok());
        assert!(validate(&sorted("-listedOn,name"), &companies()).is_ok());
        // `note` is in the schema but not required: an absent value has no place in the order.
        assert!(validate(&sorted("note"), &companies()).unwrap_err().contains("E3"));
        let no_max = query(json!({ "properties": { "pageSize": {"type": "integer"} } }), &[], true);
        assert!(validate(&no_max, &companies()).unwrap_err().contains("E4"));
        let one_row = query(json!({ "properties": { "sort": {"type": "string", "enum": ["name"]} } }), &[], false);
        assert!(validate(&one_row, &companies()).unwrap_err().contains("E6"));
    }

    #[test]
    fn sort_values_split_fields_and_directions() {
        let q = query(json!({ "properties": { "sort": {"type": "string", "enum": ["-listedOn,name", "relevance,name"]} } }), &[], true);
        let values = sort_values(&q);
        assert_eq!(values[0].fields, vec![("listedOn".to_owned(), true), ("name".to_owned(), false)]);
        assert_eq!(values[1].fields[0], ("relevance".to_owned(), false));
        let rm = companies();
        let fields: Vec<&str> = sorted_text_fields(&rm, &[&q]).iter().map(|f| f.name.as_str()).collect();
        // listedOn is a date: it sorts by its own bytes and needs no sort copy.
        assert_eq!(fields, ["name"]);
    }

    #[test]
    fn search_settings_parse_and_refuse_bad_forms() {
        let index = |ann: Value| read_model(companies_raw(), ann);
        let spec = search_spec(&index(json!({ "paradigm": "search-index", "esdm-extensions.io/search-fields": "name^3, branchCodes^1.5, district" })))
            .unwrap()
            .unwrap();
        assert_eq!(spec.fields, vec![("name".into(), 3.0), ("branchCodes".into(), 1.5), ("district".into(), 1.0)]);
        assert_eq!((spec.prefix, spec.typos, spec.second_spelling, spec.stemming), (Some(3), Some((5, 9)), true, false));
        let tuned = search_spec(&index(json!({ "paradigm": "search-index", "esdm-extensions.io/search-fields": "name",
            "esdm-extensions.io/search-prefix": "4", "esdm-extensions.io/search-typos": "4, 8", "esdm-extensions.io/search-second-spelling": "off",
            "esdm-extensions.io/search-synonyms": "zerspanung = fraesen, drehen", "esdm-extensions.io/search-stemming": "light" })))
            .unwrap()
            .unwrap();
        assert_eq!((tuned.prefix, tuned.typos, tuned.second_spelling, tuned.stemming), (Some(4), Some((4, 8)), false, true));
        assert_eq!(tuned.synonyms, vec![("zerspanung".to_owned(), vec!["fraesen".to_owned(), "drehen".to_owned()])]);
        let bad = |k: &str, v: &str| {
            search_spec(&index(json!({ "paradigm": "search-index", "esdm-extensions.io/search-fields": "name", k: v }))).unwrap_err()
        };
        assert!(bad("esdm-extensions.io/search-typos", "9, 5").contains("E9"));
        assert!(bad("esdm-extensions.io/search-prefix", "0").contains("E9"));
        assert!(search_spec(&index(json!({ "paradigm": "search-index", "esdm-extensions.io/search-fields": "name^0.7" }))).unwrap_err().contains("E2"));
        assert!(search_spec(&index(json!({ "paradigm": "tabular", "esdm-extensions.io/search-fields": "name" }))).unwrap_err().contains("E1"));
    }

    fn companies_raw() -> Value {
        json!({ "properties": { "id": {"type": "string"}, "name": {"type": "string"}, "district": {"type": "string"},
                "branchCodes": {"type": "array", "items": {"type": "string"}} }, "required": ["id", "name", "district", "branchCodes"] })
    }
}
