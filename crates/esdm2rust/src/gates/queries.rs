//! Query parameters and selectors (0008), the search index (0009).

use esdm_feel::{Names, Node, Type, Wanted, check, parse};
use esdm_model::{Field, Findings, Query, ReadModel};
use serde_json::{Map, Value};

use super::{names_of, unique};
use crate::values::{in_utc, is_day, same};

const SEARCH_FIELDS: &str = "esdm-extensions.io/search-fields";
const GEO_POINT: &str = "esdm-extensions.io/geo-point";
const FACETS: &str = "esdm-extensions.io/facets";
const SETTINGS: [&str; 6] = [
    "esdm-extensions.io/search-prefix",
    "esdm-extensions.io/search-typos",
    "esdm-extensions.io/search-second-spelling",
    "esdm-extensions.io/search-synonyms",
    "esdm-extensions.io/search-stemming",
    "esdm-extensions.io/search-prefixes",
];
const PAGING: [&str; 3] = ["page", "pageSize", "sort"];

/// JSON Schema words that check nothing.
const ABOUT: [&str; 6] = ["type", "description", "title", "default", "examples", "$comment"];

fn limit(schema: &Map<String, Value>, word: &str) -> Option<f64> {
    schema.get(word).and_then(Value::as_f64)
}

/// E7 for the words of one schema: a generated parser checks them by the type of the parameter.
fn unchecked(name: &str, schema: &Map<String, Value>, nested: bool, errors: &mut Vec<(&'static str, String)>) {
    let ty = schema.get("type").map_or_else(|| "undefined".to_owned(), |t| t.as_str().map_or_else(|| t.to_string(), str::to_owned));
    let words: &[&str] = match ty.as_str() {
        "string" => &["enum", "maxLength", "format"],
        "integer" | "number" => &["enum", "minimum", "maximum"],
        "boolean" => &[],
        "array" if !nested => &["items"],
        _ => return errors.push(("0008 E7", format!("{name} has the type \"{ty}\", which no query string carries"))),
    };
    for word in schema.keys().filter(|w| !ABOUT.contains(&w.as_str()) && !words.contains(&w.as_str())) {
        errors.push(("0008 E7", format!("{name} has \"{word}\", which no target checks")));
    }
    if let Some(format) = schema.get("format").filter(|f| !matches!(f.as_str(), Some("date" | "date-time"))) {
        errors.push(("0008 E7", format!("{name} has the format {format}, which no target checks")));
    }
}

fn fits(value: &Value, ty: &str, schema: &Map<String, Value>) -> bool {
    let number = value.as_f64();
    let typed = match ty {
        "integer" => number.is_some_and(|n| n.fract() == 0.0),
        "number" => number.is_some(),
        "boolean" => value.is_boolean(),
        _ => value.is_string(),
    };
    let text = value.as_str().unwrap_or_default();
    typed
        && schema.get("enum").and_then(Value::as_array).is_none_or(|known| known.iter().any(|k| same(k, value)))
        && limit(schema, "minimum").is_none_or(|min| number.is_none_or(|n| n >= min))
        && limit(schema, "maximum").is_none_or(|max| number.is_none_or(|n| n <= max))
        && limit(schema, "maxLength").is_none_or(|max| text.chars().count() as f64 <= max)
        && match schema.get("format").and_then(Value::as_str) {
            Some("date") => is_day(text),
            Some("date-time") => in_utc(text).is_some(),
            _ => true,
        }
}

/// E7 and E8: no word of a parameter is left unchecked at run time, and a default fits its own schema.
fn parameter(field: &Field) -> Vec<(&'static str, String)> {
    let mut errors = Vec::new();
    unchecked(&format!("parameter \"{}\"", field.name), &field.schema, false, &mut errors);
    if let Some(item) = &field.element {
        unchecked(&format!("an item of \"{}\"", field.name), &item.schema, true, &mut errors);
    }
    if !errors.is_empty() || !field.has_default {
        return errors;
    }
    let right = match (&field.element, field.default.as_array()) {
        (Some(item), Some(values)) => values.iter().all(|v| fits(v, &item.json_type, &item.schema)),
        (None, Some(values)) => field.is_collection() && values.iter().all(Value::is_string),
        (_, None) => !field.is_collection() && fits(&field.default, &field.json_type, &field.schema),
    };
    // A page size above its maximum has its own code.
    let too_large = field.name == "pageSize" && limit(&field.schema, "maximum").zip(field.default.as_f64()).is_some_and(|(max, n)| n > max);
    if !right && !too_large {
        errors.push(("0008 E8", format!("the default {} of \"{}\" breaks its own schema", field.default, field.name)));
    }
    errors
}

fn is_texts(field: &Field) -> bool {
    field.json_type == "string" || field.is_collection() && field.element.as_ref().is_some_and(|e| e.json_type == "string")
}

fn listed(text: &str) -> impl Iterator<Item = &str> {
    text.split(',').map(str::trim).filter(|part| !part.is_empty())
}

/// What a query needs to know of the search index of its read model.
struct Index {
    fields: usize,
    geo: bool,
}

fn index(read_model: &ReadModel, errors: &mut Vec<String>) -> Option<Index> {
    let name = &read_model.name;
    let given = |key: &str| read_model.annotation(key);
    let mut fail = |code: &str, message: String| errors.push(format!("0009 {code}: read model \"{name}\": {message}"));
    if !read_model.is_search_index() && (given(SEARCH_FIELDS).is_some() || given(GEO_POINT).is_some()) {
        fail("E1", "search-fields or geo-point without the paradigm search-index".to_owned());
        return None;
    }
    let Some(raw) = given(SEARCH_FIELDS) else {
        for key in SETTINGS.iter().filter(|key| given(key).is_some()) {
            fail("E9", format!("\"{key}\" without search-fields"));
        }
        return None;
    };
    let mut fields = 0;
    for part in listed(raw) {
        let (field, weight) = part.split_once('^').map_or((part, Some(1.0)), |(f, w)| (f, w.trim().parse::<f64>().ok()));
        if !read_model.columns.field(field).is_some_and(is_texts) {
            fail("E2", format!("search field \"{field}\" is not a string or string array of \"{name}\""));
        } else if !weight.is_some_and(|w| w > 0.0 && (w * 2.0).fract() == 0.0) {
            fail("E2", format!("weight of \"{field}\" is not a positive multiple of 0.5"));
        } else {
            fields += 1;
        }
    }
    let [prefix, typos, second, synonyms, stemming, prefixes] = SETTINGS.map(given);
    let whole = |text: &str| text.bytes().all(|b| b.is_ascii_digit()).then(|| text.parse::<u64>().ok()).flatten();
    if let Some(text) = prefix.filter(|t| *t != "off" && (t.starts_with('0') || whole(t).is_none())) {
        fail("E9", format!("search-prefix \"{text}\" is not a whole number or off"));
    }
    let pair = |text: &str| text.split_once(',').and_then(|(a, b)| whole(a.trim()).zip(whole(b.trim())));
    if let Some(text) = typos.filter(|t| *t != "off" && !pair(t).is_some_and(|(a, b)| 1 <= a && a <= b)) {
        fail("E9", format!("search-typos \"{text}\" is not \"a, b\" with 1 <= a <= b, or off"));
    }
    if let Some(text) = second.filter(|t| !["on", "off"].contains(t)) {
        fail("E9", format!("search-second-spelling \"{text}\""));
    }
    if let Some(text) = stemming.filter(|t| !["off", "light"].contains(t)) {
        fail("E9", format!("search-stemming \"{text}\""));
    }
    let is_word = |word: &str| !word.is_empty() && word.chars().all(is_letter_or_digit);
    for line in synonyms.unwrap_or_default().lines().map(str::trim).filter(|l| !l.is_empty()) {
        if !line.split_once('=').is_some_and(|(word, others)| is_word(word.trim()) && others.split(',').all(|w| is_word(w.trim()))) {
            fail("E9", format!("search-synonyms entry \"{line}\" is not \"a = b, c\" of words"));
        }
    }
    if let Some(text) = prefixes.filter(|t| !t.is_empty()) {
        let rest = text.trim().strip_prefix("branches").map(str::trim_start);
        let named = rest.and_then(|rest| if rest.is_empty() { Some("branchTitles") } else { rest.strip_prefix(':').map(str::trim).filter(|f| !f.is_empty()) });
        match named {
            None => fail("E9", format!("search-prefixes \"{text}\" is not \"branches\" or \"branches: <fields>\"")),
            Some(fields) if !listed(fields).any(|f| read_model.columns.has(f)) => fail("E9", format!("search-prefixes names no field of \"{name}\"")),
            Some(_) => {}
        }
    }
    let point: Option<Vec<&str>> = given(GEO_POINT).map(|p| p.split(',').map(str::trim).collect());
    for field in point.iter().flatten() {
        if !read_model.columns.field(field).is_some_and(|c| c.json_type == "number" && c.required) {
            fail("E7", format!("geo-point field \"{field}\" is not a required number"));
        }
    }
    if let Some(parts) = point.as_ref().filter(|p| p.len() != 2) {
        fail("E7", format!("geo-point names {} fields, not two", parts.len()));
    }
    Some(Index { fields, geo: point.is_some_and(|p| p.len() == 2) })
}

fn is_letter_or_digit(c: char) -> bool {
    use unicode_general_category::GeneralCategory as C;
    matches!(unicode_general_category::get_general_category(c), C::UppercaseLetter | C::LowercaseLetter | C::TitlecaseLetter | C::ModifierLetter | C::OtherLetter | C::DecimalNumber)
}

/// The gates of 0009 that need no query, so a read model nothing reads is judged as well.
pub fn read_model(read_model: &ReadModel) -> Findings {
    let mut found = Findings::default();
    index(read_model, &mut found.errors);
    if read_model.is_search_index() && read_model.annotation(SEARCH_FIELDS).is_none() {
        found.warnings.push(format!("0009 W1: read model \"{}\": search-index without search-fields", read_model.name));
    }
    found
}

/// What a constraint reads, as far as it is a selector of 0008 section 2.
struct Selector<'a> {
    query: &'a Query,
    read_model: &'a ReadModel,
    params: Vec<String>,
}

type Refused = (&'static str, String);

impl Selector<'_> {
    fn column(&self, node: &Node) -> Result<bool, Refused> {
        let Node::Path { target, property } = node else { return Ok(false) };
        if !matches!(&**target, Node::Id(root) if root == "row") {
            return Ok(false);
        }
        if !self.read_model.columns.has(property) {
            return Err(("0008 E2", format!("\"row.{property}\" is not a field of the read model")));
        }
        Ok(true)
    }

    fn param(&mut self, node: &Node) -> Result<bool, Refused> {
        let Node::Id(name) = node else { return Ok(false) };
        if !self.query.parameters.has(name) {
            return Err(("0008 E2", format!("\"{name}\" is neither row nor a parameter")));
        }
        self.params.push(name.clone());
        Ok(true)
    }

    fn operand(&mut self, node: &Node) -> Result<bool, Refused> {
        Ok(is_literal(node) || self.param(node)?)
    }

    fn read(&mut self, node: &Node) -> Result<(), Refused> {
        let right = match node {
            Node::And(l, r) | Node::Or(l, r) => {
                self.read(l)?;
                return self.read(r);
            }
            Node::Not(e) => return self.read(e),
            Node::Bin { op, l, r, .. } if op.is_comparison() => {
                if self.column(l)? {
                    !self.column(r)? && self.operand(r)?
                } else if self.column(r)? {
                    self.operand(l)?
                } else {
                    // A parameter beside a literal asks whether it was given.
                    self.operand(l)? && self.operand(r)? && is_literal(l) != is_literal(r)
                }
            }
            Node::Call { func, args, .. } if func == "list contains" && args.len() == 2 => {
                if self.column(&args[1])? { self.param(&args[0])? } else { self.column(&args[0])? && self.param(&args[1])? }
            }
            Node::Quant { every: false, variable, collection, predicate } if self.column(collection)? => match &**predicate {
                Node::Call { func, args, .. } if func == "list contains" && args.len() == 2 && args[1] == Node::Id(variable.clone()) => self.param(&args[0])?,
                _ => false,
            },
            _ => false,
        };
        if right { Ok(()) } else { Err(("0008 E1", "not a selector of 0008 section 2".to_owned())) }
    }
}

fn is_literal(node: &Node) -> bool {
    matches!(node, Node::Str(_) | Node::Num(_) | Node::Bool(_) | Node::Null)
}

pub fn findings(query: &Query, read_model: &ReadModel) -> Findings {
    let Findings { mut errors, mut warnings } = Findings::default();
    let at = |code: &str, message: String| format!("{code}: query \"{}\": {message}", query.name);
    for prose in query.constraints.iter().filter(|c| !c.feel) {
        warnings.push(at("0008 W1", format!("constraint \"{}\" is prose, so it is not applied", prose.name)));
    }
    let list = query.is_list;
    let index = index(read_model, &mut Vec::new());
    let items = query.result.get("properties").and_then(|p| p.pointer("/items/type"));
    if !list && items.is_some_and(|t| t == "array") {
        warnings.push(at("0008 W3", "a one-row result has an array property \"items\"".to_owned()));
    }
    let declared = |name: &str| query.parameters.field(name);
    let searches = index.as_ref().is_some_and(|i| i.fields > 0);
    let has_point = searches && index.as_ref().is_some_and(|i| i.geo);

    for field in &query.parameters {
        let name = field.name.as_str();
        let mut fail = |code: &str, message: &str| errors.push(at(code, message.to_owned()));
        parameter(field).iter().for_each(|(code, message)| fail(code, message));
        if PAGING.contains(&name) {
            if !list {
                fail("0008 E6", &format!("a one-row query declares the reserved \"{name}\""));
            }
            let ty = if name == "sort" { "string" } else { "integer" };
            if field.json_type != ty {
                fail("0008 E6", &format!("\"{name}\" must be of type {ty}"));
            }
        }
        if name == "pageSize" {
            match limit(&field.schema, "maximum") {
                None => fail("0008 E4", "pageSize is declared without maximum"),
                Some(max) if field.default.as_f64().is_some_and(|d| d > max) => fail("0008 E4", "the default of pageSize is above its maximum"),
                Some(_) => {}
            }
        }
        if name == "q" {
            if !list {
                fail("0009 E8", "a one-row query declares q");
            }
            if !searches {
                fail("0009 E3", "q without search fields");
            }
            if field.json_type != "string" || limit(&field.schema, "maxLength").is_none() {
                fail("0009 E3", "q must be a string with a maxLength");
            }
        }
        if name == "near" {
            if !list {
                fail("0009 E8", "a one-row query declares near");
            }
            if field.json_type != "string" {
                fail("0009 E6", "near must be a string");
            }
            if !has_point {
                fail("0009 E6", "near without a geo-point on the read model");
            }
        }
    }

    let names: Names = names_of(&query.parameters).and("row", Type::Object(Some(names_of(&read_model.columns))));
    let mut selector = Selector { query, read_model, params: Vec::new() };
    let mut compiled = 0;
    for rule in query.constraints.iter().filter(|c| c.feel) {
        let of = |code: &str, message: &str| at(code, format!("constraint \"{}\": {message}", rule.name));
        match parse(&rule.rule) {
            Err(e) => errors.push(of("0008 E1", &e.message)),
            Ok(mut node) => match selector.read(&node) {
                Err((code, message)) => errors.push(of(code, &message)),
                Ok(()) => {
                    compiled += 1;
                    errors.extend(check(&mut node, &names, Wanted::Predicate).iter().map(|message| of("0008 E2", message)));
                }
            },
        }
    }
    let free = |f: &&Field| !PAGING.contains(&f.name.as_str()) && f.name != "q" && f.name != "near";
    if compiled > 0 {
        for field in query.parameters.iter().filter(free).filter(|f| !selector.params.contains(&f.name)) {
            errors.push(at("0008 E5", format!("parameter \"{}\" is named by no constraint", field.name)));
        }
    } else if !list && query.parameters.fields.len() > 1 {
        warnings.push(at("0008 W2", "only the first parameter looks up the key".to_owned()));
    }

    if let Some(sort) = declared("sort") {
        let orders = sort.schema.get("enum").and_then(Value::as_array);
        if orders.is_none() {
            errors.push(at("0008 E6", "\"sort\" has no enum, so no order is defined".to_owned()));
        }
        for order in orders.into_iter().flatten() {
            let order = order.as_str().map_or_else(|| order.to_string(), str::to_owned);
            for part in order.split(',') {
                let (name, descending) = part.strip_prefix('-').map_or((part, false), |name| (name, true));
                if name == "relevance" || name == "distance" {
                    let code = if name == "relevance" { "0009 E5" } else { "0009 E6" };
                    if descending {
                        errors.push(at(code, format!("\"-{name}\" is not allowed")));
                    }
                    if name == "relevance" && declared("q").is_none() {
                        errors.push(at(code, "relevance without q".to_owned()));
                    }
                    if name == "distance" && (!has_point || declared("near").is_none()) {
                        errors.push(at(code, "distance needs a geo-point and near".to_owned()));
                    }
                    continue;
                }
                match read_model.columns.field(name).filter(|c| c.required) {
                    None => errors.push(at("0008 E3", format!("sort \"{order}\" names \"{name}\", which is not a required field"))),
                    Some(c) if !["string", "number", "integer", "boolean"].contains(&c.json_type.as_str()) => {
                        errors.push(at("0008 E3", format!("sort \"{order}\" names \"{name}\", whose type {} has no order", c.json_type)));
                    }
                    Some(_) => {}
                }
            }
        }
    }

    if let Some(facets) = query.annotation(FACETS) {
        if !searches {
            errors.push(at("0009 E4", format!("facets \"{facets}\" on \"{}\", which is no search index", read_model.name)));
        } else {
            if !list {
                errors.push(at("0009 E8", "a one-row query carries facets".to_owned()));
            }
            for facet in listed(facets).filter(|f| !read_model.columns.field(f).is_some_and(is_texts)) {
                errors.push(at("0009 E4", format!("facet \"{facet}\" is not a string or string array")));
            }
        }
    }
    if searches && declared("q").is_none() {
        for name in ["search", "query", "text"].iter().filter(|n| declared(n).is_some()) {
            warnings.push(at("0009 W2", format!("\"{name}\" probably means q")));
        }
    }
    Findings { errors: unique(errors), warnings }
}
