//! Models a test writes itself, as documents of one domain `lab` with one context `work`.

use serde_json::{Map, Value, json};

const CORE: &str = "schema.esdm.io/core/v1";

pub fn string() -> Value {
    json!({ "type": "string" })
}

/// The documents as one file; JSON is YAML.
pub fn model_of(documents: &[Value]) -> String {
    let head = [json!({ "apiVersion": CORE, "kind": "domain", "name": "lab" }), json!({ "apiVersion": CORE, "kind": "bounded-context", "name": "work", "scope": { "domain": "lab" } })];
    head.iter().chain(documents).map(|d| format!("{d:#}")).collect::<Vec<_>>().join("\n---\n") + "\n"
}

fn object(fields: &Value, required: &[&str]) -> Value {
    json!({ "type": "object", "properties": fields, "required": required })
}

/// The fields with the identity before them.
fn with_id(fields: &Value) -> Value {
    let mut all = Map::from_iter([("id".to_owned(), string())]);
    all.extend(fields.as_object().expect("fields").clone());
    Value::Object(all)
}

fn annotated(mut document: Value, annotation: &str, value: &str) -> Value {
    document["metadata"] = json!({ "annotations": { format!("esdm-extensions.io/{annotation}"): value } });
    document
}

pub fn at(aggregate: &str, what: &str, name: &str) -> Value {
    json!({ "boundedContext": "work", "aggregate": aggregate, what: name })
}

pub fn aggregate(name: &str, fields: &Value) -> Value {
    json!({
        "apiVersion": CORE, "kind": "aggregate", "name": name, "scope": { "domain": "lab", "boundedContext": "work" },
        "identifiedBy": { "source": "state", "field": "id" }, "state": object(&with_id(fields), &["id"]),
    })
}

pub fn event(of: &str, name: &str, fields: &Value) -> Value {
    json!({ "apiVersion": CORE, "kind": "event", "name": name, "scope": { "domain": "lab", "boundedContext": "work", "aggregate": of }, "data": object(&with_id(fields), &["id"]) })
}

pub fn command(of: &str, name: &str, publishes: &str, fields: &Value) -> Value {
    let mut command = event(of, name, fields);
    command["kind"] = json!("command");
    command["publishes"] = json!([publishes]);
    command
}

pub fn read_model(name: &str, columns: &Value, required: &[&str], events: &[(&str, &str)]) -> Value {
    json!({
        "apiVersion": CORE, "kind": "read-model", "name": name, "scope": { "domain": "lab", "boundedContext": "work" }, "paradigm": "tabular",
        "schema": object(columns, required), "projections": events.iter().map(|(of, event)| at(of, "event", event)).collect::<Vec<_>>(),
    })
}

pub fn policy(name: &str, on: &Value, send: &Value, mapping: &str) -> Value {
    let policy = json!({
        "apiVersion": CORE, "kind": "policy", "name": name, "scope": { "domain": "lab" }, "deliveryGuarantee": "at-least-once",
        "idempotency": { "owner": "self", "strategy": "The causation id of the command." }, "handles": [on], "emits": [send],
    });
    annotated(policy, "mapping", mapping)
}

/// A process manager that starts with `on`.
pub fn manager(name: &str, on: &Value, state: &Value, emits: &[Value], rule: &str, ends: &str) -> Value {
    let mut reaction = json!({ "when": on, "rule": rule });
    if !emits.is_empty() {
        reaction["emits"] = json!(emits);
    }
    let manager = json!({
        "apiVersion": CORE, "kind": "process-manager", "name": name, "scope": { "domain": "lab" }, "deliveryGuarantee": "at-least-once",
        "idempotency": { "owner": "self", "strategy": "The position of the event." }, "correlatedBy": { "source": "event-field", "field": "id" },
        "state": { "type": "object", "properties": with_id(state) }, "startsWhen": [on], "endsWhen": [{ "name": "over", "condition": ends }], "reactions": [reaction],
    });
    annotated(manager, "lang", "feel")
}

/// An aggregate and a read model with fields that may be absent, both kinds of reaction that copy them and that leave an optional id out; and an
/// invoice whose rows have a key of their own.
pub fn optional_fields() -> String {
    let (all, copied) = (json!({ "note": string(), "size": { "type": "integer", "default": 7 }, "extra": {} }), json!({ "note": string(), "extra": {} }));
    let (number, none) = (json!({ "invoiceNumber": string() }), json!({}));
    let slip = json!({ "note": string() });
    let mut write_slip = command("slip", "write-slip", "slip-written", &slip);
    write_slip["data"]["required"] = json!([]);
    write_slip = annotated(write_slip, "lifecycle", "create");
    let (added, add_copy) = (at("item", "event", "item-added"), at("copy", "command", "add-copy"));
    model_of(&[
        aggregate("item", &all),
        event("item", "item-added", &all),
        command("item", "add-item", "item-added", &all),
        event("item", "item-changed", &all),
        command("item", "change-item", "item-changed", &copied),
        aggregate("copy", &copied),
        event("copy", "copy-added", &copied),
        command("copy", "add-copy", "copy-added", &copied),
        policy("copy-item", &added, &add_copy, "{ id: id, note: note, extra: extra }"),
        manager("copies", &added, &json!({ "note": string() }), std::slice::from_ref(&add_copy), "{ set: { note: event.note }, emit: { \"add-copy\": { id: event.id, note: state.note, extra: state.note } } }", "state.note = \"over\""),
        aggregate("slip", &slip),
        event("slip", "slip-written", &slip),
        write_slip,
        policy("slip-of-item", &added, &at("slip", "command", "write-slip"), "{ note: note }"),
        manager("slips", &added, &slip, &[at("slip", "command", "write-slip")], "{ set: { note: event.note }, emit: { \"write-slip\": { note: event.note } } }", "state.note = \"over\""),
        read_model("items", &with_id(&all), &["id"], &[("item", "item-added"), ("item", "item-changed")]),
        aggregate("invoice", &number),
        event("invoice", "invoice-raised", &number),
        event("invoice", "invoice-printed", &none),
        command("invoice", "raise-invoice", "invoice-raised", &number),
        command("invoice", "print-invoice", "invoice-printed", &none),
        read_model("invoices", &number, &["invoiceNumber"], &[("invoice", "invoice-raised")]),
    ])
}

/// A policy in a model without a read model.
pub fn only_a_policy() -> String {
    let none = json!({});
    model_of(&[
        aggregate("task", &none),
        event("task", "task-added", &none),
        command("task", "add-task", "task-added", &none),
        aggregate("note", &none),
        event("note", "note-written", &none),
        command("note", "create-note", "note-written", &none),
        policy("note-on-task", &at("task", "event", "task-added"), &at("note", "command", "create-note"), "{ id: id }"),
    ])
}

/// FEEL expressions in every place of a model that takes one.
#[derive(Default)]
pub struct Places {
    pub fields: Map<String, Value>,
    pub guard: Vec<String>,
    pub mapping: Vec<String>,
    pub invariant: Vec<String>,
    pub rule: Vec<String>,
    pub end: Vec<String>,
}

impl Places {
    pub fn model(&self) -> String {
        let (fields, none) = (Value::Object(self.fields.clone()), json!({}));
        let values = |list: &[String]| (0..list.len()).map(|n| (format!("v{n}"), json!({}))).collect::<Map<String, Value>>();
        let added = at("probe", "event", "probe-added");
        let mut all = vec![aggregate("probe", &fields), event("probe", "probe-added", &fields), command("probe", "add-probe", "probe-added", &fields)];
        let mut admits = Vec::new();
        for (n, when) in self.guard.iter().enumerate() {
            all.extend([event("probe", &format!("probe-checked{n}"), &none), command("probe", &format!("check-probe{n}"), &format!("probe-checked{n}"), &none)]);
            admits.push(json!({ "command": format!("check-probe{n}"), "from": ["open"], "when": when }));
        }
        if !admits.is_empty() {
            all.push(json!({
                "apiVersion": "schema.esdm.io/state-machine/v1", "kind": "state-machine", "name": "probe-lifecycle",
                "scope": { "domain": "lab", "boundedContext": "work", "aggregate": "probe" },
                "initial": "open", "states": [{ "name": "open" }], "transitions": [{ "on": "probe-added", "to": "open" }], "admits": admits,
            }));
        }
        if !self.mapping.is_empty() {
            let copied = Value::Object(values(&self.mapping));
            let entries: String = self.mapping.iter().enumerate().map(|(n, m)| format!(", v{n}: {m}")).collect();
            all.extend([aggregate("copy", &copied), event("copy", "copy-added", &copied), command("copy", "add-copy", "copy-added", &copied)]);
            all.push(policy("copy-probe", &added, &at("copy", "command", "add-copy"), &format!("{{ id: id{entries} }}")));
        }
        for (n, rule) in self.invariant.iter().enumerate() {
            let mut consulted = added.clone();
            consulted["criteria"] = json!("event.id = probe");
            let boundary = json!({
                "apiVersion": CORE, "kind": "dynamic-consistency-boundary", "name": format!("limit{n}"), "scope": { "domain": "lab", "boundedContext": "work" },
                "identifiedBy": [{ "name": "probe", "source": "command-payload", "field": "id" }], "consults": [consulted], "invariants": [{ "name": format!("holds{n}"), "rule": rule }],
            });
            all.push(annotated(boundary, "lang", "feel"));
        }
        let mut state = Map::from_iter([("done".to_owned(), json!({ "type": "string", "default": "no" }))]);
        state.extend(self.fields.clone());
        if !self.rule.is_empty() {
            let set: Vec<String> = self.rule.iter().enumerate().map(|(n, r)| format!("v{n}: {r}")).collect();
            let mut state = state.clone();
            state.extend(values(&self.rule));
            all.push(manager("values", &added, &Value::Object(state), &[], &format!("{{ set: {{ {} }} }}", set.join(", ")), "state.done = \"yes\""));
        }
        let copied: Vec<String> = self.fields.keys().map(|f| format!("{f}: event.{f}")).collect();
        for (n, ends) in self.end.iter().enumerate() {
            all.push(manager(&format!("end{n}"), &added, &Value::Object(state.clone()), &[], &format!("{{ set: {{ {} }} }}", copied.join(", ")), ends));
        }
        all.push(read_model("probes", &with_id(&none), &["id"], &[("probe", "probe-added")]));
        model_of(&all)
    }
}

const OPEN_ENDS: [&str; 9] = [
    "null-plus", "count-of-null", "null-not-equals-number", "null-equals-null-field", "text-not-equal-number", "false-before-true", "date-time-plus-days", "date-stays-a-date", "sum-of-three-tenths",
];

/// The expression with its names under a root (`event.`), each with the prefix of its case; a quoted text stays as it is.
fn under(expression: &str, fields: &Map<String, Value>, root: &str, n: usize) -> String {
    let mut out = String::new();
    for (i, part) in expression.split('"').enumerate() {
        if i % 2 == 1 {
            out.push_str(&format!("\"{part}\""));
            continue;
        }
        let mut word = String::new();
        for c in part.chars().chain([' ']) {
            if c.is_ascii_alphanumeric() {
                word.push(c);
                continue;
            }
            let field = fields.contains_key(&word);
            out.push_str(&if field { format!("{root}f{n}{word}") } else { word.clone() });
            word.clear();
            out.push(c);
        }
        out.pop();
    }
    out
}

/// The open ends of FEEL in every place, and what the test in the app needs to ask them.
pub fn open_ends(vectors: &Value) -> (Places, Value) {
    let (mut places, mut data, mut cases) = (Places::default(), Map::new(), Vec::new());
    for (n, id) in OPEN_ENDS.iter().enumerate() {
        let case = vectors["cases"].as_array().expect("cases").iter().find(|c| c["id"] == *id).expect("a case");
        let (fields, expected) = (case["input"]["fields"].as_object().expect("fields"), &case["expect"]["value"]);
        let written = |root: &str| under(case["input"]["expression"].as_str().expect("text"), fields, root, n);
        // A place that answers only true or false compares any other value itself.
        let asked = |root: &str| if expected.is_boolean() { written(root) } else { format!("({}) = {expected}", written(root)) };
        for (name, ty) in fields {
            places.fields.insert(format!("f{n}{name}"), if ty == "any" { json!({}) } else { json!({ "type": ty }) });
        }
        data.extend(case["input"]["context"].as_object().expect("a context").iter().map(|(name, value)| (format!("f{n}{name}"), value.clone())));
        places.guard.push(asked(""));
        places.mapping.push(written(""));
        // The fields of the one event stand in the condition of a filter.
        places.invariant.push(format!("count(events[{}]) = 1", asked("data.")));
        places.rule.push(written("event."));
        places.end.push(asked("state."));
        cases.push(json!({ "id": id, "value": expected, "holds": expected.as_bool().unwrap_or(true) }));
    }
    (places, json!({ "data": data, "cases": cases }))
}

/// A replacement in the model of the example `courses`.
type Pair = (&'static str, String);

/// `close-course` ends its course, which a boundary allows only without a booked seat.
pub fn deleting() -> Vec<Pair> {
    let rule = "  - name: no-more-students-than-seats\n";
    let left = "  - name: nobody-is-left-behind\n    rule: >-\n      count(events[type = \"course-closed\"]) = 0 or\n      count(events[type in [\"seat-booked\", \"guest-booked\"]]) = count(events[type = \"seat-released\"])\n";
    let opened = "  - boundedContext: enrolment\n    aggregate: course\n    event: course-opened\n    criteria: event.id = course\n  - boundedContext: enrolment\n    event: seat-booked\n";
    let closed = "  - boundedContext: enrolment\n    aggregate: course\n    event: course-closed\n    criteria: event.id = course\n";
    vec![("esdm-extensions.io/lifecycle: mutate", "esdm-extensions.io/lifecycle: delete".to_owned()), (rule, format!("{left}{rule}")), (opened, format!("{closed}{opened}"))]
}

/// Rules that read what an event or a command may leave out.
pub fn without_values() -> Vec<Pair> {
    let invoice = "kind: aggregate\nname: invoice\nscope: { domain: courses, boundedContext: office }\n";
    let price = "    price: { type: number, default: 0 }\n  required: [booking, course, student, price]";
    vec![
        ("rule: seats >= 1", "rule: details.rooms >= 1".to_owned()),
        (invoice, format!("{invoice}metadata: {{ annotations: {{ esdm-extensions.io/lang: feel }} }}\ninvariants: [{{ name: cheap, rule: price < 100 }}]\n")),
        (price, "    price: { type: number }\n  required: [booking, course, student]".to_owned()),
    ]
}

const OPEN_FIELD: &str = "    details: { type: object, description: 'Open: whatever the school writes down, kept as it is.' }\n";

/// More fields, value words, an allowed command and a boundary of the invoices.
pub fn more_rules() -> Vec<Pair> {
    let state = "    minimum: { type: integer }\n    details: { type: object, description: 'Open: whatever the school writes down, kept as it is.' }\n  required: [id, title, seats, minimum]\ninvariants:\n";
    let opened = "    status: { type: string, default: open }\n";
    let open = "    title: { type: string, minLength: 1, maxLength: 80 }\n";
    let changed = "    minimum: { type: integer }\n  required: [id, minimum]\n---";
    let change = "    minimum: { type: integer }\n  required: [id, minimum]\npublishes: [minimum-changed]\n";
    let allowed = "kind: command\nname: change-minimum\n";
    let closed = "    status: { type: string, default: closed }\n  required: [id, status]";
    let booked = "    channel: { type: string }\n  required: [booking, course, student, price, channel]\n";
    let raised = "    price: { type: number }\n  required: [id, course, student, price]\n---\napiVersion: schema.esdm.io/core/v1\nkind: command\nname: raise-invoice\n";
    let raise = "    student: { type: string }\n    price: { type: number }\n  required: [course, student, price]\npublishes: [invoice-raised]\n";
    let policy = "kind: policy\nname: bill-and-tell\n";
    let times = "    starts: { type: string, format: date-time }\n    breaks: { type: array, items: { type: string, format: date-time } }\n";
    let note = |text: &str| text.replace("  required:", "    note: { type: string }\n  required:");
    vec![
        (
            state,
            format!(
                "    minimum: {{ type: integer }}\n{OPEN_FIELD}    note: {{ type: string }}\n    rooms: {{ type: integer, default: 3 }}\n  required: [id, title, seats, minimum]\ninvariants:\n  \
                - {{ name: no-empty-note, rule: 'note = null or note != \"\"' }}\n  - {{ name: rooms-by-default, rule: rooms = 3 }}\n"
            ),
        ),
        (opened, format!("{opened}{times}")),
        (open, format!("{open}{times}")),
        (changed, note(changed)),
        (change, note(change)),
        (allowed, format!("{allowed}metadata: {{ annotations: {{ esdm-extensions.io/allowed-while-broken: the-minimum-fits-the-seats }} }}\n")),
        (closed, "    status: { type: string, default: closed }\n    title: { type: string }\n    details: { type: object }\n  required: [id, status, title]".to_owned()),
        (booked, booked.replace("  required:", "    details: { type: object }\n  required:")),
        (raised, raised.replace("  required:", "    details: { type: object }\n  required:")),
        (
            raise,
            "    student: { type: string, maxLength: 3 }\n    price: { type: number, maximum: 5 }\n    details: { type: object }\n    \
            lines: { type: array, items: { type: object, properties: { text: { type: string, enum: [a, b] } } } }\n  required: [course, student, price]\npublishes: [invoice-raised]\n"
                .to_owned(),
        ),
        (policy, format!("{ONE_INVOICE}{policy}")),
    ]
}

const ONE_INVOICE: &str = "kind: dynamic-consistency-boundary
name: one-invoice-per-student
metadata: { annotations: { esdm-extensions.io/lang: feel } }
scope: { domain: courses, boundedContext: office }
identifiedBy:
  - { name: student, source: command-payload, field: student }
consults:
  - { boundedContext: office, aggregate: invoice, event: invoice-raised, criteria: event.student = student }
invariants:
  - { name: only-one, rule: count(events) <= 1 }
---
apiVersion: schema.esdm.io/core/v1
";

const LAB: &str = "apiVersion: schema.esdm.io/core/v1\nkind: domain\nname: lab\n---\napiVersion: schema.esdm.io/core/v1\nkind: bounded-context\nname: desk\nscope: { domain: lab }\n";

fn head(kind: &str, name: &str) -> String {
    format!("---\napiVersion: schema.esdm.io/core/v1\nkind: {kind}\nname: {name}\n")
}

/// A policy whose one event sends a command to each of two aggregates.
pub fn two_targets() -> String {
    let mut out = LAB.to_owned();
    for (name, id, other) in [("left", "id", "right"), ("right", "right", "note")] {
        let scope = format!("scope: {{ domain: lab, boundedContext: desk, aggregate: {name} }}\n");
        let own = format!("{id}: {{ type: string }}");
        let both = format!("{own}, {other}: {{ type: string }}");
        out += &format!(
            "{}scope: {{ domain: lab, boundedContext: desk }}\nidentifiedBy: {{ source: state, field: {id} }}\nstate: {{ type: object, properties: {{ {both} }}, required: [{id}] }}\n\
            {}{scope}data: {{ type: object, properties: {{ {both} }}, required: [{id}, {other}] }}\n\
            {}{scope}data: {{ type: object, properties: {{ {other}: {{ type: string }} }}, required: [{other}] }}\npublishes: [{name}-opened]\n\
            {}{scope}data: {{ type: object, properties: {{ {own} }}, required: [{id}] }}\n\
            {}{scope}data: {{ type: object, properties: {{ {own} }}, required: [{id}] }}\npublishes: [{name}-marked]\n",
            head("aggregate", name),
            head("event", &format!("{name}-opened")),
            head("command", &format!("open-{name}")),
            head("event", &format!("{name}-marked")),
            head("command", &format!("mark-{name}")),
        );
    }
    out + &head("policy", "mark-both")
        + "scope: { domain: lab }\ndeliveryGuarantee: at-most-once\nhandles: [{ boundedContext: desk, aggregate: left, event: left-opened }]\nemits:\n  \
        - { boundedContext: desk, aggregate: left, command: mark-left }\n  - { boundedContext: desk, aggregate: right, command: mark-right }\n"
}

/// A policy that creates an aggregate under an id its event names.
pub fn pair() -> String {
    let mut out = LAB.to_owned();
    for (name, fields) in [("left", "left: { type: string }, right: { type: string }"), ("right", "right: { type: string }")] {
        let scope = format!("scope: {{ domain: lab, boundedContext: desk, aggregate: {name} }}\n");
        out += &format!(
            "{}scope: {{ domain: lab, boundedContext: desk }}\nidentifiedBy: {{ source: state, field: {name} }}\nstate: {{ type: object, properties: {{ {fields} }}, required: [{name}] }}\n\
            {}{scope}data: {{ type: object, properties: {{ {fields} }}, required: [{name}] }}\n\
            {}metadata: {{ annotations: {{ esdm-extensions.io/lifecycle: create }} }}\n{scope}data: {{ type: object, properties: {{ {fields} }}, required: [{name}] }}\npublishes: [{name}-opened]\n",
            head("aggregate", name),
            head("event", &format!("{name}-opened")),
            head("command", &format!("open-{name}")),
        );
    }
    out + &head("policy", "open-the-right")
        + "scope: { domain: lab }\ndeliveryGuarantee: at-most-once\nhandles: [{ boundedContext: desk, aggregate: left, event: left-opened }]\nemits: [{ boundedContext: desk, aggregate: right, command: open-right }]\n"
}
