// The store-neutral half of `store.rs`, appended to either event store; paths stay qualified so
// its names never clash with the store's own imports.

/// Wire type plus camelCase payload. The enum is `#[serde(tag = "type", content = "payload")]`
/// with each variant renamed to its full wire type, so one JSON round trip splits and joins both.
pub trait DomainEvent: serde::Serialize + serde::de::DeserializeOwned {
    fn to_wire(&self) -> (String, serde_json::Value) {
        let mut tagged = serde_json::to_value(self).expect("an event always serializes");
        let payload = tagged["payload"].take();
        let ty = tagged["type"].as_str().expect("an event always carries its type").to_owned();
        (ty, payload)
    }

    fn from_wire(ty: &str, payload: &serde_json::Value) -> Option<Self> {
        serde_json::from_value(serde_json::json!({ "type": ty, "payload": payload })).ok()
    }

    /// The wire form of an event about to be stored, refused when its own readers could not decode it.
    fn written(&self) -> Result<(String, serde_json::Value), crate::error::ApiError> {
        let (ty, payload) = self.to_wire();
        match serde_json::from_value::<Self>(serde_json::json!({ "type": ty, "payload": payload })) {
            Ok(_) => Ok((ty, payload)),
            Err(error) => Err(crate::error::ApiError::schema_mismatch(format!("{ty} does not fit its schema: {error}"))),
        }
    }
}

/// Decodes a field whose items or properties carry their own schema only when every level fits
/// it, so neither a command nor a stored event brings in a value its readers would refuse.
#[allow(dead_code, reason = "only models with typed array items or object properties check them")]
pub fn shaped<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(deserializer: D, schema: &str) -> Result<T, D::Error> {
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    let schema: serde_json::Value = serde_json::from_str(schema).map_err(serde::de::Error::custom)?;
    if let Some(misfit) = misfit(&value, &schema, "value").filter(|_| !value.is_null()) {
        return Err(serde::de::Error::custom(misfit));
    }
    serde_json::from_value(value).map_err(serde::de::Error::custom)
}

/// Where `value` leaves its JSON schema (`type`, `items`, `properties`, `required`), if anywhere.
#[allow(dead_code, reason = "only models with typed array items or object properties check them")]
pub fn misfit(value: &serde_json::Value, schema: &serde_json::Value, at: &str) -> Option<String> {
    use serde_json::Value;
    let types: Vec<&str> = match schema.get("type") {
        Some(Value::String(one)) => vec![one.as_str()],
        Some(Value::Array(many)) => many.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    let fits = |ty: &str| match ty {
        "string" => value.is_string(),
        "integer" => value.is_i64() || value.is_u64() || value.as_f64().is_some_and(|f| f.fract() == 0.0),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        "null" => value.is_null(),
        _ => true,
    };
    if !types.is_empty() && !types.iter().any(|ty| fits(ty)) {
        return Some(format!("{at} is not of type {}", types.join(" or ")));
    }
    if let (Some(items), Some(list)) = (schema.get("items"), value.as_array())
        && let Some(found) = list.iter().enumerate().find_map(|(i, item)| misfit(item, items, &format!("{at}[{i}]")))
    {
        return Some(found);
    }
    let object = value.as_object()?;
    let required: Vec<&str> = schema.get("required").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).collect();
    for (name, property) in schema.get("properties").and_then(Value::as_object).into_iter().flatten() {
        match object.get(name) {
            Some(inner) => {
                if let Some(found) = misfit(inner, property, &format!("{at}.{name}")) {
                    return Some(found);
                }
            }
            None if required.contains(&name.as_str()) => return Some(format!("{at}.{name} is missing")),
            None => {}
        }
    }
    None
}

impl<E> Loaded<E> {
    /// Whether the reaction `causation` already wrote to the subject; its replay has nothing left to do.
    #[allow(dead_code, reason = "a model without commands replays none")]
    pub fn caused_by(&self, causation: Option<&str>) -> bool {
        causation.is_some_and(|causation| self.causations.iter().any(|known| known == causation))
    }
}

#[cfg(test)]
#[allow(dead_code, reason = "a model without given/when/then scenarios asserts no event")]
pub mod testing {
    use serde_json::Value;

    use super::DomainEvent;

    /// The app on the live test store, when its variable names one; no read model is ever reached.
    pub async fn live_app() -> Option<crate::AppState> {
        let store = super::test_store().await?;
        let db = mongodb::Client::with_uri_str("mongodb://127.0.0.1:9").await.ok()?.database("unused");
        Some(crate::AppState { store, db, subscriptions: crate::registry::Registry::memory() })
    }

    /// How many stored events came from the request with this correlation id.
    pub async fn written(app: &crate::AppState, correlation_id: &str) -> usize {
        let recent = app.store.recent(100_000).await.expect("the test store answers");
        recent.iter().filter(|(event, _)| event.data()["nimbusMeta"]["correlationid"] == correlation_id).count()
    }

    /// A position no earlier run of the tests used, so a reaction's minted subject is new.
    pub fn fresh_position() -> i64 {
        (uuid::Uuid::new_v4().as_u128() % 1_000_000_000_000_000) as i64
    }

    /// Asserts the wire type and the fields a scenario declares; numbers compare by value.
    pub fn assert_event<E: DomainEvent>(event: &E, ty: &str, expected: &Value) {
        let (actual_ty, payload) = event.to_wire();
        assert_eq!(actual_ty, ty);
        for (key, want) in expected.as_object().into_iter().flatten() {
            let got = payload.get(key).unwrap_or(&Value::Null);
            assert!(same(got, want), "field `{key}`: got {got}, want {want}");
        }
    }

    fn same(a: &Value, b: &Value) -> bool {
        match (a, b) {
            (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
            (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y)),
            (Value::Object(x), Value::Object(y)) => {
                x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| same(v, w)))
            }
            _ => a == b,
        }
    }
}

#[cfg(test)]
mod shapes {
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    use super::{DomainEvent, unchanged_since};

    // The shape the generator writes for an array field with typed items.
    #[derive(Debug, Serialize, Deserialize)]
    struct Listed {
        #[serde(rename = "branchCodes", default, deserialize_with = "shape_listed_branch_codes")]
        branch_codes: Vec<serde_json::Value>,
        #[serde(rename = "owner", default, deserialize_with = "shape_listed_owner")]
        owner: serde_json::Map<String, serde_json::Value>,
    }

    fn shape_listed_branch_codes<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Vec<serde_json::Value>, D::Error> {
        super::shaped(deserializer, r#"{"type":"array","items":{"type":"string"}}"#)
    }

    fn shape_listed_owner<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<serde_json::Map<String, serde_json::Value>, D::Error> {
        super::shaped(deserializer, r#"{"type":"object","properties":{"name":{"type":"string"},"tags":{"type":"array","items":{"type":"integer"}}},"required":["name"]}"#)
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(tag = "type", content = "payload")]
    enum Listing {
        #[serde(rename = "io.esdm.test.listing.listed")]
        Listed(Listed),
    }

    impl DomainEvent for Listing {}

    fn decodes(payload: serde_json::Value) -> bool {
        Listing::from_wire("io.esdm.test.listing.listed", &payload).is_some()
    }

    #[test]
    fn every_item_and_property_is_checked_against_its_own_schema() {
        assert!(decodes(json!({ "branchCodes": ["25.62", "28.41"], "owner": { "name": "Ada", "tags": [1, 2.0], "extra": true } })));
        assert!(decodes(json!({})), "an older event without the fields still replays");
        // A top-level type check alone let each of these in.
        assert!(!decodes(json!({ "branchCodes": ["CT-1", 7, true] })));
        assert!(!decodes(json!({ "branchCodes": [{ "x": "CT" }] })));
        assert!(!decodes(json!({ "owner": { "name": 5 } })));
        assert!(!decodes(json!({ "owner": { "name": "Ada", "tags": [1.5] } })));
        assert!(!decodes(json!({ "owner": { "tags": [] } })), "a required property is missing");
    }

    #[test]
    fn a_write_refuses_an_event_its_own_readers_would_refuse() {
        let odd = Listing::Listed(Listed { branch_codes: vec![json!("CT-1"), json!(7)], owner: serde_json::Map::new() });
        let refused = odd.written().expect_err("an item off its schema reached the store");
        assert_eq!(refused.to_http().1["details"]["errorCode"], "SCHEMA_MISMATCH", "{refused:?}");
    }

    #[tokio::test]
    async fn the_real_store_never_receives_an_event_its_readers_refuse() {
        let Some(store) = super::test_store().await else { return };
        let subject = format!("/listing/{}", uuid::Uuid::new_v4());
        let owner = json!({ "name": "Ada" }).as_object().cloned().unwrap();
        let odd = Listing::Listed(Listed { branch_codes: vec![json!("CT-1"), json!(true)], owner: owner.clone() });
        let refused = store.append(&subject, &[odd], vec![unchanged_since(&subject, None)], "c", None).await.expect_err("stored");
        assert_eq!(refused.into_api(|| unreachable!()).to_http().1["details"]["errorCode"], "SCHEMA_MISMATCH");
        assert!(store.load::<Listing>(&subject).await.unwrap().events.is_empty(), "the refused event was written");
        let good = Listing::Listed(Listed { branch_codes: vec![json!("CT-1")], owner });
        store.append(&subject, &[good], vec![unchanged_since(&subject, None)], "c", None).await.expect("a fitting event is stored");
        assert_eq!(store.load::<Listing>(&subject).await.unwrap().events.len(), 1);
    }
}
