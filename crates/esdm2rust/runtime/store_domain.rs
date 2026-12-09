// The store-neutral half of `store.rs`, appended to either event store; paths stay qualified so
// its names never clash with the store's own imports.

/// Wire type plus camelCase payload. The enum is `#[serde(tag = "type", content = "payload")]`
/// with each variant renamed to its full wire type, so one JSON round trip splits and joins both.
pub trait DomainEvent: serde::Serialize + serde::de::DeserializeOwned {
    fn to_wire(&self) -> (String, serde_json::Value) {
        let mut tagged = serde_json::to_value(self).expect("an event always serializes");
        let mut payload = tagged["payload"].take();
        whole(&mut payload);
        let ty = tagged["type"].as_str().expect("an event always carries its type").to_owned();
        (ty, payload)
    }

    fn from_wire(ty: &str, payload: &serde_json::Value) -> Option<Self> {
        serde_json::from_value(serde_json::json!({ "type": ty, "payload": payload })).ok()
    }

    /// The wire form of an event about to be stored, refused when its own readers could not decode it.
    fn written(&self) -> Result<(String, serde_json::Value), crate::error::ApiError> {
        let (ty, payload) = self.to_wire();
        crate::write::check_payload(&ty, &payload)?;
        Ok((ty, payload))
    }
}

/// An optional field that is there: a null is a value where the type admits one, and what does not fit is not stated.
#[allow(dead_code, reason = "a model without optional fields reads none")]
pub fn stated<'de, D: serde::Deserializer<'de>, T: serde::de::DeserializeOwned>(deserializer: D) -> Result<Option<T>, D::Error> {
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(serde_json::from_value(value).ok())
}

/// A whole number has no fraction, however its sender wrote it: 250.0 is 250 on both stores.
pub fn whole(value: &mut serde_json::Value) {
    use serde_json::Value;
    match value {
        Value::Number(n) => {
            if let Some(x) = n.as_f64().filter(|x| n.is_f64() && x.fract() == 0.0 && x.abs() < 9_007_199_254_740_992.0) {
                *value = Value::from(x as i64);
            }
        }
        Value::Array(items) => items.iter_mut().for_each(whole),
        Value::Object(fields) => fields.values_mut().for_each(whole),
        _ => {}
    }
}

impl<E> Loaded<E> {
    /// Whether the reaction `causation` already wrote to the subject; its replay has nothing left to do.
    #[allow(dead_code, reason = "a model without commands replays none")]
    pub fn caused_by(&self, causation: Option<&str>) -> bool {
        causation.is_some_and(|causation| self.causations.iter().any(|known| known == causation))
    }
}

/// What a test does before each append reaches the store, such as the write of a rival.
#[cfg(test)]
#[allow(dead_code, reason = "only tests of races ask for it")]
pub mod hook {
    use std::sync::{Arc, Mutex};

    use futures::future::BoxFuture;

    type Hook = Arc<dyn Fn(String) -> BoxFuture<'static, ()> + Send + Sync>;

    static HOOK: Mutex<Option<Hook>> = Mutex::new(None);

    pub fn before_append(hook: impl Fn(String) -> BoxFuture<'static, ()> + Send + Sync + 'static) {
        *HOOK.lock().expect("the hook") = Some(Arc::new(hook));
    }

    pub async fn append_begins(subject: &str) {
        let hook = HOOK.lock().expect("the hook").clone();
        if let Some(hook) = hook {
            hook(subject.to_owned()).await;
        }
    }
}

#[cfg(test)]
#[allow(dead_code, reason = "a model without given/when/then scenarios asserts no event")]
pub mod testing {
    use serde_json::Value;

    use super::DomainEvent;

    /// Asserts the wire type and the fields a scenario declares; numbers compare by value.
    pub fn assert_event<E: DomainEvent>(event: &E, ty: &str, expected: &Value) {
        let (actual_ty, payload) = event.to_wire();
        assert_eq!(actual_ty, ty);
        let mut expected = expected.clone();
        super::whole(&mut expected);
        for (key, want) in expected.as_object().into_iter().flatten() {
            assert_eq!(payload.get(key).unwrap_or(&Value::Null), want, "field `{key}`");
        }
    }
}
